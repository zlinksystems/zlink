import { randomBytes } from 'node:crypto';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkLocationStore,
  type ZLinkStoreCondition,
  type ZLinkStoreKey,
  type ZLinkStoreMutation,
  type ZLinkStoreReadResult,
  type ZLinkStoreScanCursor,
  type ZLinkStoreScanItem,
  type ZLinkStoreValue,
  type ZLinkStoreWriteRequest
} from '../../contracts';
import { ZLINK_PROVIDER_MAX_PAGE_SIZE } from '../../contracts/Locations/Stores';
import { encodeAuthorityKey } from './authority-key-codec';
import { storeKey } from './in-memory-provider-location-store';
import type {
  ZLinkAuthorityKey,
  ZLinkLocationOwnerToken,
  ZLinkPlacementAllocation
} from './internal-location-contracts';
import { isIndeterminateLocationStoreFailure } from './location-store-failure';
import { jsonObject } from './legacy-aggregate-record';
import { capacityMutations } from './capacity-counters';
import {
  conditionFor,
  deleteVersionedStoreItems,
  readStoreCounter
} from './provider-write-request';
import { opaqueRecordPreimage } from './opaque-record-key';
import type {
  ZLinkOwnerLeaseReleaseDelay,
  ZLinkStoreTimeObservation
} from './owner-lease-release-delay';
import { validateStoreWriteRequest, StoreBatchBoundError } from './provider-store-input';
import { logDiagnostic } from '../diagnostics/diagnostic-log';

const revisionKey = storeKey('authority-isolation-revision');
const markerPrefix = opaqueRecordPreimage('authority-isolation', '');
export const AUTHORITY_PREIMAGE_PREFIX = opaqueRecordPreimage('authority', '');

interface Marker {
  recordVersion: 1;
  kind: 'actor' | 'spot';
  id: string;
  isolationGeneration: string;
  brokenRawVersion: string;
  isolatedAtStoreMs: unknown;
}

interface Isolation {
  key: ZLinkAuthorityKey;
  row: ZLinkStoreScanItem;
  marker: Marker;
}

export interface IsolationScan {
  before: ZLinkStoreReadResult;
  markers: readonly Isolation[];
}

export interface IsolationCleanup extends ZLinkStoreWriteRequest {
  allocation?: ZLinkPlacementAllocation;
}

/** A live owner lease of one complete scan. */
export interface IsolationLease extends ZLinkLocationOwnerToken {
  readonly expiresAtMs: number;
}

/**
 * Every lease generation without an acknowledgment ends within `lifetimeMs` of this scan, because
 * a later claim or renewal must leave one (§3.5).
 */
interface UnconfirmedLeases {
  readonly scanned: ZLinkStoreTimeObservation;
  readonly lifetimeMs: number;
}

export interface IsolationHost {
  readonly releaseWaitMs: number;
  /** Closes local admission and returns the keys whose cleanup has not ended yet. */
  close(keys: ReadonlySet<string>, attempt?: number, deadlineMs?: number): ReadonlySet<string>;
  /** False when a newer renewal superseded this scan or its deadline has passed. */
  canApply?(attempt?: number, deadlineMs?: number): boolean;
}

class StaleIsolationScanError extends Error {
  constructor() {
    super('Isolation scan is no longer current.');
    this.name = 'StaleIsolationScanError';
  }
}

function markerKey(key: ZLinkStoreKey): ZLinkStoreKey {
  return storeKey(markerPrefix + key.value.slice(AUTHORITY_PREIMAGE_PREFIX.length));
}

/** Guard every participant, including rows projected by a single aggregate commit. */
export function fenceAuthorityWrites(request: ZLinkStoreWriteRequest): ZLinkStoreWriteRequest {
  if (request.mutations.length === 0) return request;
  // A single revision condition covers the complete aggregate or member set.
  if (request.conditions.some((c) => c.kind !== 'sumAtMost' && c.key.value === revisionKey.value))
    return request;
  let guarded: Set<string> | undefined;
  for (const entry of [request.conditions, request.mutations]) {
    for (const item of entry) {
      if (item.kind === 'sumAtMost' || !item.key.value.startsWith(AUTHORITY_PREIMAGE_PREFIX))
        continue;
      (guarded ??= new Set()).add(markerKey(item.key).value);
    }
  }
  if (guarded === undefined) return request;
  for (const mutation of request.mutations) guarded.delete(mutation.key.value);
  if (guarded.size === 0) return request;
  const conditions = [...request.conditions];
  for (const value of guarded) conditions.push({ kind: 'missing', key: storeKey(value) });
  return { conditions, mutations: request.mutations };
}

function unavailable(): ZLinkFrameworkException {
  return new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    'The authority isolation scan or disposal could not be confirmed.'
  );
}

function parse(bytes: Uint8Array) {
  const record = jsonObject(JSON.parse(new TextDecoder('utf8', { fatal: true }).decode(bytes)));
  if (record.recordVersion !== 1) throw unavailable();
  return record;
}

function decodeMarker(row: ZLinkStoreScanItem): Isolation {
  const marker = parse(row.value.bytes);
  if (
    (marker.kind !== 'actor' && marker.kind !== 'spot') ||
    typeof marker.id !== 'string' ||
    marker.id.includes('\0') ||
    row.key.value !== markerPrefix + opaqueRecordPreimage(marker.kind, marker.id) ||
    typeof marker.isolationGeneration !== 'string' ||
    !/^[0-9a-f]{32}$/.test(marker.isolationGeneration) ||
    typeof marker.brokenRawVersion !== 'string' ||
    marker.brokenRawVersion.length === 0
  )
    throw unavailable();
  return {
    marker: {
      recordVersion: 1,
      kind: marker.kind,
      id: marker.id,
      isolationGeneration: marker.isolationGeneration,
      brokenRawVersion: marker.brokenRawVersion,
      isolatedAtStoreMs: marker.isolatedAtStoreMs
    },
    row,
    key: encodeAuthorityKey(marker.kind === 'actor' ? 'actor' : 'user_spot', marker.id)
  };
}

function revision(read: ZLinkStoreReadResult) {
  if (read.kind === 'missing') return 0n;
  const value = parse(read.value.bytes).revision;
  if (typeof value !== 'string' || !/^(0|[1-9][0-9]*)$/.test(value)) throw unavailable();
  return BigInt(value);
}

function advanceRevision(current: ZLinkStoreReadResult): ZLinkStoreMutation {
  return {
    kind: 'put',
    key: revisionKey,
    bytes: Buffer.from(
      JSON.stringify({ recordVersion: 1, revision: (revision(current) + 1n).toString() })
    )
  };
}

function acknowledgment(marker: Marker, owner: ZLinkLocationOwnerToken) {
  const { isolationGeneration, brokenRawVersion } = marker;
  const ownerId = owner.ownerId;
  const leaseGeneration = owner.leaseGeneration.toString();
  return {
    key: storeKey(
      opaqueRecordPreimage(
        'authority-isolation-ack',
        marker.kind,
        marker.id,
        isolationGeneration,
        ownerId,
        leaseGeneration
      )
    ),
    record: { recordVersion: 1, isolationGeneration, brokenRawVersion, ownerId, leaseGeneration }
  };
}

function confirms(
  expected: ReturnType<typeof acknowledgment>['record'],
  bytes: Uint8Array | undefined
): boolean {
  if (bytes === undefined) return false;
  const ack = parse(bytes);
  return (
    ack.isolationGeneration === expected.isolationGeneration &&
    ack.brokenRawVersion === expected.brokenRawVersion &&
    ack.ownerId === expected.ownerId &&
    ack.leaseGeneration === expected.leaseGeneration
  );
}

/** The repository owns marker identity and the atomic lease and release checks (§3.5). */
export class AuthorityIsolation {
  private readonly unconfirmed = new Map<string, UnconfirmedLeases>();

  constructor(
    private readonly provider: ZLinkLocationStore,
    private readonly releaseDelay: ZLinkOwnerLeaseReleaseDelay,
    private readonly cleanup: (
      key: ZLinkAuthorityKey,
      value: ZLinkStoreValue,
      signal?: AbortSignal
    ) => Promise<IsolationCleanup | undefined>
  ) {}

  storeChanged(): void {
    this.unconfirmed.clear();
  }

  /** A timestamp update does not change the isolation set or its revision (§3.5). */
  private async stamp(
    key: ZLinkStoreKey,
    marker: Marker,
    expected: ZLinkStoreValue['version'],
    storeNow: Date,
    signal?: AbortSignal
  ) {
    const bytes = Buffer.from(JSON.stringify({ ...marker, isolatedAtStoreMs: storeNow.getTime() }));
    try {
      await this.provider.write(
        {
          conditions: [{ kind: 'version', key, expected }],
          mutations: [{ kind: 'put', key, bytes }]
        },
        signal
      );
    } catch (error) {
      if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
      // Only a later scan of a stamped marker can authorize deletion.
      const current = await this.provider.read(key, signal);
      if (current.kind === 'found') decodeMarker({ key, value: current.value });
    }
  }

  private async recoverTimestamp(key: ZLinkStoreKey, value: ZLinkStoreValue, signal?: AbortSignal) {
    const { marker } = decodeMarker({ key, value });
    if (marker.isolatedAtStoreMs === null)
      await this.stamp(key, marker, value.version, value.storeNow, signal);
  }

  async active(key: ZLinkStoreKey, signal?: AbortSignal) {
    const isolated = markerKey(key);
    const existing = await this.provider.read(isolated, signal);
    if (existing.kind === 'missing') return false;
    await this.recoverTimestamp(isolated, existing.value, signal);
    return true;
  }

  async isolate(
    key: ZLinkStoreKey,
    value: ZLinkStoreValue,
    signal?: AbortSignal
  ): Promise<boolean> {
    const isolated = markerKey(key);
    const [, kind, id] = key.value.split('\0');
    if (kind !== 'actor' && kind !== 'spot') throw unavailable();
    for (;;) {
      signal?.throwIfAborted();
      if (await this.active(key, signal)) return true;
      const previous = await this.provider.read(revisionKey, signal);
      const marker: Marker = {
        recordVersion: 1,
        kind,
        id,
        isolationGeneration: randomBytes(16).toString('hex'),
        brokenRawVersion: value.version.value,
        isolatedAtStoreMs: null
      };
      const result = await this.provider
        .write(
          {
            conditions: [
              { kind: 'version', key, expected: value.version },
              { kind: 'missing', key: isolated },
              conditionFor(revisionKey, previous)
            ],
            mutations: [
              { kind: 'put', key: isolated, bytes: Buffer.from(JSON.stringify(marker)) },
              advanceRevision(previous)
            ]
          },
          signal
        )
        .catch(async (error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          const observed = await this.provider.read(isolated, signal);
          // A missing marker leaves the original DataLost diagnosis in force. A later exact
          // read will try isolation again. This path never authorizes a release.
          if (observed.kind === 'found')
            await this.recoverTimestamp(isolated, observed.value, signal);
          return undefined;
        });
      if (result === undefined) return true;
      if (result.kind === 'applied') {
        const version = result.putVersions.find(
          (entry) => entry.key.value === isolated.value
        )?.version;
        if (version === undefined) throw unavailable();
        await this.stamp(isolated, marker, version, result.storeNow, signal);
        return true;
      }
      const current = await this.provider.read(key, signal);
      if (current.kind === 'missing' || current.value.version.value !== value.version.value)
        return false;
    }
  }

  private async revisionUnchanged(before: ZLinkStoreReadResult, signal?: AbortSignal) {
    const current = await this.provider.read(revisionKey, signal);
    return before.kind === 'missing'
      ? current.kind === 'missing'
      : current.kind === 'found' && current.value.version.value === before.value.version.value;
  }

  async rows(prefix: string, signal?: AbortSignal, onFirstPage?: (storeNow: Date) => void) {
    const rows: ZLinkStoreScanItem[] = [];
    let cursor: ZLinkStoreScanCursor | undefined;
    do {
      signal?.throwIfAborted();
      const page = await this.provider.scan(
        { prefix, cursor, limit: ZLINK_PROVIDER_MAX_PAGE_SIZE },
        signal
      );
      if (page.kind === 'expired') throw unavailable();
      if (cursor === undefined) onFirstPage?.(page.value.storeNow);
      rows.push(...page.value.items);
      cursor = page.value.nextCursor;
    } while (cursor !== undefined);
    signal?.throwIfAborted();
    return rows;
  }

  private async markerSnapshot(signal?: AbortSignal): Promise<IsolationScan> {
    const before = await this.provider.read(revisionKey, signal);
    revision(before);
    return { before, markers: (await this.rows(markerPrefix, signal)).map(decodeMarker) };
  }

  async groupCondition(
    participants: readonly { authorityKey: string | ZLinkAuthorityKey }[],
    signal?: AbortSignal,
    membership: readonly { key: ZLinkStoreKey }[] = []
  ) {
    const { before, markers } = await this.markerSnapshot(signal);
    if (markers.length > 0) {
      const isolated = new Set(markers.map(({ key }) => key.value));
      if (membership.length > 0) {
        const marked = new Set(markers.map(({ row }) => row.key.value));
        if (
          membership.some(
            ({ key }) =>
              key.value.startsWith(AUTHORITY_PREIMAGE_PREFIX) && marked.has(markerKey(key).value)
          )
        )
          return undefined;
      }
      if (
        participants.some(({ authorityKey }) =>
          isolated.has(typeof authorityKey === 'string' ? authorityKey : authorityKey.value)
        )
      )
        return undefined;
    }
    return conditionFor(revisionKey, before);
  }

  private async scan(
    host: IsolationHost | undefined,
    signal?: AbortSignal,
    attempt?: number,
    deadlineMs?: number
  ) {
    const { before, markers } = await this.markerSnapshot(signal);
    if (host?.canApply?.(attempt, deadlineMs) === false) throw new StaleIsolationScanError();
    const closed = new Set(markers.map(({ key }) => key.value));
    if (host === undefined && closed.size > 0) throw unavailable();
    const unfinished = host?.close(closed, attempt, deadlineMs) ?? new Set<string>();
    signal?.throwIfAborted();
    return { before, markers, closed, unfinished };
  }

  /** The markers that need an owner lease scan now, to start their wait or to end it. */
  async due({ before, markers }: IsolationScan) {
    if (before.kind === 'missing') return [];
    const now = this.releaseDelay.observe(before.value.storeNow);
    const ready: Isolation[] = [];
    for (const item of markers) {
      const when = item.marker.isolatedAtStoreMs;
      if (when === null) {
        const exact = await this.provider.read(item.row.key);
        if (exact.kind === 'found') await this.recoverTimestamp(item.row.key, exact.value);
      } else if (typeof when !== 'number' || !Number.isSafeInteger(when) || when < 0) {
        const error = new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.DataLost,
          'Invalid isolation timestamp at ' + JSON.stringify(item.row.key.value)
        );
        logDiagnostic(undefined, 'error', 'location', 'authority_isolation_timestamp_invalid', {
          message: 'An authority isolation marker has an invalid timestamp.',
          detail: {
            objectKind: item.marker.kind,
            objectId: item.marker.id,
            storeKey: item.row.key.value,
            errorKind: ZLinkFrameworkErrorKind.DataLost
          },
          error
        });
        continue;
      } else {
        const known = this.unconfirmed.get(item.marker.isolationGeneration);
        if (known === undefined || this.releaseDelay.passed(known.scanned, known.lifetimeMs, now))
          ready.push(item);
      }
    }
    return ready;
  }

  /**
   * The due markers whose release wait ended before this complete scan. The first scan after the
   * isolation, and every scan that still shows an unconfirmed lease, starts the wait again from
   * the end of the last such lease (§3.5).
   */
  async waited(
    markers: readonly Isolation[],
    leases: readonly IsolationLease[],
    scanned: ZLinkStoreTimeObservation,
    signal?: AbortSignal
  ) {
    const ended: Isolation[] = [];
    for (const item of markers) {
      const { isolationGeneration, isolatedAtStoreMs } = item.marker;
      // A Store that went back shows leases from before the isolation.
      if (scanned.storeMs < Number(isolatedAtStoreMs)) continue;
      const { acknowledged } = await this.acknowledgments(item.marker, signal);
      const unconfirmed = leases.filter((lease) => !acknowledged(lease));
      if (unconfirmed.length === 0 && this.unconfirmed.has(isolationGeneration)) {
        ended.push(item);
        continue;
      }
      let lastExpiryMs = scanned.storeMs;
      for (const lease of unconfirmed) lastExpiryMs = Math.max(lastExpiryMs, lease.expiresAtMs);
      this.unconfirmed.set(isolationGeneration, {
        scanned,
        lifetimeMs: lastExpiryMs - scanned.storeMs
      });
    }
    return ended;
  }

  private async acknowledgments(marker: Marker, signal?: AbortSignal) {
    const acks = await this.rows(
      opaqueRecordPreimage(
        'authority-isolation-ack',
        marker.kind,
        marker.id,
        marker.isolationGeneration,
        ''
      ),
      signal
    );
    const byOwner = new Map(acks.map((ack) => [ack.key.value, ack.value.bytes]));
    return {
      acks,
      acknowledged: (owner: ZLinkLocationOwnerToken) => {
        const expected = acknowledgment(marker, owner);
        return confirms(expected.record, byOwner.get(expected.key.value));
      }
    };
  }

  /** Remove each qualified row, its marker and its acknowledgments under the same revision. */
  async release(
    { before, markers }: IsolationScan,
    ownerCounter: ZLinkStoreCondition,
    signal?: AbortSignal
  ) {
    const removed: ZLinkStoreScanItem[] = [];
    const candidates: Isolation[] = [];
    const conditions: ZLinkStoreCondition[] = [ownerCounter, conditionFor(revisionKey, before)];
    const checked = new Set<string>();
    const mutations: ZLinkStoreMutation[] = [];
    const allocations: ZLinkPlacementAllocation[] = [];
    for (const candidate of markers) {
      const { marker, key, row } = candidate;
      const authority = storeKey(opaqueRecordPreimage('authority', marker.kind, marker.id));
      const original = await this.provider.read(authority, signal);
      if (original.kind !== 'found' || original.value.version.value !== marker.brokenRawVersion)
        continue;
      const { acks } = await this.acknowledgments(marker, signal);
      const cleanup = await this.cleanup(key, original.value, signal);
      if (cleanup === undefined) continue;
      candidates.push(candidate);
      removed.push({ key: authority, value: original.value }, row, ...acks);
      // Several isolated objects can share a descriptor. Its first version guards the whole batch.
      for (const condition of cleanup.conditions) {
        if (condition.kind !== 'sumAtMost') {
          if (checked.has(condition.key.value)) continue;
          checked.add(condition.key.value);
        }
        conditions.push(condition);
      }
      mutations.push(...cleanup.mutations);
      if (cleanup.allocation !== undefined) allocations.push(cleanup.allocation);
    }
    if (removed.length === 0) return;
    const changes = capacityMutations(
      ...allocations.map((allocation) => ({
        ...allocation,
        [allocation.state === 'active' ? 'active' : 'pending']: -1
      }))
    );
    for (const change of changes) {
      if (change.kind !== 'add') return;
      const counter = await this.provider.read(change.key, signal);
      if (counter.kind === 'missing') return;
      const count = readStoreCounter(counter.value.bytes);
      if (count === undefined || count + change.delta < 0n) return;
      conditions.push(conditionFor(change.key, counter));
      mutations.push(change);
    }
    const deletion = deleteVersionedStoreItems(removed, conditions);
    const request = {
      conditions: deletion.conditions,
      mutations: [...deletion.mutations, ...mutations, advanceRevision(before)]
    };
    try {
      validateStoreWriteRequest(request);
    } catch (error) {
      if (error instanceof StoreBatchBoundError) {
        logDiagnostic(undefined, 'error', 'location', 'authority_isolation_release_batch_limit', {
          message: 'Authority isolation cleanup exceeds the Location Store batch limit.',
          detail: {
            authorities: candidates.map(({ marker, row }) => ({
              objectKind: marker.kind,
              objectId: marker.id,
              storeKey: row.key.value
            }))
          },
          error
        });
        return;
      }
      throw error;
    }
    try {
      const result = await this.provider.write(request, signal);
      if (result.kind !== 'applied') return;
    } catch (error) {
      if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
      // Never replay a capacity decrement or remove a new incarnation after a lost reply.
      for (const { row, marker } of candidates) {
        const authority = storeKey(opaqueRecordPreimage('authority', marker.kind, marker.id));
        const [current, isolated] = await Promise.all([
          this.provider.read(authority, signal),
          this.provider.read(row.key, signal)
        ]);
        if (isolated.kind !== 'missing') return;
        if (current.kind === 'found' && current.value.version.value === marker.brokenRawVersion)
          throw error;
      }
    }
    for (const { marker } of candidates) this.unconfirmed.delete(marker.isolationGeneration);
    return new Set(candidates.map(({ key }) => key.value));
  }

  /** Reconstruct an indeterminate claim without opening admission on an unconfirmed scan. */
  async confirm(owner: ZLinkLocationOwnerToken, host: IsolationHost, signal?: AbortSignal) {
    const { before, markers } = await this.scan(host, signal);
    for (const { marker } of markers) {
      const { key, record } = acknowledgment(marker, owner);
      const ack = await this.provider.read(key, signal);
      // The claim leaves out an acknowledgment whose cleanup had not ended. A renewal adds it.
      if (ack.kind === 'found' && !confirms(record, ack.value.bytes)) throw unavailable();
    }
    if (!(await this.revisionUnchanged(before, signal))) throw unavailable();
  }

  // Split only the acknowledgments. The last write alone can advance the lease deadline.
  private async stageAcknowledgments(
    fence: ZLinkStoreCondition,
    mutations: ZLinkStoreMutation[],
    signal?: AbortSignal
  ): Promise<boolean> {
    const batch = { conditions: [fence], mutations };
    try {
      validateStoreWriteRequest(batch);
    } catch (error) {
      if (!(error instanceof StoreBatchBoundError) || mutations.length < 2) throw error;
      const middle = Math.floor(mutations.length / 2);
      if (!(await this.stageAcknowledgments(fence, mutations.slice(0, middle), signal)))
        return false;
      return this.stageAcknowledgments(fence, mutations.slice(middle), signal);
    }
    return (await this.provider.write(batch, signal)).kind === 'applied';
  }

  async writeLease(
    owner: ZLinkLocationOwnerToken,
    request: ZLinkStoreWriteRequest,
    host: IsolationHost | undefined,
    signal?: AbortSignal,
    attempt?: number,
    deadlineMs?: number
  ) {
    for (;;) {
      let scanned: Awaited<ReturnType<AuthorityIsolation['scan']>>;
      try {
        scanned = await this.scan(host, signal, attempt, deadlineMs);
      } catch (error) {
        if (error instanceof StaleIsolationScanError) {
          return {
            result: { kind: 'conflict' as const, storeNow: new Date(0) },
            before: { kind: 'missing' as const, storeNow: new Date(0) },
            markers: [] as readonly Isolation[],
            closed: new Set<string>(),
            staleScan: true
          };
        }
        throw error;
      }
      const { before, markers, closed, unfinished } = scanned;
      const fence = conditionFor(revisionKey, before);
      const conditions = [...request.conditions, fence];
      const missing: ZLinkStoreMutation[] = [];
      for (const { marker, key: authority } of markers) {
        // Without its acknowledgment, this live lease keeps the row from removal.
        if (unfinished.has(authority.value)) continue;
        const { key, record } = acknowledgment(marker, owner);
        const ack = await this.provider.read(key, signal);
        if (ack.kind === 'missing')
          missing.push({ kind: 'put', key, bytes: Buffer.from(JSON.stringify(record)) });
        else if (!confirms(record, ack.value.bytes)) throw unavailable();
      }
      if (host?.canApply?.(attempt, deadlineMs) === false) {
        return {
          result: { kind: 'conflict' as const, storeNow: new Date(0) },
          before,
          markers,
          closed,
          staleScan: true
        };
      }
      const batch = { conditions, mutations: [...request.mutations, ...missing] };
      try {
        validateStoreWriteRequest(batch);
      } catch (error) {
        if (!(error instanceof StoreBatchBoundError) || missing.length === 0) throw error;
        if (!(await this.stageAcknowledgments(fence, missing, signal))) {
          if (!(await this.revisionUnchanged(before, signal))) continue;
          throw unavailable();
        }
        if (host?.canApply?.(attempt, deadlineMs) === false) {
          return {
            result: { kind: 'conflict' as const, storeNow: new Date(0) },
            before,
            markers,
            closed,
            staleScan: true
          };
        }
        batch.mutations = [...request.mutations];
      }
      const result = await this.provider.write(batch, signal);
      if (result.kind === 'applied' && this.unconfirmed.size > 0) {
        const current = new Set(markers.map(({ marker }) => marker.isolationGeneration));
        for (const generation of this.unconfirmed.keys()) {
          if (!current.has(generation)) this.unconfirmed.delete(generation);
        }
      }
      if (result.kind !== 'conflict' || (await this.revisionUnchanged(before, signal)))
        return { result, before, markers, closed, staleScan: false };
    }
  }
}
