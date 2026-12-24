import { createHash } from 'node:crypto';
import type { ServiceRelocationMembership } from '../foundation/service-relocation-runtime';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkLocationStore,
  type ZLinkStoreCondition,
  type ZLinkStoreKey,
  type ZLinkStoreScanCursor,
  type ZLinkStoreValue
} from '../../contracts';
import {
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_WRITE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_KEYS
} from '../../contracts/Locations/Stores';
import { decodeAuthorityKey } from './authority-key-codec';
import { PROVIDER_STORAGE_NAMESPACE_PREFIX, storeKey } from './in-memory-provider-location-store';
import { aggregateKey } from './legacy-aggregate-record';
import { storeWriteRequestSize } from './provider-store-input';
import { deleteVersionedStoreItems } from './provider-write-request';
import { writerLeaseEnded, type ZLinkWriterLease } from './writer-lease';
import type {
  ZLinkAggregateFence,
  ZLinkAggregateParticipant,
  ZLinkAuthorityKey
} from './internal-location-contracts';

const MAX_PAGE_ENTRIES = 1_024;
const MAX_PAGE_BYTES = 1_024 * 1_024;
const MAX_MEMBERSHIP_MUTATION_BYTES = 1_024 * 1_024;
const MAX_COUNT = 0x7fff_ffff;
const IO_CONCURRENCY = 64;
const MAX_CLEANUP_RESTARTS = 8;
// 64 item × 1 MiB = scan page 하나의 최대 보관 bytes 64 MiB, 네 언어 같은 값(#66).
const INVENTORY_SCAN_PAGE_ITEMS = 64;
// 동시 한도 × 1 MiB = 검증 중 보관 bytes 상한.
const INVENTORY_VERIFY_READ_CONCURRENCY = 16;
const MAX_SCAN_RESTARTS = 8;
const EMPTY_MEMBERSHIP_MUTATION = Buffer.from('[]');

class AggregateInventoryCleanupRestartError extends Error {}

interface InventoryEntry {
  readonly index: number;
  readonly authorityKey: string;
  readonly expectedStoreVersion: string;
  readonly ownerTransition: 'preserve' | 'newOwner';
  readonly authorityPayloadSha256: string;
  readonly membershipMutationSha256: string;
}

export interface StoredAggregateInventoryEntry extends InventoryEntry {
  readonly authorityPayload: Uint8Array;
  readonly membershipMutation: Uint8Array;
}

interface InventoryPosition {
  readonly level: number;
  readonly index: number;
  readonly startIndex: number;
  readonly entryCount: number;
}

interface InventoryReference extends InventoryPosition {
  readonly sha256: string;
}

interface InventoryPage extends InventoryPosition {
  readonly entries: readonly InventoryEntry[];
  readonly children: readonly InventoryReference[];
}

interface InventoryRootBody {
  readonly totalCount: number;
  readonly topLevel: number;
  readonly topPages: readonly InventoryReference[];
}

interface InventoryRoot extends InventoryRootBody {
  readonly digestSha256: string;
}

type InventoryRecord = { readonly key: ZLinkStoreKey; readonly bytes: Uint8Array };

type InventoryRequest = ZLinkAggregateFence & {
  readonly participants: readonly ZLinkAggregateParticipant[];
};

/** Lost or corrupt inventory; callers outside the Location runtime see a DataLost Framework error. */
export class ZLinkAggregateInventoryError extends ZLinkFrameworkException {
  constructor(message: string) {
    super(ZLinkFrameworkErrorKind.DataLost, message);
  }
}

class ZLinkAggregateInventoryMissingValueError extends ZLinkAggregateInventoryError {}

/** Internal: an immutable inventory record holds a different value. Repositories map it to conflict. */
export class ZLinkAggregateInventoryConflictError extends Error {
  readonly kind = 'conflict' as const;
}

/** Both inventory failures, for callers that translate either one. */
export function isAggregateInventoryFailure(
  error: unknown
): error is ZLinkAggregateInventoryError | ZLinkAggregateInventoryConflictError {
  return (
    error instanceof ZLinkAggregateInventoryError ||
    error instanceof ZLinkAggregateInventoryConflictError
  );
}

export function standaloneActorInventoryDigest(
  authorityKey: ZLinkAggregateParticipant['authorityKey'],
  expectedStoreVersion: ZLinkAggregateParticipant['expectedStoreVersion'],
  authorityPayload: Uint8Array
): string {
  return planAggregateInventory([
    {
      authorityKey,
      expectedStoreVersion,
      ownerTransition: 'newOwner',
      authorityPayload,
      membershipMutation: encodeMembershipMutation(undefined)
    }
  ]).tree.root.digestSha256;
}

export function encodeMembershipMutation(
  membership: ServiceRelocationMembership | undefined
): Buffer {
  if (membership === undefined) return EMPTY_MEMBERSHIP_MUTATION;
  return Buffer.from(
    JSON.stringify([
      {
        ...membership,
        spotObjectGeneration: membership.spotObjectGeneration.toString(),
        membershipEpoch: membership.membershipEpoch.toString()
      }
    ])
  );
}

function planAggregateInventory(inputs: readonly ZLinkAggregateParticipant[]) {
  const participants = inputs.map((participant, index) => {
    const authorityPayload = Buffer.from(participant.authorityPayload);
    const membershipMutation = Buffer.from(participant.membershipMutation);
    if (!validMembershipMutationLength(membershipMutation)) {
      throw new RangeError(
        'Aggregate inventory participant membership mutation length is invalid.'
      );
    }
    return {
      authorityPayload,
      membershipMutation,
      entry: {
        index,
        authorityKey: participant.authorityKey.value,
        expectedStoreVersion: participant.expectedStoreVersion.value,
        ownerTransition: participant.ownerTransition,
        authorityPayloadSha256: sha256(authorityPayload),
        membershipMutationSha256: sha256(membershipMutation)
      }
    };
  });
  const entries = participants.map(({ entry }) => entry);
  const entryError = invalidEntry(entries);
  if (entryError !== undefined) throw new TypeError(`Aggregate inventory ${entryError}.`);
  const tree = buildTree(entries);
  return { participants, entries, tree };
}

/** Owns §8.3 inventory records above the opaque Location Store provider. */
export class ZLinkAggregateInventoryStore {
  constructor(
    private readonly provider: ZLinkLocationStore,
    private readonly localAggregateState?: (fence: ZLinkAggregateFence) => string | undefined,
    private readonly deleteLocalAggregate?: (fence: ZLinkAggregateFence) => void,
    /**
     * Clears the markers of a terminal aggregate. False means that a marker can remain.
     * `entries` is absent after a partial deletion.
     */
    private readonly clearMarkers?: (
      fence: ZLinkAggregateFence,
      committedRecord: Uint8Array | undefined,
      entries: readonly InventoryEntry[] | undefined,
      signal?: AbortSignal
    ) => Promise<boolean>,
    /** Absent when no owner lease guards the records, as in the in-memory domain store. */
    private readonly writer?: ZLinkWriterLease
  ) {}

  async deleteIfAggregateMissing(fence: ZLinkAggregateFence, signal?: AbortSignal): Promise<void> {
    for (let restart = 0; ; restart++) {
      try {
        await this.deleteIfAggregateMissingOnce(fence, signal);
        return;
      } catch (error) {
        if (!(error instanceof AggregateInventoryCleanupRestartError)) throw error;
        if (restart >= MAX_CLEANUP_RESTARTS) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            `Aggregate '${fence.aggregateId.value}:${fence.aggregateGeneration}' inventory cleanup could not obtain a stable scan after ${MAX_CLEANUP_RESTARTS} restarts.`,
            error
          );
        }
      }
    }
  }

  private async deleteIfAggregateMissingOnce(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<void> {
    validateFence(fence);
    const recordKey = this.localAggregateState === undefined ? aggregateKey(fence) : undefined;
    const recordRead =
      recordKey === undefined ? undefined : await this.provider.read(recordKey, signal);
    const record =
      recordRead?.kind === 'found'
        ? (JSON.parse(Buffer.from(recordRead.value.bytes).toString('utf8')) as {
            state?: string;
            inventoryDigestSha256?: string;
            participantCount?: number;
          })
        : undefined;
    const state = this.localAggregateState?.(fence) ?? record?.state;
    const terminalCleanupState = state === 'committed' || state === 'aborted' ? state : undefined;
    const claimed = state !== undefined && terminalCleanupState === undefined;
    const prefix = aggregatePrefix(fence);
    const inventoryRootKey = rootKey(fence);
    const rows = new Map<string, { key: ZLinkStoreKey; version: ZLinkStoreValue['version'] }>();
    let cursor: ZLinkStoreScanCursor | undefined;
    for (;;) {
      const page = await this.provider.scan(
        { prefix, cursor, limit: INVENTORY_SCAN_PAGE_ITEMS },
        signal
      );
      if (page.kind === 'expired') {
        throw new AggregateInventoryCleanupRestartError('Aggregate inventory scan expired.');
      }
      for (const row of page.value.items) {
        rows.set(row.key.value, { key: row.key, version: row.value.version });
      }
      cursor = page.value.nextCursor;
      if (cursor === undefined) break;
    }

    const root = rows.get(inventoryRootKey.value);
    let entries: readonly InventoryEntry[] | undefined;
    if (state !== undefined && (root !== undefined || claimed)) {
      try {
        if (root === undefined) throw missingInventoryValue(fence, inventoryRootKey);
        if (record !== undefined && !isSha256(record.inventoryDigestSha256)) {
          throw dataLost(fence, 'sealed inventory checksum is invalid');
        }
        // Validate the exact versions that the conditional deletes will use.
        let validatedRecords = 0;
        entries = await this.readInventory(
          fence,
          async (key) => {
            signal?.throwIfAborted();
            const row = rows.get(key.value);
            if (row === undefined) throw missingInventoryValue(fence, key);
            const value = await this.provider.read(key, signal);
            if (value.kind !== 'found') throw missingInventoryValue(fence, key);
            if (value.value.version.value !== row.version.value) {
              throw new AggregateInventoryCleanupRestartError(
                `Aggregate inventory value version changed at '${key.value}'.`
              );
            }
            validatedRecords++;
            return value.value.bytes;
          },
          record?.inventoryDigestSha256,
          false,
          INVENTORY_VERIFY_READ_CONCURRENCY
        );
        if (record !== undefined && entries.length !== record.participantCount) {
          throw dataLost(fence, 'root count differs from the sealed inventory');
        }
        if (validatedRecords !== rows.size) {
          throw dataLost(fence, 'contains records outside the sealed inventory');
        }
      } catch (error) {
        if (!(error instanceof ZLinkAggregateInventoryError)) throw error;
        if (
          terminalCleanupState === undefined ||
          !(error instanceof ZLinkAggregateInventoryMissingValueError)
        ) {
          throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DataLost, error.message, error);
        }
      }
    }
    if (claimed) return;
    // A marker is unreadable without its aggregate record and, once committed, its inventory.
    if (
      terminalCleanupState !== undefined &&
      recordRead?.kind === 'found' &&
      (await this.clearMarkers?.(
        fence,
        terminalCleanupState === 'committed' ? recordRead.value.bytes : undefined,
        entries,
        signal
      )) === false
    )
      return;

    rows.delete(inventoryRootKey.value);
    const children = [...rows.values()];
    const conditions =
      recordKey === undefined
        ? []
        : terminalCleanupState === undefined
          ? [{ kind: 'missing' as const, key: recordKey }]
          : recordRead?.kind === 'found'
            ? [{ kind: 'version' as const, key: recordKey, expected: recordRead.value.version }]
            : [];
    for (const records of [children, root === undefined ? [] : [root]]) {
      for (let offset = 0; offset < records.length; offset += 128) {
        // The in-memory provider applies each batch synchronously with this check.
        const currentState = this.localAggregateState?.(fence);
        if (
          terminalCleanupState === undefined
            ? currentState !== undefined
            : currentState !== undefined && currentState !== terminalCleanupState
        )
          return;
        const result = await this.provider.write(
          deleteVersionedStoreItems(
            records.slice(offset, offset + 128).map(({ key, version }) => ({
              key,
              value: { version }
            })),
            conditions
          ),
          signal
        );
        if (result.kind === 'conflict') {
          throw new AggregateInventoryCleanupRestartError(
            'Aggregate inventory delete conflicted with a newer store version.'
          );
        }
        if (result.kind !== 'applied') throw new Error('Aggregate inventory cleanup failed.');
      }
    }
    if (terminalCleanupState !== undefined) {
      if (recordKey !== undefined && recordRead?.kind === 'found') {
        const result = await this.provider.write(
          deleteVersionedStoreItems(
            [{ key: recordKey, value: { version: recordRead.value.version } }],
            []
          ),
          signal
        );
        if (result.kind === 'conflict') {
          throw new AggregateInventoryCleanupRestartError(
            'Aggregate inventory record delete conflicted with a newer store version.'
          );
        }
        if (result.kind !== 'applied') return;
      } else {
        this.deleteLocalAggregate?.(fence);
      }
    }
  }

  async store(request: InventoryRequest, signal?: AbortSignal): Promise<string> {
    const inventory = this.plan(request);
    await inventory.write(signal);
    return inventory.digest;
  }

  async hasRoot(fence: ZLinkAggregateFence, signal?: AbortSignal): Promise<boolean> {
    validateFence(fence);
    return (await this.provider.read(rootKey(fence), signal)).kind === 'found';
  }

  plan(request: InventoryRequest) {
    validateFence(request);
    const { participants, entries, tree } = planAggregateInventory(request.participants);
    return {
      digest: tree.root.digestSha256,
      entries,
      write: async (writeSignal?: AbortSignal) => {
        const root = { key: rootKey(request), bytes: encodeAggregateStorageJson(tree.root) };
        if (await this.matchesSealedRoot(request, root, writeSignal)) return;
        const guards = this.guards(root.key);
        const guardBytes = storeWriteRequestSize({ conditions: guards, mutations: [] });
        const maxParticipantsPerWrite = Math.floor(
          (ZLINK_PROVIDER_MAX_WRITE_KEYS - guards.length) / 2
        );

        for (let offset = 0; offset < participants.length;) {
          const records: InventoryRecord[] = [];
          let batchBytes = guardBytes;
          while (offset < participants.length && records.length / 2 < maxParticipantsPerWrite) {
            const participant = participants[offset]!;
            const pair = [
              {
                key: participantKey(request, participant.entry.index, 'authorityPayload'),
                bytes: participant.authorityPayload
              },
              {
                key: participantKey(request, participant.entry.index, 'membershipMutation'),
                bytes: participant.membershipMutation
              }
            ];
            const pairBytes = storeWriteRequestSize(immutableWrite(pair, []));
            if (batchBytes + pairBytes > ZLINK_PROVIDER_MAX_WRITE_BYTES) {
              if (records.length === 0)
                throw new RangeError('Inventory participant exceeds Store batch size.');
              break;
            }
            records.push(...pair);
            batchBytes += pairBytes;
            offset += 1;
          }
          if (await this.writeImmutableBatch(request, root, records, writeSignal)) return;
        }
        for (const { position, bytes } of tree.pages) {
          const page = { key: pageKey(request, position), bytes };
          if (await this.writeImmutableBatch(request, root, [page], writeSignal)) return;
        }
        await this.writeImmutableBatch(request, root, [root], writeSignal);
      }
    };
  }

  async read(
    fence: ZLinkAggregateFence,
    expectedDigest?: Uint8Array,
    signal?: AbortSignal
  ): Promise<readonly StoredAggregateInventoryEntry[]> {
    validateFence(fence);
    return this.readInventory(
      fence,
      (key) => this.requireFound(fence, key, signal),
      expectedDigest === undefined ? undefined : Buffer.from(expectedDigest).toString('hex')
    );
  }

  private async readInventory(
    fence: ZLinkAggregateFence,
    readBytes: (key: ZLinkStoreKey) => Promise<Uint8Array>,
    expectedDigest?: string
  ): Promise<readonly StoredAggregateInventoryEntry[]>;
  private async readInventory(
    fence: ZLinkAggregateFence,
    readBytes: (key: ZLinkStoreKey) => Promise<Uint8Array>,
    expectedDigest: string | undefined,
    retainParticipantBytes: false,
    participantReadConcurrency: number
  ): Promise<readonly InventoryEntry[]>;
  private async readInventory(
    fence: ZLinkAggregateFence,
    readBytes: (key: ZLinkStoreKey) => Promise<Uint8Array>,
    expectedDigest?: string,
    retainParticipantBytes = true,
    participantReadConcurrency = IO_CONCURRENCY
  ): Promise<readonly (InventoryEntry | StoredAggregateInventoryEntry)[]> {
    const rootBytes = await readBytes(rootKey(fence));
    if (rootBytes.byteLength > MAX_PAGE_BYTES) throw dataLost(fence, 'root size is invalid');
    const root = decode<InventoryRoot>(rootBytes, fence);
    if (
      !hasFields(root, 4) ||
      !isCount(root.totalCount) ||
      !isCount(root.topLevel) ||
      root.topLevel >= 32 ||
      !Array.isArray(root.topPages) ||
      root.topPages.length !== (root.totalCount === 0 ? 0 : 1) ||
      !isSha256(root.digestSha256)
    ) {
      throw dataLost(fence, 'root fields are invalid');
    }
    if (expectedDigest !== undefined && root.digestSha256 !== expectedDigest) {
      throw dataLost(fence, 'root checksum differs from the sealed inventory');
    }

    const entries: InventoryEntry[] = [];
    const nextPageIndex = Array.from({ length: root.topLevel + 1 }, () => 0);
    const readPage = async (reference: InventoryReference, level: number): Promise<void> => {
      if (
        !hasFields(reference, 5) ||
        reference.level !== level ||
        reference.index !== nextPageIndex[level] ||
        reference.startIndex !== entries.length ||
        !isCount(reference.entryCount) ||
        reference.entryCount < 1 ||
        reference.entryCount > root.totalCount - entries.length ||
        !isSha256(reference.sha256)
      ) {
        throw dataLost(fence, 'page reference is invalid or out of order');
      }
      nextPageIndex[level] = reference.index + 1;
      const bytes = await readBytes(pageKey(fence, reference));
      if (bytes.byteLength > MAX_PAGE_BYTES || sha256(bytes) !== reference.sha256) {
        throw dataLost(fence, 'page checksum or size is invalid');
      }
      const page = decode<InventoryPage>(bytes, fence);
      if (
        !hasFields(page, 6) ||
        page.level !== reference.level ||
        page.index !== reference.index ||
        page.startIndex !== reference.startIndex ||
        page.entryCount !== reference.entryCount ||
        !Array.isArray(page.entries) ||
        !Array.isArray(page.children) ||
        page.entries.length > MAX_PAGE_ENTRIES ||
        page.children.length > MAX_PAGE_ENTRIES
      ) {
        throw dataLost(fence, 'page fields are invalid');
      }
      if (page.level === 0) {
        if (page.entries.length !== page.entryCount || page.children.length !== 0) {
          throw dataLost(fence, 'leaf page bounds are invalid');
        }
        entries.push(...page.entries);
      } else {
        if (page.entries.length !== 0 || page.children.length === 0) {
          throw dataLost(fence, 'index page bounds are invalid');
        }
        for (const child of page.children) await readPage(child, level - 1);
        if (entries.length !== page.startIndex + page.entryCount) {
          throw dataLost(fence, 'index page entry count differs from its children');
        }
      }
    };
    for (const reference of root.topPages) await readPage(reference, root.topLevel);
    const entryError = invalidEntry(entries);
    if (entryError !== undefined) throw dataLost(fence, entryError);
    if (!encodeAggregateStorageJson(buildTree(entries).root).equals(Buffer.from(rootBytes))) {
      throw dataLost(fence, 'root checksum or canonical page partition is invalid');
    }
    const participants: StoredAggregateInventoryEntry[] = [];
    await parallelForEach(
      entries,
      async (entry) => {
        if (!retainParticipantBytes) {
          await this.readParticipantBytes(
            fence,
            entry.index,
            'authorityPayload',
            entry.authorityPayloadSha256,
            readBytes
          );
          const membershipMutation = await this.readParticipantBytes(
            fence,
            entry.index,
            'membershipMutation',
            entry.membershipMutationSha256,
            readBytes
          );
          if (!validMembershipMutationLength(membershipMutation)) {
            throw dataLost(fence, 'participant membership mutation length is invalid');
          }
          return;
        }
        const [authorityPayload, membershipMutation] = await Promise.all([
          this.readParticipantBytes(
            fence,
            entry.index,
            'authorityPayload',
            entry.authorityPayloadSha256,
            readBytes
          ),
          this.readParticipantBytes(
            fence,
            entry.index,
            'membershipMutation',
            entry.membershipMutationSha256,
            readBytes
          )
        ]);
        if (!validMembershipMutationLength(membershipMutation)) {
          throw dataLost(fence, 'participant membership mutation length is invalid');
        }
        participants[entry.index] = { ...entry, authorityPayload, membershipMutation };
      },
      participantReadConcurrency
    );
    return retainParticipantBytes ? participants : entries;
  }

  readAuthorityPayload(
    fence: ZLinkAggregateFence,
    index: number,
    hash: string,
    signal?: AbortSignal
  ) {
    return this.readParticipantBytes(fence, index, 'authorityPayload', hash, (key) =>
      this.requireFound(fence, key, signal)
    );
  }

  private async readParticipantBytes(
    fence: ZLinkAggregateFence,
    index: number,
    kind: 'authorityPayload' | 'membershipMutation',
    hash: string,
    readBytes: (key: ZLinkStoreKey) => Promise<Uint8Array>
  ): Promise<Uint8Array> {
    const bytes = await readBytes(participantKey(fence, index, kind));
    if (sha256(bytes) !== hash) throw dataLost(fence, 'participant checksum is invalid');
    return bytes;
  }

  private async matchesSealedRoot(
    fence: ZLinkAggregateFence,
    root: InventoryRecord,
    signal?: AbortSignal
  ): Promise<boolean> {
    const current = await this.provider.read(root.key, signal);
    if (current.kind !== 'found') return false;
    requireImmutableMatch(fence, root, current.value.bytes);
    return true;
  }

  /** Every batch creates records from the missing root and the lease of the writing host (§6.1). */
  private guards(root: ZLinkStoreKey): ZLinkStoreCondition[] {
    const guards: ZLinkStoreCondition[] = [{ kind: 'missing', key: root }];
    if (this.writer !== undefined) {
      const lease = this.writer.condition();
      if (lease === undefined) throw writerLeaseEnded();
      guards.push(lease);
    }
    return guards;
  }

  /** Returns true when another write has already sealed this inventory. */
  private async writeImmutableBatch(
    fence: ZLinkAggregateFence,
    root: InventoryRecord,
    records: readonly InventoryRecord[],
    signal?: AbortSignal
  ): Promise<boolean> {
    let pending = records;
    while (pending.length > 0) {
      const result = await this.provider.write(
        immutableWrite(pending, this.guards(root.key), root),
        signal
      );
      if (result.kind === 'applied') return false;
      if (result.kind !== 'conflict') throw dataLost(fence, 'immutable batch write is corrupt');
      if (await this.matchesSealedRoot(fence, root, signal)) return true;
      if (this.writer !== undefined && !(await this.writer.isHeld(signal)))
        throw writerLeaseEnded();
      pending = await this.missingBatchRecords(fence, pending, signal);
    }
    return false;
  }

  private async missingBatchRecords(
    fence: ZLinkAggregateFence,
    records: readonly InventoryRecord[],
    signal?: AbortSignal
  ): Promise<InventoryRecord[]> {
    const expected = new Map(records.map((record) => [record.key.value, record]));
    const matched = new Set<string>();
    let cursor: ZLinkStoreScanCursor | undefined;
    let restarts = 0;
    for (;;) {
      const page = await this.provider.scan(
        { prefix: aggregatePrefix(fence), cursor, limit: ZLINK_PROVIDER_MAX_PAGE_SIZE },
        signal
      );
      if (page.kind === 'expired') {
        if (++restarts > MAX_SCAN_RESTARTS) throw dataLost(fence, 'inventory scan cursor expired');
        matched.clear();
        cursor = undefined;
        continue;
      }
      for (const item of page.value.items) {
        const record = expected.get(item.key.value);
        if (record !== undefined) {
          requireImmutableMatch(fence, record, item.value.bytes);
          matched.add(item.key.value);
        }
      }
      cursor = page.value.nextCursor;
      if (cursor === undefined) return records.filter(({ key }) => !matched.has(key.value));
    }
  }

  private async requireFound(
    fence: ZLinkAggregateFence,
    key: ZLinkStoreKey,
    signal?: AbortSignal
  ): Promise<Uint8Array> {
    const result = await this.provider.read(key, signal);
    if (result.kind !== 'found') throw missingInventoryValue(fence, key);
    return result.value.bytes;
  }
}

// §8.3 applies the maintenanceAggregateBytes bound to the stored body.
function validMembershipMutationLength(bytes: Uint8Array): boolean {
  return bytes.byteLength >= 1 && bytes.byteLength <= MAX_MEMBERSHIP_MUTATION_BYTES;
}

function buildTree(entries: readonly InventoryEntry[]) {
  const pages: { position: InventoryPosition; bytes: Buffer }[] = [];
  let topLevel = 0;
  let topPages = pack(
    0,
    entries,
    (entry) => entry.index,
    (last) => last.index + 1
  );
  while (topPages.length > 1) {
    topLevel++;
    topPages = pack(
      topLevel,
      topPages,
      (child) => child.startIndex,
      (last) => last.startIndex + last.entryCount
    );
  }
  const body: InventoryRootBody = { totalCount: entries.length, topLevel, topPages };
  return { root: { ...body, digestSha256: sha256(encodeAggregateStorageJson(body)) }, pages };

  function pack<T extends InventoryEntry | InventoryReference>(
    level: number,
    values: readonly T[],
    start: (value: T) => number,
    end: (value: T) => number
  ): InventoryReference[] {
    const references: InventoryReference[] = [];
    const serialized = values.map(encodeAggregateStorageJson);
    for (let offset = 0; offset < values.length;) {
      const index = references.length;
      const startIndex = start(values[offset]!);
      const prefix = level === 0 ? '{"children":[],"entries":[' : '{"children":[';
      let length = Buffer.byteLength(prefix);
      let count = 0;
      let suffix = '';
      let entryCount = 0;
      while (offset + count < values.length && count < MAX_PAGE_ENTRIES) {
        const nextEntryCount = end(values[offset + count]!) - startIndex;
        const nextSuffix =
          (level === 0 ? ']' : '],"entries":[]') +
          `,"entryCount":${nextEntryCount},"index":${index},"level":${level},"startIndex":${startIndex}}`;
        const nextLength = length + Number(count > 0) + serialized[offset + count]!.byteLength;
        if (nextLength + Buffer.byteLength(nextSuffix) > MAX_PAGE_BYTES) break;
        length = nextLength;
        entryCount = nextEntryCount;
        suffix = nextSuffix;
        count++;
      }
      if (count === 0) throw new RangeError('Aggregate inventory page item exceeds 1 MiB.');
      const bytes = Buffer.concat([
        Buffer.from(prefix),
        ...serialized
          .slice(offset, offset + count)
          .flatMap((value, index) => (index === 0 ? [value] : [JSON_COMMA, value])),
        Buffer.from(suffix)
      ]);
      const position = { level, index, startIndex, entryCount };
      pages.push({ position, bytes });
      references.push({ ...position, sha256: sha256(bytes) });
      offset += count;
    }
    return references;
  }
}

const JSON_COMMA = Buffer.from(',');

export function compareInventoryAuthorityKeys(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left), Buffer.from(right));
}

function invalidEntry(entries: readonly InventoryEntry[]): string | undefined {
  for (let index = 0; index < entries.length; index++) {
    const entry = entries[index]!;
    if (
      !hasFields(entry, 6) ||
      entry.index !== index ||
      !isAuthorityKey(entry.authorityKey) ||
      !isText(entry.expectedStoreVersion, 4_096) ||
      !isOwnerTransition(entry.ownerTransition) ||
      !isSha256(entry.authorityPayloadSha256) ||
      !isSha256(entry.membershipMutationSha256)
    ) {
      return 'entry is invalid or out of order';
    }
    if (
      index > 0 &&
      compareInventoryAuthorityKeys(entries[index - 1]!.authorityKey, entry.authorityKey) >= 0
    ) {
      return 'authority keys are duplicated or out of order';
    }
  }
  return undefined;
}

function hasFields(value: unknown, size: number): boolean {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    Object.keys(value).length === size
  );
}

function isAuthorityKey(value: unknown): boolean {
  if (typeof value !== 'string') return false;
  try {
    decodeAuthorityKey({ value } as ZLinkAuthorityKey);
    return true;
  } catch (error) {
    if (!(error instanceof TypeError)) throw error;
    return false;
  }
}

function isText(value: unknown, maxBytes: number): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    Buffer.byteLength(value) <= maxBytes &&
    !/[\uD800-\uDFFF]/u.test(value)
  );
}

function isOwnerTransition(value: unknown): boolean {
  return value === 'preserve' || value === 'newOwner';
}

function isCount(value: number): boolean {
  return Number.isInteger(value) && value >= 0 && value <= MAX_COUNT;
}

export function encodeAggregateStorageJson(value: unknown): Buffer {
  return Buffer.from(
    JSON.stringify(value, (_, item: unknown) => {
      if (item === null || typeof item !== 'object' || Array.isArray(item)) return item;
      const record = item as Record<string, unknown>;
      return Object.fromEntries(
        Object.keys(record)
          .sort()
          .map((key) => [key, record[key]])
      );
    })
  );
}

function decode<T>(bytes: Uint8Array, fence: ZLinkAggregateFence): T {
  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(bytes).toString('utf8'));
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    throw dataLost(fence, 'JSON is invalid');
  }
  return value as T;
}

function rootKey(fence: ZLinkAggregateFence): ZLinkStoreKey {
  return storeKey(`${aggregatePrefix(fence)}root`);
}

function pageKey(fence: ZLinkAggregateFence, { level, index }: InventoryPosition): ZLinkStoreKey {
  return storeKey(`${aggregatePrefix(fence)}page:${level}:${index}`);
}

function participantKey(
  fence: ZLinkAggregateFence,
  index: number,
  kind: 'authorityPayload' | 'membershipMutation'
): ZLinkStoreKey {
  return storeKey(`${aggregatePrefix(fence)}participant:${index}:${kind}`);
}

function validateFence(fence: ZLinkAggregateFence): void {
  if (
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(
      fence.aggregateId.value
    ) ||
    fence.aggregateGeneration < 1n ||
    fence.aggregateGeneration > 0xffff_ffff_ffff_ffffn
  ) {
    throw new TypeError('Aggregate inventory identity is invalid.');
  }
}

function aggregatePrefix(fence: ZLinkAggregateFence): string {
  return `${PROVIDER_STORAGE_NAMESPACE_PREFIX}aggregate-inventory:${fence.aggregateId.value}:${fence.aggregateGeneration}:`;
}

function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function isSha256(value: unknown): value is string {
  return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value);
}

function missingInventoryValue(fence: ZLinkAggregateFence, key: ZLinkStoreKey) {
  return dataLost(
    fence,
    `value is missing at '${key.value}'`,
    ZLinkAggregateInventoryMissingValueError
  );
}

/** `guards` already hold the missing root. */
function immutableWrite(
  records: readonly InventoryRecord[],
  guards: readonly ZLinkStoreCondition[],
  root?: InventoryRecord
) {
  return {
    conditions: [
      ...guards,
      ...records
        .filter((record) => record !== root)
        .map(({ key }) => ({ kind: 'missing' as const, key }))
    ],
    mutations: records.map(({ key, bytes }) => ({ kind: 'put' as const, key, bytes }))
  };
}

function requireImmutableMatch(
  fence: ZLinkAggregateFence,
  record: InventoryRecord,
  bytes: Uint8Array
): void {
  if (!Buffer.from(bytes).equals(record.bytes)) {
    throw new ZLinkAggregateInventoryConflictError(
      `Aggregate '${fence.aggregateId.value}:${fence.aggregateGeneration}' inventory immutable value changed at '${record.key.value}'.`
    );
  }
}

function dataLost(
  fence: ZLinkAggregateFence,
  reason: string,
  ErrorType = ZLinkAggregateInventoryError
): ZLinkAggregateInventoryError {
  return new ErrorType(
    `Aggregate '${fence.aggregateId.value}:${fence.aggregateGeneration}' inventory ${reason}.`
  );
}

async function parallelForEach<T>(
  values: readonly T[],
  operation: (value: T) => Promise<void>,
  concurrency = IO_CONCURRENCY
): Promise<void> {
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(concurrency, values.length) }, async () => {
      while (next < values.length) await operation(values[next++]!);
    })
  );
}
