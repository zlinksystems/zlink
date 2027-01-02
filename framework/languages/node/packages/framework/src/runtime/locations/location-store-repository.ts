import { StoreHandoffError, type StoreProviderLifetime } from './store-provider-lifetime';
import {
  AuthorityIsolation,
  AUTHORITY_PREIMAGE_PREFIX,
  fenceAuthorityWrites,
  type IsolationCleanup,
  type IsolationHost,
  type IsolationLease,
  type IsolationScan
} from './authority-isolation';
import {
  canonicalAuthorityCapacity,
  encodeAuthorityRecord,
  type AuthorityRecord,
  type StoredAuthoritySnapshot
} from './authority-record-codec';
import { RelocationReplyStore } from './relocation-reply-store';
import {
  type AuthorityAggregateMarker as AggregateParticipantFenceRecord,
  encodeAuthorityAggregate,
  decodeAuthorityAggregate,
  commitAuthorityRelocation,
  isPreparedAuthorityRelocation,
  replaceAuthorityRelocationAttempt,
  standaloneActorOwnerChange
} from './authority-relocation-record';
import { selectRelocationRepresentativeAuthorityKey } from './authority-key-codec';
import { cleanupDiscardedAuthority } from './discarded-authority-cleanup';
import { sameAuthorityIncarnation, type ZLinkDiscardedAuthorityFence } from './lifecycle-runtime';
import { validateAuthorityMutation } from './in-memory-authority-store';
import { throwIfOperationExpired } from './location-store-failure';
import { macrotaskBoundary } from '../abort';
import type { ZLinkRuntimeMetrics } from '../diagnostics/runtime-metrics';
import { routingIdsEqual, toBackendRoutingId } from '../routing-id';
import {
  ServiceRelocationAuthorityPayloadCodec,
  serviceRelocationAuthorityApplicationPayload
} from '../foundation/service-relocation-runtime';
import {
  decodeServiceReadySpotAuthority,
  decodeSpotAuthority
} from '../foundation/service-authority-payload-codec';
import { inspectRuntime } from '../internal-observation';
import { logDiagnostic } from '../diagnostics/diagnostic-log';
import { decodeActorAuthorityPayload } from '../actors/actor-authority-payload-codec';
import { projectRelocationAuthorityPayload } from './authority-payload-projection';
import { ZLinkSpotKind } from '../../contracts';
import { ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS } from '../foundation/service-wire-constants';
import { UINT64_MAX } from '@zlink-systems/stream-wire';
import { randomUUID } from 'node:crypto';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import {
  type ZLinkClientServerServerDescriptor,
  type ZLinkClientServerServerDescriptorKey,
  type ZLinkFanoutPublisherDescriptor,
  type ZLinkFanoutPublisherDescriptorKey,
  type ZLinkLocationPage,
  type ZLinkLocationStore,
  type ZLinkMeshNodeDescriptor,
  type ZLinkMeshNodeDescriptorKey,
  type ZLinkPageRequest,
  type ZLinkStoreCondition,
  type ZLinkStoreKey,
  type ZLinkStoreMutation,
  type ZLinkStoreReadResult,
  type ZLinkStoreScanResult,
  type ZLinkStoreScanCursor,
  type ZLinkStoreValue,
  type ZLinkStoreVersion,
  type ZLinkStoreWriteRequest,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkRuntimeState,
  ZLinkObjectRole
} from '../../contracts';

import { type RoutingId, ZLINK_MAX_ROUTING_ID_BYTES } from '../../contracts/Common/CoreTypes';

import { CREATION_TERMINAL_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import {
  isValidPublicWeight,
  ZLINK_MAX_PUBLIC_WEIGHT
} from '../../contracts/Configuration/RegistrationBuilderPolicy';
import { ZLinkLocationWriteStatus as WriteStatus } from '../../contracts/Locations';
import {
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_VALUE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_KEYS
} from '../../contracts/Locations/Stores';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import {
  capacityMutations,
  capacityReservationConditions,
  capacityScope,
  projectCapacity as projectCapacityCounters,
  readCapacity
} from './capacity-counters';
import { sameCapacity } from './placement-capacity';
import {
  StoreBatchBoundError,
  storeWriteRequestSize,
  validateStoreWriteRequest
} from './provider-store-input';
import { conditionFor, readStoreCounter } from './provider-write-request';
import {
  encodeAggregateStorageJson,
  ZLinkAggregateInventoryConflictError,
  ZLinkAggregateInventoryError,
  ZLinkAggregateInventoryMissingValueError,
  ZLinkAggregateInventoryStore,
  type StoredAggregateInventoryEntry
} from './aggregate-inventory-store';
import {
  GENERATION_FLOOR_KEY,
  ZLinkLocationStoreFormat,
  ZLinkStoreChangedError,
  validateStoreFormatMarker
} from './location-store-format';
import { aggregateKey, generation, jsonObject } from './aggregate-record';
import { decodeAuthorityKey, encodeAuthorityKey } from './authority-key-codec';
import { ZLinkInMemoryLocationStore } from './in-memory-location-store';
import { PROVIDER_STORAGE_NAMESPACE_PREFIX, storeKey } from './in-memory-provider-location-store';
import { clonePendingCreation } from './creation-request-record';
import {
  ZLinkInternalMeshNodeWriteIntent,
  type ZLinkMeshNodeWriteIntent,
  type ZLinkStoreFormatResult,
  type ZLinkPeerOwnerReadObserver,
  type ZLinkStoreObservationSink
} from './domain-store-contract';
import {
  ZLinkOwnerLeaseReleaseDelayPendingError,
  type ZLinkStoreTimeObservation
} from './owner-lease-release-delay';
import {
  isCurrentStoreId,
  readOrCreateStoreId,
  storeIdCondition,
  type ZLinkStoreId
} from './store-id';
import { ZLinkWriterLease } from './writer-lease';
import {
  type ZLinkActorLocation,
  type ZLinkActorLocationFilter,
  type ZLinkActorLocationKey,
  type ZLinkAggregateAbortResult,
  type ZLinkAggregateCommitResult,
  type ZLinkAggregateFence,
  type ZLinkAggregateId,
  type ZLinkAggregatePrepareRequest,
  type ZLinkAggregatePrepareResult,
  type ZLinkAuthorityCompareExchangeResult,
  type ZLinkAuthorityKey,
  type ZLinkAuthorityMutation,
  type ZLinkAuthorityReadResult,
  type ZLinkAuthorityScanCursor,
  type ZLinkAuthorityScanResult,
  type ZLinkAuthoritySnapshot,
  type ZLinkAuthorityStoreVersion,
  type ZLinkCapacityVector,
  type ZLinkCreationOperationIdentity,
  type ZLinkCreationTerminalReadResult,
  type ZLinkCreationTerminalRecord,
  type ZLinkLocationOwnerToken,
  type ZLinkLocationWriteResult,
  type ZLinkLocationWriteStatus,
  type ZLinkObjectAbortRequest,
  type ZLinkObjectAbortResult,
  type ZLinkObjectCommitRequest,
  type ZLinkObjectCommitResult,
  type ZLinkObjectCreationCompleteRequest,
  type ZLinkObjectCreationCompleteResult,
  type ZLinkEndedOwnerReleaseIntent,
  type ZLinkObjectReserveRequest,
  type ZLinkObjectReserveResult,
  type ZLinkOwnerLeaseClaimResult,
  type ZLinkOwnerLeaseReadResult,
  type ZLinkOwnerLeaseReleaseResult,
  type ZLinkOwnerLeaseRenewResult,
  type ZLinkPlacementAllocation,
  type ZLinkRouteLocation,
  type ZLinkRouteLocationFilter,
  type ZLinkRouteLocationKey,
  type ZLinkSpotLocation,
  type ZLinkSpotLocationFilter,
  type ZLinkSpotLocationKey,
  ZLinkLocationWriteIntent
} from './internal-location-contracts';

import {
  creationTerminalPreimage,
  opaqueRecordPreimage,
  routingIdHexSegment
} from './opaque-record-key';
import { LOCATION_STORE_WRITE_CONCURRENCY, parallelForEach } from './parallel-for-each';

const LOCATION_RECORD_VERSION = 1;
const AUTHORITY_JSON_DECODER = new TextDecoder('utf-8', { fatal: true });

const PREFIX = PROVIDER_STORAGE_NAMESPACE_PREFIX;
const OWNER_COUNTER_KEY = storeKey(`${PREFIX}owner-counter`);
const OBJECT_COUNTER = 'object-counter';
const AUTHORITY_OWNER_COUNTER = 'authority-owner-counter';
type AuthorityCounter = typeof OBJECT_COUNTER | typeof AUTHORITY_OWNER_COUNTER;
const MAX_GENERATION = 0x7fff_ffff_ffff_ffffn;
const MAX_U64 = UINT64_MAX;

const CREATION_TERMINAL_RETENTION_MS = ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS;
const MAX_DESCRIPTOR_WRITE_RETRIES = 3;

type SingleKeyCondition = Exclude<ZLinkStoreCondition, { kind: 'sumAtMost' }>;

/** An Actor membership of an ended User Spot incarnation (location runtime §6.1). */
interface EndedSpotMember {
  readonly key: ZLinkStoreKey;
  readonly version: ZLinkStoreVersion;
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
  readonly allocation: StoredAuthoritySnapshot['allocation'];
}

interface AggregateRecord {
  readonly state: 'preparing' | 'prepared' | 'committed' | 'aborted';
  readonly aggregateId: string;
  readonly aggregateGeneration: bigint;
  readonly participantCount: number;
  readonly inventoryDigestSha256: string;
  readonly targetDescriptor: ZLinkMeshNodeDescriptorKey;
  readonly targetDescriptorLifecycleGeneration: bigint;
  readonly capacity: ZLinkCapacityVector;
  readonly targetOwner: ZLinkLocationOwnerToken;
}

interface OwnerRecord {
  readonly recordVersion: typeof LOCATION_RECORD_VERSION;
  readonly ownerId: string;
  readonly leaseGeneration: string;
}

interface DescriptorRecord<T> {
  readonly generation: string;
  readonly descriptor: T;
}

interface CanonicalDescriptorRecord<T> {
  readonly recordVersion: typeof LOCATION_RECORD_VERSION;
  /** Legacy Node-private row generation.  Canonical v1 records omit this. */
  readonly generation?: string;
  readonly ownerId: string;
  readonly leaseGeneration: string;
  readonly descriptorRevision: string;
  readonly descriptor: T;
}

interface OwnerCleanupActiveItem {
  readonly rowKey: ZLinkStoreKey;
  readonly version: ZLinkStoreVersion;
  readonly allocation: ZLinkPlacementAllocation;
}

/**
 * Maps framework domain records to the minimal provider SPI.
 *
 * Owner lease and MeshNode descriptor publication are persisted through the
 * provider. Remaining domain families still use the inherited framework-owned
 * repository while their record codecs are migrated.
 */
export class ZLinkLocationStoreRepository extends ZLinkInMemoryLocationStore {
  private readonly provider: ZLinkLocationStore;
  private readonly isolation: AuthorityIsolation;
  private isolationRelease?: Promise<void>;
  private readonly confirmedCapacities = new Map<string, ReadonlyMap<string, number> | undefined>();
  private generationFloor?: Promise<bigint>;
  private storeFormatReady = false;
  private storeId?: ZLinkStoreId;
  private confirmedOwnerCounter?: bigint;
  private readonly replacedOwnerIds = new Set<string>();
  private storeObserver?: ZLinkStoreObservationSink;
  private peerOwnerReadObserver?: ZLinkPeerOwnerReadObserver;
  private storeReachableValue = true;
  private readonly writerLease: ZLinkWriterLease;
  protected override readonly aggregateInventory: ZLinkAggregateInventoryStore;
  readonly relocationReplies: RelocationReplyStore;

  constructor(
    provider: ZLinkLocationStore,
    private readonly nowProvider: () => Date = () => new Date(),
    private readonly metrics?: ZLinkRuntimeMetrics,
    monotonicNowMs: () => number = () => performance.now(),
    ownerLeaseFencingMarginMs = zlinkRuntimeDefaultLocationOptions.ownerLeaseFencingMarginMs,
    lifetime?: StoreProviderLifetime,
    ownerLeaseReleaseDelayMs?: number
  ) {
    super(nowProvider, monotonicNowMs, ownerLeaseFencingMarginMs, ownerLeaseReleaseDelayMs);
    const repository = this;
    // Classify only failures of the opaque SPI, before interpreting its records.
    this.provider = {
      async read(key, signal) {
        const capturedStoreId = repository.storeId;
        let result: ZLinkStoreReadResult;
        try {
          result = await (lifetime === undefined
            ? provider.read(key, signal)
            : lifetime.invoke(provider.read, [key], signal));
        } catch (error) {
          const classified = locationStoreProviderFailure(error, signal);
          repository.recordProviderFailure(classified, signal);
          throw classified;
        }
        repository.setStoreReachable(true);
        repository.reportStoreAnswered(
          capturedStoreId,
          result.kind === 'found' ? result.value.storeNow : result.storeNow
        );
        return result;
      },
      async write(request, signal) {
        const capturedStoreId = repository.storeId;
        let result;
        try {
          const fencedRequest = fenceAuthorityWrites(request);
          result = await (lifetime === undefined
            ? provider.write(fencedRequest, signal)
            : lifetime.invoke(provider.write, [fencedRequest], signal));
        } catch (error) {
          const classified = locationStoreProviderFailure(error, signal);
          repository.recordProviderFailure(classified, signal);
          throw classified;
        }
        repository.setStoreReachable(true);
        if (result.kind === 'corrupt') {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost,
            'Location Store counter is corrupt.'
          );
        }
        repository.reportStoreAnswered(capturedStoreId, result.storeNow);
        return result;
      },
      async scan(request, signal) {
        const capturedStoreId = repository.storeId;
        let result: ZLinkStoreScanResult;
        try {
          result = await (lifetime === undefined
            ? provider.scan(request, signal)
            : lifetime.invoke(provider.scan, [request], signal));
        } catch (error) {
          const classified = locationStoreProviderFailure(error, signal);
          repository.recordProviderFailure(classified, signal);
          throw classified;
        }
        repository.setStoreReachable(true);
        if (result.kind === 'page') {
          repository.reportStoreAnswered(capturedStoreId, result.value.storeNow);
        }
        return result;
      }
    };
    this.isolation = new AuthorityIsolation(
      this.provider,
      this.ownerLeaseReleaseDelay,
      this.isolationCleanup.bind(this)
    );
    const holdsLease = (owner: ZLinkLocationOwnerToken) =>
      leaseValueCondition(ownerKey(owner.ownerId), owner);
    this.writerLease = new ZLinkWriterLease(holdsLease, async (owner, signal) =>
      sameLiveLease(await this.provider.read(ownerKey(owner.ownerId), signal), owner)
    );
    this.aggregateInventory = new ZLinkAggregateInventoryStore(
      this.provider,
      undefined,
      undefined,
      this.clearTerminalAggregateMarkers.bind(this),
      this.writerLease
    );
    this.relocationReplies = new RelocationReplyStore(this.provider, holdsLease);
  }

  get storeReachable(): boolean {
    return this.storeReachableValue;
  }

  setStoreObserver(observer?: ZLinkStoreObservationSink): void {
    this.storeObserver = observer;
    if (this.storeId !== undefined) {
      observer?.storeIdentified(Buffer.from(this.storeId).toString('hex'));
    }
  }

  setPeerOwnerReadObserver(observer?: ZLinkPeerOwnerReadObserver): void {
    this.peerOwnerReadObserver = observer;
  }

  getPeerOwnerReadObserver(): ZLinkPeerOwnerReadObserver | undefined {
    return this.peerOwnerReadObserver;
  }

  private setStoreReachable(reachable: boolean): void {
    if (this.storeReachableValue === reachable) return;
    this.storeReachableValue = reachable;
    this.storeObserver?.storeReachabilityChanged?.(reachable);
  }

  private recordProviderFailure(error: unknown, signal?: AbortSignal): void {
    if (signal?.aborted === true) {
      const reason = signal.reason;
      if (reason instanceof Error && reason.name === 'OwnerLeaseRenewTimeoutError') {
        this.setStoreReachable(false);
      }
      return;
    }
    if (
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.Unavailable
    ) {
      this.setStoreReachable(false);
    }
  }

  private reportStoreAnswered(capturedStoreId: ZLinkStoreId | undefined, storeNow: Date): void {
    if (capturedStoreId === undefined) return;
    this.storeObserver?.storeAnswered(Buffer.from(capturedStoreId).toString('hex'), storeNow);
  }

  private checkOwnerCounter(
    capturedStoreId: ZLinkStoreId | undefined,
    baseline: bigint | undefined,
    counter: ZLinkStoreReadResult
  ): boolean {
    if (capturedStoreId === undefined || this.storeId !== capturedStoreId) return true;
    const observed = counter.kind === 'missing' ? 0n : counterNextValue(counter);
    if (baseline !== undefined && observed < baseline) {
      this.storeObserver?.storeReplaced();
      return false;
    }
    if (this.confirmedOwnerCounter === undefined || observed > this.confirmedOwnerCounter) {
      this.confirmedOwnerCounter = observed;
    }
    return true;
  }

  /** Drops every value read from the previous Store, before this host joins the new one (§5.1). */
  forgetStore(replacedOwnerId?: string): void {
    if (replacedOwnerId !== undefined) this.replacedOwnerIds.add(replacedOwnerId);
    this.storeId = undefined;
    this.confirmedOwnerCounter = undefined;
    this.storeFormatReady = false;
    this.generationFloor = undefined;
    this.confirmedCapacities.clear();
    this.writerLease.forget();
    this.ownerLeaseReleaseDelay.storeChanged();
    this.isolation.storeChanged();
  }

  /** The first value read stays. A process that remembers one never creates another (§5.1). */
  private async identifyStore(signal?: AbortSignal): Promise<ZLinkStoreId> {
    if (this.storeId !== undefined) return this.storeId;
    const id = await readOrCreateStoreId(this.provider, signal);
    return this.assignStoreIdIfMissing(id);
  }

  private assignStoreIdIfMissing(id: ZLinkStoreId): ZLinkStoreId {
    if (this.storeId === undefined) {
      this.storeId = id;
      this.storeObserver?.storeIdentified(Buffer.from(id).toString('hex'));
    }
    return this.storeId;
  }

  [inspectRuntime]() {
    return { isolationRelease: this.isolationRelease };
  }

  private writeBounded(request: ZLinkStoreWriteRequest, failure: string, signal?: AbortSignal) {
    try {
      validateStoreWriteRequest(request);
    } catch (error) {
      if (!(error instanceof StoreBatchBoundError)) throw error;
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, failure);
    }
    return this.provider.write(request, signal);
  }

  private async observeStore<T>(operation: string, request: () => Promise<T>): Promise<T> {
    try {
      return await request();
    } catch (error) {
      if (
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.Unavailable
      ) {
        this.metrics?.recordLocationStoreError(operation);
      }
      throw error;
    }
  }

  confirmedCapacity(
    key: ZLinkMeshNodeDescriptorKey,
    limits: ZLinkMeshNodeDescriptor['populationCapacity']
  ): ZLinkMeshNodeDescriptor['populationCapacity'] | undefined {
    const record = this.confirmedCapacities.get(capacityScope(key));
    return record === undefined ? undefined : projectCapacityCounters(limits, record);
  }

  async ensureStoreFormat(signal?: AbortSignal): Promise<ZLinkStoreFormatResult> {
    // The format check runs once per repository; later lease renewals skip it (§8.2).
    if (this.storeFormatReady) return 'ready';
    // Judge format marker before creating/reading store-id so refused stores receive zero writes (§8.2).
    await validateStoreFormatMarker(this.provider, signal);
    const format = new ZLinkLocationStoreFormat(
      this.provider,
      await this.identifyStore(signal),
      signal
    );
    try {
      await format.initialize();
    } catch (error) {
      if (error instanceof ZLinkStoreChangedError) return 'storeChanged';
      throw error;
    }
    this.storeFormatReady = true;
    return 'ready';
  }

  private readGenerationFloor(): Promise<bigint> {
    // This Store value is immutable. Share the observation among concurrent reservations.
    this.generationFloor ??= this.provider
      .read(GENERATION_FLOOR_KEY)
      .then((read) => counterNextValue(read))
      .catch((error: unknown) => {
        this.generationFloor = undefined;
        throw error;
      });
    return this.generationFloor;
  }

  private async issueAuthorityGenerations(
    authority: ZLinkAuthorityKey,
    counters: readonly AuthorityCounter[],
    signal?: AbortSignal
  ) {
    const keys = authorityGenerationKeys(authority, counters);
    const reads = await Promise.all(keys.map((key) => this.provider.read(key, signal)));
    const floor = reads.some((read) => read.kind === 'missing')
      ? await this.readGenerationFloor()
      : 1n;
    const values = reads.map((read) => (read.kind === 'missing' ? floor : counterNextValue(read)));
    if (values.some((value) => value === MAX_GENERATION)) return undefined;
    return {
      values,
      conditions: keys.map((key, index) => conditionFor(key, reads[index]!)),
      mutations: keys.map((key, index): ZLinkStoreMutation => ({
        kind: 'put',
        key,
        bytes: encodeText((values[index]! + 1n).toString())
      }))
    };
  }

  // The lease deadline covers the complete acknowledgment scan, never the holder scan (§3.5).
  private scheduleIsolationRelease(scan: IsolationScan & { closed: Set<string> }) {
    if (this.isolationRelease !== undefined || scan.markers.length === 0) return;
    this.isolationRelease = this.releaseIsolations(scan)
      .catch((error: unknown) => {
        logDiagnostic(undefined, 'error', 'location', 'authority_isolation_release_failed', {
          message: 'Authority isolation cleanup failed. The next heartbeat will check it again.',
          detail: { storeKeys: scan.markers.map(({ row }) => row.key.value) },
          error
        });
      })
      .finally(() => {
        this.isolationRelease = undefined;
      });
  }

  private async releaseIsolations(
    scan: IsolationScan & { closed: Set<string> },
    signal?: AbortSignal
  ) {
    const due = await this.isolation.due(scan);
    if (due.length === 0) return;
    // Claims advance OWNER_COUNTER_KEY. A concurrent claim invalidates the holder snapshot.
    const capturedStoreId = this.storeId;
    const baseline = this.confirmedOwnerCounter;
    const counter = await this.provider.read(OWNER_COUNTER_KEY, signal);
    if (!this.checkOwnerCounter(capturedStoreId, baseline, counter)) return;
    if (counter.kind === 'missing') return;
    const nextGeneration = counterNextValue(counter);
    const leases: IsolationLease[] = [];
    let scanned: ZLinkStoreTimeObservation | undefined;
    for (const { key, value } of await this.isolation.rows(
      opaqueRecordPreimage('owner-lease', ''),
      signal,
      (storeNow) => (scanned = this.ownerLeaseReleaseDelay.observe(storeNow))
    )) {
      const lease = decodeOwnerRecord(value.bytes);
      const leaseGeneration = generation(lease.leaseGeneration);
      const expiresAtMs = requireOwnerLeaseExpiry(value).getTime();
      if (
        ownerKey(lease.ownerId).value !== key.value ||
        leaseGeneration >= nextGeneration ||
        expiresAtMs <= value.storeNow.getTime()
      )
        return;
      leases.push({ ownerId: lease.ownerId, leaseGeneration, expiresAtMs });
    }
    if (scanned === undefined || leases.length === 0) return;
    const markers = await this.isolation.waited(due, leases, scanned, signal);
    if (markers.length === 0) return;
    const released = await this.isolation.release(
      { before: scan.before, markers },
      conditionFor(OWNER_COUNTER_KEY, counter),
      signal
    );
    // A later scan installs its own set. A delayed release must never reopen that set.
    if (released !== undefined) for (const key of released) scan.closed.delete(key);
  }

  private async isolationCleanup(
    key: ZLinkAuthorityKey,
    value: ZLinkStoreValue,
    signal?: AbortSignal
  ): Promise<IsolationCleanup | undefined> {
    // Both permanent counters are next-to-issue values. An unissued ID owns no capacity
    // or creation request, even when its damaged row contains another allocation's JSON.
    const keys = authorityGenerationKeys(key, [OBJECT_COUNTER, AUTHORITY_OWNER_COUNTER]);
    const counters = await Promise.all(keys.map((counter) => this.provider.read(counter, signal)));
    const conditions = keys.map((counter, index) => conditionFor(counter, counters[index]!));
    const mutations: ZLinkStoreMutation[] = [];
    if (counters.every((counter) => counter.kind === 'missing')) return { conditions, mutations };
    const [object, owner] = counters;
    if (object.kind === 'missing' || owner.kind === 'missing') return undefined;

    let record: AuthorityRecord;
    try {
      record = parseAuthorityEnvelope(value.bytes, 'cleanup');
    } catch (error) {
      unreadableAuthorityRecord(authorityKey(key.value), error);
      return undefined;
    }
    const snapshot = record.snapshot;
    // Preserve valid legacy relocation slots. An unreadable ZLAU cannot supply cleanup
    // fields. The independently decoded aggregate and allocation own them (§3.5 4a).
    try {
      if (hasRelocationAuthority(snapshot.payload)) return undefined;
    } catch (error) {
      if (!isAuthorityDataLost(error)) throw error;
      unreadableAuthorityRecord(authorityKey(key.value), error);
    }
    const { allocation, pendingCreation } = snapshot;
    const identity = decodeAuthorityKey(key);
    const actor = allocation.objectKind === 'actor';
    const { actors, spots, spotType } = allocation.capacity;
    if (
      (readStoreCounter(object.value.bytes) ?? 0n) <= snapshot.objectGeneration ||
      (readStoreCounter(owner.value.bytes) ?? 0n) <= snapshot.authorityOwnerGeneration ||
      record.aggregate !== undefined ||
      record.visibleStoreVersion !== undefined ||
      snapshot.relocation !== undefined ||
      (identity.kind === 'actor') !== actor ||
      (allocation.state === 'reserved') !== (pendingCreation !== undefined) ||
      (actor
        ? actors !== 1 || spots !== 0 || spotType !== undefined
        : actors !== 0 ||
          spots !== 1 ||
          spotType?.count !== 1 ||
          spotType.objectKind !== allocation.objectKind ||
          spotType.stableType !== allocation.stableType)
    )
      return undefined;
    if (allocation.objectKind === 'user_spot') {
      const members = await this.readEndedSpotMembers(
        identity.globalId,
        snapshot.objectGeneration,
        signal,
        true
      );
      if (members.length !== 0) return undefined;
    }
    const descriptor = meshKey(allocation.descriptor.meshName, allocation.descriptor.rid);
    conditions.push(conditionFor(descriptor, await this.provider.read(descriptor, signal)));
    return { conditions, mutations, allocation };
  }

  // External changes to the raw row cannot end isolation. Only the release CAS removes the marker.
  private async requireVisibleAuthority(key: ZLinkStoreKey, signal?: AbortSignal) {
    if (await this.isolation.active(key, signal))
      throw unreadableAuthorityRecord(key, new Error('Authority isolation remains active.'));
  }

  private async decodeAuthorityRecord(
    key: ZLinkStoreKey,
    value: ZLinkStoreValue,
    signal?: AbortSignal,
    intent: 'read' | 'conditionalWrite' = 'read'
  ): Promise<AuthorityRecord> {
    let failure: ZLinkFrameworkException | undefined;
    for (;;) {
      let record: AuthorityRecord | undefined;
      try {
        record = parseAuthorityRecord(value.bytes);
      } catch (error) {
        failure = unreadableAuthorityRecord(key, error);
      }
      if (record !== undefined) {
        if (failure !== undefined) break;
        if (intent === 'read') await this.requireVisibleAuthority(key, signal);
        return record;
      }
      // Only an exact read can qualify a failed scan row. Recheck a replacement using its own bytes.
      const current = await this.provider.read(key, signal);
      if (current.kind === 'missing') break;
      if (
        current.value.version.value === value.version.value &&
        (await this.isolation.isolate(key, current.value, signal))
      )
        break;
      value = current.value;
    }
    throw failure;
  }

  private async decodeScannedAuthorityRecord(
    key: ZLinkStoreKey,
    value: ZLinkStoreValue,
    signal?: AbortSignal,
    intent: 'read' | 'conditionalWrite' = 'read'
  ): Promise<AuthorityRecord | undefined> {
    try {
      return await this.decodeAuthorityRecord(key, value, signal, intent);
    } catch (error) {
      if (!isAuthorityDataLost(error)) throw error;
      return undefined;
    }
  }

  override async readAuthority(
    key: ZLinkAuthorityKey,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityReadResult> {
    return this.observeStore('read', () => this.readAuthorityRequest(key, signal));
  }

  /**
   * Resolves one authority row. A peer can clear the marker and delete the aggregate values
   * after the row was read, so a missing or damaged aggregate value means data loss only while
   * the row is unchanged. A changed row is resolved again.
   */
  private async resolveAuthority<T>(
    key: ZLinkStoreKey,
    row: ZLinkStoreReadResult,
    resolve: (value: ZLinkStoreValue) => Promise<T>,
    signal?: AbortSignal
  ): Promise<T | Extract<ZLinkStoreReadResult, { readonly kind: 'missing' }>> {
    for (;;) {
      if (row.kind === 'missing') return row;
      try {
        return await resolve(row.value);
      } catch (error) {
        if (!(error instanceof UnresolvedAggregateValue)) throw error;
        const latest = await this.provider.read(key, signal);
        if (latest.kind === 'found' && latest.value.version.value === row.value.version.value)
          throw unreadableAuthorityRecord(key, error.cause);
        row = latest;
      }
    }
  }

  private async readAuthorityRequest(
    key: ZLinkAuthorityKey,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityReadResult> {
    const rowKey = authorityKey(key.value);
    const result = await this.resolveAuthority(
      rowKey,
      await this.provider.read(rowKey, signal),
      (value) => this.readAuthoritySnapshot(rowKey, value, signal),
      signal
    );
    if (result.kind === 'missing') {
      await this.requireVisibleAuthority(rowKey, signal);
      return { kind: 'missing', storeNow: result.storeNow };
    }
    return result;
  }

  override async listAuthorities(
    prefix: string,
    cursor: ZLinkAuthorityScanCursor | undefined,
    limit: number,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityScanResult> {
    return this.observeStore('read', () =>
      this.listAuthoritiesRequest(prefix, cursor, limit, signal)
    );
  }

  private async listAuthoritiesRequest(
    prefix: string,
    cursor: ZLinkAuthorityScanCursor | undefined,
    limit: number,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityScanResult> {
    if (!Number.isInteger(limit) || limit < 1 || limit > ZLINK_PROVIDER_MAX_PAGE_SIZE) {
      throw new RangeError(`Authority scan limit must be in 1..${ZLINK_PROVIDER_MAX_PAGE_SIZE}.`);
    }
    const scan = await this.provider.scan(
      {
        prefix: authorityScanPrefix(prefix),
        cursor:
          cursor === undefined ? undefined : ({ value: cursor.encoded } as ZLinkStoreScanCursor),
        limit
      },
      signal
    );
    if (scan.kind === 'expired') return { kind: 'scanExpired' };
    const items = [];
    for (const item of scan.value.items) {
      const key = tryDecodeScannedAuthorityKey(item.key);
      if (key === undefined || !key.value.startsWith(prefix)) continue;
      try {
        const snapshot = await this.resolveAuthority(
          item.key,
          { kind: 'found', value: item.value },
          (value) => this.readAuthoritySnapshot(item.key, value, signal),
          signal
        );
        if (snapshot.kind === 'snapshot') items.push({ key, snapshot });
      } catch (error) {
        if (!isAuthorityDataLost(error)) throw error;
      }
    }
    return {
      kind: 'page',
      items,
      nextCursor:
        scan.value.nextCursor === undefined
          ? undefined
          : ({ encoded: scan.value.nextCursor.value } as ZLinkAuthorityScanCursor)
    };
  }

  override async compareExchangeAuthority(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: ZLinkAuthorityStoreVersion,
    mutation: ZLinkAuthorityMutation,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityCompareExchangeResult> {
    return this.observeStore('compare_exchange', () =>
      this.compareExchangeAuthorityRequest(key, expectedStoreVersion, mutation, signal)
    );
  }

  private async compareExchangeAuthorityRequest(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: ZLinkAuthorityStoreVersion,
    mutation: ZLinkAuthorityMutation,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityCompareExchangeResult> {
    if (mutation.kind === 'rebindOwnerLease') validateAuthorityMutation(mutation);
    const rowKey = authorityKey(requireText(key.value, 'authority key'));
    for (;;) {
      signal?.throwIfAborted();
      const current = await this.resolveAuthority(
        rowKey,
        await this.provider.read(rowKey, signal),
        async (value) => {
          const { record, aggregate } = await this.readAuthorityAggregate(rowKey, value, signal);
          const snapshot = await this.projectAuthority(rowKey, value, record, aggregate, signal);
          return { kind: 'found' as const, value, record, snapshot };
        },
        signal
      );
      if (current.kind === 'missing') {
        return { kind: 'conflict', current: { kind: 'missing', storeNow: current.storeNow } };
      }
      const { record, snapshot } = current;
      if (
        record.snapshot.allocation.state !== 'active' ||
        snapshot.storeVersion.value !== expectedStoreVersion.value
      ) {
        return { kind: 'conflict', current: snapshot };
      }
      if (mutation.kind === 'newOwner') {
        const result = await this.publishStandaloneActorOwner(
          key,
          current.value.version,
          record,
          snapshot,
          mutation,
          signal
        );
        if (result !== undefined) return result;
        await macrotaskBoundary();
        continue;
      }
      const aggregateAbort =
        record.aggregate === undefined
          ? undefined
          : await this.preparedSourceAbortWrite(record, record.aggregate, mutation, signal);
      if (aggregateAbort === 'changed') continue;
      if (record.aggregate !== undefined && aggregateAbort === undefined) {
        return { kind: 'conflict', current: snapshot };
      }
      if (mutation.kind === 'rebindOwnerLease') {
        if (
          mutation.expectedOwner.ownerId !== record.snapshot.ownerId ||
          mutation.expectedOwner.leaseGeneration !== record.snapshot.ownerLeaseGeneration
        ) {
          return { kind: 'conflict', current: snapshot };
        }
        const descriptorKey = meshKey(
          record.snapshot.allocation.descriptor.meshName,
          record.snapshot.allocation.descriptor.rid
        );
        const [descriptorRead, targetLeaseRead] = await Promise.all([
          this.provider.read(descriptorKey, signal),
          this.provider.read(ownerKey(mutation.targetOwner.ownerId), signal)
        ]);
        if (
          liveTargetDescriptor(descriptorRead, targetLeaseRead, {
            meshName: record.snapshot.allocation.descriptor.meshName,
            nodeRid: record.snapshot.allocation.descriptor.rid,
            nodeLifecycleGeneration: record.snapshot.allocation.descriptorLifecycleGeneration,
            owner: mutation.targetOwner,
            generationTransition: 'preserve'
          }) === undefined
        ) {
          return { kind: 'conflict', current: snapshot };
        }
        const nextRecord: AuthorityRecord = {
          ...record,
          visibleStoreVersion: undefined,
          snapshot: {
            ...record.snapshot,
            ownerLeaseGeneration: mutation.targetOwner.leaseGeneration,
            payload: Buffer.from(mutation.payload),
            ...(mutation.relocation === undefined
              ? {}
              : { relocation: mutation.relocation ?? undefined })
          }
        };
        const result = await this.provider.write(
          {
            conditions: [
              { kind: 'version', key: rowKey, expected: current.value.version },
              versionCondition(descriptorKey, descriptorRead),
              leaseValueCondition(ownerKey(mutation.targetOwner.ownerId), mutation.targetOwner)
            ],
            mutations: [{ kind: 'put', key: rowKey, bytes: encodeAuthorityRecord(nextRecord) }]
          },
          signal
        );
        if (result.kind === 'conflict') {
          await macrotaskBoundary();
          continue;
        }
        const storeVersion = result.putVersions.find(
          (entry) => entry.key.value === rowKey.value
        )?.version;
        if (storeVersion === undefined) {
          throw new Error('Authority lease rebind did not return a row version.');
        }
        const stored = authoritySnapshot(nextRecord.snapshot, storeVersion, result.storeNow);
        const { kind: _kind, ...withoutKind } = stored;
        return { kind: 'stored', ...withoutKind };
      }
      if (
        mutation.kind === 'restore' &&
        (mutation.expectedOwner.ownerId !== record.snapshot.ownerId ||
          mutation.expectedOwner.leaseGeneration !== record.snapshot.ownerLeaseGeneration)
      ) {
        return { kind: 'conflict', current: snapshot };
      }
      const currentOwner = {
        ownerId: record.snapshot.ownerId,
        leaseGeneration: record.snapshot.ownerLeaseGeneration
      };
      const leaseKey = ownerKey(currentOwner.ownerId);
      if (
        mutation.kind !== 'restore' &&
        !sameLiveOwner(await this.provider.read(leaseKey, signal), record.snapshot)
      ) {
        return { kind: 'conflict', current: snapshot };
      }
      const reincarnating =
        mutation.kind === 'put' && mutation.generationTransition === 'reincarnate';
      const counters: readonly AuthorityCounter[] = reincarnating
        ? [OBJECT_COUNTER, AUTHORITY_OWNER_COUNTER]
        : [];
      const generations =
        counters.length === 0
          ? undefined
          : await this.issueAuthorityGenerations(key, counters, signal);
      if (counters.length !== 0 && generations === undefined)
        return { kind: 'generationExhausted' };
      const nextRecord: AuthorityRecord | undefined =
        mutation.kind === 'delete'
          ? undefined
          : {
              ...record,
              aggregate: undefined,
              visibleStoreVersion: undefined,
              snapshot: {
                ...record.snapshot,
                ...(reincarnating ? { objectGeneration: generations!.values[0]! } : {}),
                ...(generations === undefined
                  ? {}
                  : {
                      authorityOwnerGeneration: generations.values[reincarnating ? 1 : 0]!
                    }),
                payload: Buffer.from(mutation.payload),
                ...(aggregateAbort !== undefined && record.snapshot.relocation !== undefined
                  ? // The Preserve aborts the prepared relocation in the same write.
                    { relocation: { ...record.snapshot.relocation, phase: 'aborted' as const } }
                  : mutation.relocation === undefined
                    ? {}
                    : { relocation: mutation.relocation ?? undefined })
              }
            };
      const actor =
        mutation.kind !== 'delete' && record.snapshot.allocation.objectKind === 'actor'
          ? decodeActorAuthorityPayload(
              serviceRelocationAuthorityApplicationPayload(mutation.payload)
            )
          : undefined;
      const previousActor =
        actor === undefined
          ? undefined
          : decodeActorAuthorityPayload(
              serviceRelocationAuthorityApplicationPayload(record.snapshot.payload)
            );
      const membershipConditions =
        actor?.currentSpotKind === ZLinkSpotKind.User &&
        (previousActor?.currentSpotKind !== ZLinkSpotKind.User ||
          previousActor.currentSpotId !== actor.currentSpotId ||
          previousActor.currentSpotGeneration !== actor.currentSpotGeneration)
          ? await this.userSpotMembershipConditions(
              actor.currentSpotId,
              actor.currentSpotGeneration,
              signal,
              currentOwner
            )
          : [];
      if (!Array.isArray(membershipConditions))
        return {
          kind: 'conflict',
          current: snapshot,
          membershipFailure: membershipConditions.failureKind
        };
      const result = await this.provider.write(
        {
          conditions: [
            { kind: 'version', key: rowKey, expected: current.value.version },
            ...membershipConditions,
            ...(aggregateAbort?.conditions ?? []),
            ...(mutation.kind === 'restore' ? [] : [leaseValueCondition(leaseKey, currentOwner)]),
            ...(generations?.conditions ?? [])
          ],
          mutations:
            mutation.kind === 'delete'
              ? [
                  { kind: 'delete', key: rowKey },
                  ...capacityMutations({ ...record.snapshot.allocation, active: -1 })
                ]
              : [
                  { kind: 'put', key: rowKey, bytes: encodeAuthorityRecord(nextRecord!) },
                  ...(aggregateAbort?.mutations ?? []),
                  ...(generations?.mutations ?? [])
                ]
        },
        signal
      );
      if (result.kind === 'conflict') {
        await macrotaskBoundary();
        continue;
      }
      const storeVersion = result.putVersions.find(
        (entry) => entry.key.value === rowKey.value
      )?.version;
      if (mutation.kind === 'delete') {
        return {
          kind: 'deleted',
          storeVersion: {
            value: (storeVersion ?? current.value.version).value
          } as ZLinkAuthorityStoreVersion,
          storeNow: result.storeNow
        };
      }
      if (storeVersion === undefined) {
        throw new Error('Authority compare-exchange did not return a row version.');
      }
      const stored = authoritySnapshot(nextRecord!.snapshot, storeVersion, result.storeNow);
      const { kind: _kind, ...withoutKind } = stored;
      return { kind: 'stored', ...withoutKind };
    }
  }

  private async publishStandaloneActorOwner(
    key: ZLinkAuthorityKey,
    version: ZLinkStoreVersion,
    record: AuthorityRecord,
    current: ZLinkAuthoritySnapshot,
    mutation: Extract<ZLinkAuthorityMutation, { kind: 'newOwner' }>,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityCompareExchangeResult | undefined> {
    if (record.aggregate !== undefined) return { kind: 'conflict', current };
    const change = standaloneActorOwnerChange(key, current, mutation);
    if (change === undefined) return { kind: 'conflict', current };
    const { actor, owner, allocation, relocation } = change;
    const rowKey = authorityKey(key.value);
    const { meshName, rid: nodeRid } = allocation.descriptor;
    const descriptorKey = meshKey(meshName, nodeRid);
    const leaseKey = ownerKey(owner.ownerId);
    const [leaseRead, descriptorRead, generations] = await Promise.all([
      this.provider.read(leaseKey, signal),
      this.provider.read(descriptorKey, signal),
      this.issueAuthorityGenerations(key, [AUTHORITY_OWNER_COUNTER], signal)
    ]);
    if (
      leaseRead.kind === 'missing' ||
      !matchesLiveOwnerLease(leaseRead, owner.ownerId, owner.leaseGeneration) ||
      generations === undefined
    ) {
      return generations === undefined
        ? { kind: 'generationExhausted' }
        : { kind: 'conflict', current };
    }
    if (descriptorRead.kind === 'missing') return { kind: 'conflict', current };
    const descriptor = reviveMeshDescriptor(
      decodeCanonicalDescriptorRecord<ZLinkMeshNodeDescriptor>(descriptorRead.value.bytes)
        .descriptor
    );
    if (generations.values[0]! <= current.authorityOwnerGeneration) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.DataLost,
        'The Location Store authority owner counter precedes its authority.'
      );
    }
    const capacityConditions =
      capacityScope(descriptor) === capacityScope(current.allocation.descriptor)
        ? []
        : capacityReservationConditions(descriptor, allocation.capacity);
    if (capacityConditions === undefined) return { kind: 'conflict', current };
    const membershipConditions =
      actor.currentSpotKind === ZLinkSpotKind.User
        ? await this.userSpotMembershipConditions(
            actor.currentSpotId,
            actor.currentSpotGeneration,
            signal,
            owner
          )
        : [];
    if (!Array.isArray(membershipConditions)) {
      return { kind: 'conflict', current, membershipFailure: membershipConditions.failureKind };
    }

    const next: StoredAuthoritySnapshot = {
      ...record.snapshot,
      payload: Buffer.from(mutation.payload),
      authorityOwnerGeneration: generations.values[0]!,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      allocation,
      relocation
    };
    const conditions: ZLinkStoreCondition[] = [
      { kind: 'version', key: rowKey, expected: version },
      leaseValueCondition(leaseKey, owner),
      versionCondition(descriptorKey, descriptorRead),
      ...generations.conditions,
      ...capacityConditions,
      ...membershipConditions
    ];
    const mutations: ZLinkStoreMutation[] = [
      {
        kind: 'put',
        key: rowKey,
        bytes: encodeAuthorityRecord({
          ...record,
          visibleStoreVersion: undefined,
          snapshot: next
        })
      },
      ...generations.mutations
    ];
    const replyBatch = RelocationReplyStore.acceptedBatch(mutation.acceptedReplies, owner);
    conditions.push(...replyBatch.conditions);
    mutations.push(...replyBatch.mutations);
    mutations.push(
      ...capacityMutations(
        ...(capacityScope(descriptor) === capacityScope(current.allocation.descriptor)
          ? []
          : [
              {
                descriptor: current.allocation.descriptor,
                capacity: current.allocation.capacity,
                active: -1 as const
              },
              { descriptor, capacity: allocation.capacity, active: 1 as const }
            ])
      )
    );
    const result = await this.provider.write({ conditions, mutations }, signal);
    if (result.kind === 'conflict') {
      if (!(await this.capacityStillAvailable(capacityConditions, signal)))
        return { kind: 'conflict', current };
      return undefined;
    }
    const storedVersion = result.putVersions.find(({ key }) => key.value === rowKey.value)?.version;
    if (storedVersion === undefined)
      throw new Error('Standalone Actor relocation did not return an authority version.');
    const { kind: _kind, ...stored } = authoritySnapshot(next, storedVersion, result.storeNow);
    return { kind: 'stored', ...stored };
  }

  override async prepareAggregate(
    request: ZLinkAggregatePrepareRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkAggregatePrepareResult> {
    return this.observeStore('compare_exchange', () =>
      this.prepareAggregateRequest(request, signal, deadlineUnixMs)
    );
  }

  private async prepareAggregateRequest(
    request: ZLinkAggregatePrepareRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkAggregatePrepareResult> {
    validateProviderAggregateRequest(request);
    if (
      request.participants.some(({ relocation }) => relocation !== undefined) &&
      request.representativeAuthorityKey?.value !==
        selectRelocationRepresentativeAuthorityKey(
          request.participants.map(({ authorityKey }) => authorityKey)
        ).value
    )
      return { kind: 'conflict' };
    const fence = aggregateFence(request.aggregateId, request.aggregateGeneration);
    const rowKey = aggregateKey(fence);
    const inventory =
      request.sealedInventoryDigest === undefined
        ? this.aggregateInventory.plan(request)
        : undefined;
    const digest = inventory?.digest ?? request.sealedInventoryDigest!;
    const preparing = aggregateRecord(request, digest);
    const preparingBytes = encodeAggregateRecord(preparing);
    const aggregateRead = await this.provider.read(rowKey, signal);
    if (aggregateRead.kind === 'found') {
      const existing = decodeAggregateRecord(aggregateRead.value.bytes, fence);
      const reconciled = await this.reconcileAggregatePrepare(
        existing,
        aggregateRead.value.version,
        preparingBytes,
        fence,
        signal,
        request
      );
      if (reconciled !== undefined) return reconciled;
    } else {
      const writer = this.writerLease.condition();
      if (writer === undefined) return { kind: 'conflict' };
      try {
        await inventory?.write(signal);
      } catch (error) {
        if (error instanceof ZLinkAggregateInventoryConflictError) return { kind: 'conflict' };
        throw error;
      }
      const isolation = await this.isolation.groupCondition(request.participants, signal);
      if (isolation === undefined) return { kind: 'conflict' };
      const claimed = await this.provider.write(
        {
          conditions: [{ kind: 'missing', key: rowKey }, isolation, writer],
          mutations: [{ kind: 'put', key: rowKey, bytes: preparingBytes }]
        },
        signal
      );
      if (claimed.kind === 'conflict') {
        const raced = await this.provider.read(rowKey, signal);
        if (raced.kind === 'missing') return { kind: 'conflict' };
        const existing = decodeAggregateRecord(raced.value.bytes, fence);
        const reconciled = await this.reconcileAggregatePrepare(
          existing,
          raced.value.version,
          preparingBytes,
          fence,
          signal,
          request
        );
        if (reconciled !== undefined) return reconciled;
      }
    }
    try {
      if (aggregateRead.kind === 'found') await inventory?.write(signal);
      const entries =
        inventory?.entries ??
        (await this.aggregateInventory.read(fence, Buffer.from(digest, 'hex'), signal));
      if (entries.length !== request.participants.length) {
        throw new Error('Aggregate inventory count differs from prepare.');
      }

      let sourceCapacity: ZLinkCapacityVector = { actors: 0, spots: 0 };
      const targetAuthorityOwnerGenerations = new Map<string, bigint>();
      for (let index = 0; index < request.participants.length; index++) {
        const participant = request.participants[index]!;
        const entry = entries[index]!;
        if (
          entry.authorityKey !== participant.authorityKey.value ||
          entry.ownerTransition !== participant.ownerTransition
        ) {
          throw new Error('Aggregate inventory participant differs from prepare.');
        }
        const authorityRowKey = authorityKey(entry.authorityKey);
        const current = await this.provider.read(authorityRowKey, signal);
        if (current.kind === 'missing') {
          await this.abortAggregateStaging(fence, signal);
          return { kind: 'conflict' };
        }
        const record = await this.decodeAuthorityRecord(authorityRowKey, current.value, signal);
        if (sameAggregateMarkerEntry(record.aggregate, fence, index, entry)) {
          targetAuthorityOwnerGenerations.set(
            participant.authorityKey.value,
            record.aggregate!.targetAuthorityOwnerGeneration
          );
          if (participant.ownerTransition === 'newOwner') {
            sourceCapacity = addCapacityVector(sourceCapacity, record.snapshot.allocation.capacity);
          }
          continue;
        }
        if (
          record.aggregate !== undefined ||
          record.snapshot.allocation.state !== 'active' ||
          current.value.version.value !== participant.expectedStoreVersion.value
        ) {
          await this.abortAggregateStaging(fence, signal);
          return { kind: 'conflict' };
        }
        if (participant.ownerTransition === 'preserve') {
          const lease = await this.provider.read(ownerKey(record.snapshot.ownerId), signal);
          if (!sameLiveOwner(lease, record.snapshot)) {
            await this.abortAggregateStaging(fence, signal);
            return { kind: 'conflict' };
          }
        } else {
          sourceCapacity = addCapacityVector(sourceCapacity, record.snapshot.allocation.capacity);
        }
        const generations =
          participant.ownerTransition === 'newOwner'
            ? await this.issueAuthorityGenerations(
                participant.authorityKey,
                [AUTHORITY_OWNER_COUNTER],
                signal
              )
            : undefined;
        if (participant.ownerTransition === 'newOwner' && generations === undefined) {
          await this.abortAggregateStaging(fence, signal);
          return { kind: 'generationExhausted' };
        }
        const targetAuthorityOwnerGeneration =
          generations?.values[0] ?? record.snapshot.authorityOwnerGeneration;
        if (
          generations !== undefined &&
          targetAuthorityOwnerGeneration <= record.snapshot.authorityOwnerGeneration
        ) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost,
            'The Location Store authority owner counter precedes its authority.'
          );
        }
        const marker: AggregateParticipantFenceRecord = {
          aggregateId: fence.aggregateId.value,
          aggregateGeneration: fence.aggregateGeneration,
          index,
          expectedStoreVersion: entry.expectedStoreVersion,
          ownerTransition: participant.ownerTransition,
          targetAuthorityOwnerGeneration,
          authorityPayloadSha256: entry.authorityPayloadSha256,
          membershipMutationSha256: entry.membershipMutationSha256
        };
        const stored = await this.provider.write(
          {
            conditions: [
              { kind: 'version', key: authorityRowKey, expected: current.value.version },
              // A peer that settled this aggregate can already have deleted its record.
              { kind: 'value', key: rowKey, expected: preparingBytes },
              ...(generations?.conditions ?? [])
            ],
            mutations: [
              {
                kind: 'put',
                key: authorityRowKey,
                bytes: encodeAuthorityRecord({
                  ...record,
                  aggregate: marker,
                  snapshot: {
                    ...record.snapshot,
                    relocation: participant.relocation ?? record.snapshot.relocation
                  },
                  visibleStoreVersion: current.value.version.value
                } satisfies AuthorityRecord)
              },
              ...(generations?.mutations ?? [])
            ]
          },
          signal
        );
        if (stored.kind === 'conflict') {
          const raced = await this.provider.read(authorityRowKey, signal);
          if (raced.kind === 'found') {
            const racedRecord = await this.decodeAuthorityRecord(
              authorityRowKey,
              raced.value,
              signal
            );
            if (sameAggregateMarkerEntry(racedRecord.aggregate, fence, index, entry)) {
              targetAuthorityOwnerGenerations.set(
                participant.authorityKey.value,
                racedRecord.aggregate!.targetAuthorityOwnerGeneration
              );
              continue;
            }
          }
          // A peer can be in the middle of publishing this same aggregate.
          // Do not abort its shared aggregate row merely because this attempt
          // lost a marker CAS; re-enter and adopt its terminal state.
          const aggregateRaced = await this.provider.read(rowKey, signal);
          if (aggregateRaced.kind === 'found') {
            const aggregateRecord = decodeAggregateRecord(aggregateRaced.value.bytes, fence);
            if (
              sameAggregatePrepare(aggregateRecord, preparingBytes) &&
              (aggregateRecord.state === 'preparing' || aggregateRecord.state === 'prepared')
            ) {
              return await this.prepareAggregateRequest(request, signal, deadlineUnixMs);
            }
          }

          await this.abortAggregateStaging(fence, signal);
          return { kind: 'conflict' };
        }
        targetAuthorityOwnerGenerations.set(
          participant.authorityKey.value,
          targetAuthorityOwnerGeneration
        );
      }
      if (!sameCapacity(sourceCapacity, request.capacity)) {
        await this.abortAggregateStaging(fence, signal);
        return { kind: 'conflict' };
      }

      let capacityConflict = false;
      for (;;) {
        throwIfOperationExpired(signal, deadlineUnixMs);
        const aggregateRead = await this.provider.read(rowKey, signal);
        if (aggregateRead.kind === 'missing') return { kind: 'conflict' };
        const latest = decodeAggregateRecord(aggregateRead.value.bytes, fence);
        const reconciled = await this.reconcileAggregatePrepare(
          latest,
          aggregateRead.value.version,
          preparingBytes,
          fence,
          signal,
          request
        );
        if (reconciled !== undefined) return reconciled;

        const capacity = await this.readTargetCapacity(
          aggregateTarget(request),
          request.capacity,
          signal
        );
        if (
          capacity === undefined ||
          (capacityConflict && !(await this.capacityStillAvailable(capacity.limits, signal)))
        ) {
          await this.abortAggregateStaging(fence, signal);
          return { kind: 'conflict' };
        }

        const isolation = await this.isolation.groupCondition(entries, signal);
        if (isolation === undefined) return { kind: 'conflict' };
        const reserved = await this.provider.write(
          {
            conditions: [
              { kind: 'version', key: rowKey, expected: aggregateRead.value.version },
              isolation,
              ...capacity.conditions,
              ...capacity.limits
            ],
            mutations: [
              {
                kind: 'put',
                key: rowKey,
                bytes: encodeAggregateRecord({ ...latest, state: 'prepared' })
              },
              ...capacityMutations({
                descriptor: request.targetDescriptor,
                capacity: request.capacity,
                pending: 1
              })
            ]
          },
          signal
        );
        if (reserved.kind === 'applied') {
          return { kind: 'prepared', fence, targetAuthorityOwnerGenerations };
        }

        capacityConflict = true;
      }
    } catch (error) {
      // The provider can lose the response after applying a write.
      try {
        const read = await this.provider.read(rowKey, signal);
        if (read.kind === 'found') {
          const existing = decodeAggregateRecord(read.value.bytes, fence);
          const reconciled = await this.reconcileAggregatePrepare(
            existing,
            read.value.version,
            preparingBytes,
            fence,
            signal,
            request
          );
          if (reconciled !== undefined) return reconciled;
        }
        await this.abortAggregateStaging(fence, signal);
      } catch {
        // A failed recovery does not replace the original prepare failure.
        throw error;
      }
      throw error;
    }
  }

  private async reconcileAggregatePrepare(
    record: AggregateRecord,
    expectedVersion: ZLinkStoreVersion,
    preparingBytes: Uint8Array,
    fence: ZLinkAggregateFence,
    signal: AbortSignal | undefined,
    request: ZLinkAggregatePrepareRequest
  ): Promise<ZLinkAggregatePrepareResult | undefined> {
    if (!sameAggregatePrepare(record, preparingBytes)) return { kind: 'conflict' };
    if (record.state === 'prepared') {
      const inventory = await this.readAggregateInventoryOrConcurrentChange(
        fence,
        aggregateKey(fence),
        expectedVersion,
        record,
        signal
      );
      if (inventory.kind === 'changed') {
        return inventory.latest?.state === 'committed' ? { kind: 'stale' } : { kind: 'conflict' };
      }
      if (!(await this.replaceRepresentativeAttempt(request, fence, inventory.entries, signal))) {
        return { kind: 'conflict' };
      }
      const targetAuthorityOwnerGenerations = new Map<string, bigint>();
      for (let index = 0; index < inventory.entries.length; index++) {
        const entry = inventory.entries[index]!;
        const current = await this.provider.read(authorityKey(entry.authorityKey), signal);
        if (current.kind !== 'found') continue;
        const authority = await this.decodeAuthorityRecord(
          authorityKey(entry.authorityKey),
          current.value,
          signal
        );
        if (sameAggregateMarkerEntry(authority.aggregate, fence, index, entry)) {
          targetAuthorityOwnerGenerations.set(
            entry.authorityKey,
            authority.aggregate!.targetAuthorityOwnerGeneration
          );
        }
      }
      return {
        kind: 'alreadyPrepared',
        fence,
        ...(targetAuthorityOwnerGenerations.size === inventory.entries.length
          ? { targetAuthorityOwnerGenerations }
          : {})
      };
    }
    if (record.state === 'committed') return { kind: 'stale' };
    if (record.state === 'aborted') return { kind: 'conflict' };
    return undefined;
  }

  private async replaceRepresentativeAttempt(
    request: ZLinkAggregatePrepareRequest,
    fence: ZLinkAggregateFence,
    entries: readonly StoredAggregateInventoryEntry[],
    signal?: AbortSignal
  ): Promise<boolean> {
    if (request.participants.every(({ relocation }) => relocation === undefined))
      return (await this.isolation.groupCondition(entries, signal)) !== undefined;
    const representativeKey = request.representativeAuthorityKey?.value;
    const representativeIndex =
      representativeKey === undefined
        ? -1
        : request.participants.findIndex(
            ({ authorityKey }) => authorityKey.value === representativeKey
          );
    if (representativeIndex < 0) return false;
    const entry = entries[representativeIndex]!;
    const participant = request.participants[representativeIndex]!;
    if (entry.authorityKey !== participant.authorityKey.value) return false;
    const key = authorityKey(entry.authorityKey);
    for (;;) {
      const current = await this.provider.read(key, signal);
      if (current.kind !== 'found') return false;
      const record = await this.decodeAuthorityRecord(key, current.value, signal);
      if (!sameAggregateMarkerEntry(record.aggregate, fence, representativeIndex, entry)) {
        return false;
      }
      const replacement = replaceAuthorityRelocationAttempt(
        record.snapshot.relocation,
        participant.relocation
      );
      if (replacement === undefined) {
        return false;
      }
      const isolation = await this.isolation.groupCondition(entries, signal);
      if (isolation === undefined) return false;
      if (replacement === record.snapshot.relocation) return true;
      const stored = await this.provider.write(
        {
          conditions: [{ kind: 'version', key, expected: current.value.version }, isolation],
          mutations: [
            {
              kind: 'put',
              key,
              bytes: encodeAuthorityRecord({
                ...record,
                snapshot: { ...record.snapshot, relocation: replacement }
              })
            }
          ]
        },
        signal
      );
      if (stored.kind === 'applied') return true;
    }
  }

  private async readTargetCapacity(
    target: ZLinkObjectCommitRequest['target'],
    capacity: ZLinkCapacityVector,
    signal?: AbortSignal
  ) {
    const targetDescriptorKey = meshKey(target.meshName, target.nodeRid);
    const targetLeaseKey = ownerKey(target.owner.ownerId);
    const [descriptorRead, leaseRead] = await Promise.all([
      this.provider.read(targetDescriptorKey, signal),
      this.provider.read(targetLeaseKey, signal)
    ]);
    const descriptor = liveTargetDescriptor(descriptorRead, leaseRead, target);
    if (descriptor === undefined) return undefined;
    const limits = capacityReservationConditions(descriptor, capacity);
    if (limits === undefined) return undefined;
    return {
      conditions: [
        versionCondition(targetDescriptorKey, descriptorRead),
        leaseValueCondition(targetLeaseKey, target.owner)
      ],
      limits
    };
  }

  private async capacityStillAvailable(
    conditions: readonly ZLinkStoreCondition[],
    signal?: AbortSignal
  ): Promise<boolean> {
    // Location runtime §6.1 and Location Store §4.1: recheck eligibility before
    // probing the capacity conditions alone after an opaque Store conflict.
    return (
      conditions.length === 0 ||
      (await this.provider.write({ conditions, mutations: [] }, signal)).kind === 'applied'
    );
  }

  override async commitAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal,
    targetAttemptGeneration?: bigint,
    representativeAuthorityKey?: ZLinkAuthorityKey,
    deferMarkerNormalization?: boolean
  ): Promise<ZLinkAggregateCommitResult> {
    return this.observeStore('compare_exchange', () =>
      this.commitAggregateRequest(
        fence,
        signal,
        targetAttemptGeneration,
        representativeAuthorityKey,
        deferMarkerNormalization
      )
    );
  }

  private async commitAggregateRequest(
    fence: ZLinkAggregateFence,
    signal: AbortSignal | undefined,
    targetAttemptGeneration?: bigint,
    representativeAuthorityKey?: ZLinkAuthorityKey,
    deferMarkerNormalization?: boolean
  ): Promise<ZLinkAggregateCommitResult> {
    validateAggregateFence(fence);
    return await this.commitAggregateCore(
      fence,
      signal,
      targetAttemptGeneration,
      representativeAuthorityKey,
      deferMarkerNormalization
    );
  }

  private async commitAggregateCore(
    fence: ZLinkAggregateFence,
    signal: AbortSignal | undefined,
    targetAttemptGeneration?: bigint,
    representativeAuthorityKey?: ZLinkAuthorityKey,
    deferMarkerNormalization?: boolean
  ): Promise<ZLinkAggregateCommitResult> {
    for (;;) {
      signal?.throwIfAborted();
      const rowKey = aggregateKey(fence);
      let aggregateRead = await this.provider.read(rowKey, signal);
      if (aggregateRead.kind === 'missing') return { kind: 'stale' };
      let aggregate = decodeAggregateRecord(aggregateRead.value.bytes, fence);
      if (aggregate.state === 'committed') {
        if (deferMarkerNormalization !== true) {
          await this.normalizeCommittedAggregate(fence, aggregate, signal);
        }
        return { kind: 'alreadyCommitted' };
      }
      if (aggregate.state !== 'prepared') return { kind: 'stale' };
      const inventory = await this.readAggregateInventoryOrConcurrentChange(
        fence,
        rowKey,
        aggregateRead.value.version,
        aggregate,
        signal
      );
      if (inventory.kind === 'changed') {
        if (inventory.latest?.state === 'committed') {
          if (deferMarkerNormalization !== true) {
            await this.normalizeCommittedAggregate(fence, inventory.latest, signal);
          }
          return { kind: 'alreadyCommitted' };
        }
        return { kind: 'stale' };
      }
      const entries = inventory.entries;
      if (entries.length !== aggregate.participantCount) {
        throw new Error('Aggregate inventory count differs from its authority record.');
      }
      const representativeKey = representativeAuthorityKey?.value;
      const representativeIndex =
        representativeKey === undefined
          ? -1
          : entries.findIndex(({ authorityKey: key }) => key === representativeKey);
      if (
        representativeIndex >= 0 &&
        representativeKey !==
          selectRelocationRepresentativeAuthorityKey(
            entries.map(({ authorityKey: key }) => ({ value: key }) as ZLinkAuthorityKey)
          ).value
      )
        return { kind: 'stale' };
      const authorityRows = [];
      for (let index = 0; index < entries.length; index++) {
        const entry = entries[index]!;
        const rowKeyForParticipant = authorityKey(entry.authorityKey);
        const current = await this.provider.read(rowKeyForParticipant, signal);
        if (current.kind === 'missing') return { kind: 'stale' };
        const record = await this.decodeAuthorityRecord(
          rowKeyForParticipant,
          current.value,
          signal
        );
        if (!sameAggregateMarkerEntry(record.aggregate, fence, index, entry)) {
          // A competing committer may already have published the aggregate and
          // normalized this participant before this reader reached it.  The
          // committed aggregate is the terminal outcome to adopt, not a stale
          // failure caused by observing the post-normalization row.
          const latest = await this.provider.read(rowKey, signal);
          if (latest.kind === 'found') {
            const latestAggregate = decodeAggregateRecord(latest.value.bytes, fence);
            if (latestAggregate.state === 'committed') {
              if (deferMarkerNormalization !== true) {
                await this.normalizeCommittedAggregate(fence, latestAggregate, signal);
              }
              return { kind: 'alreadyCommitted' };
            }
          }
          return { kind: 'stale' };
        }
        authorityRows.push({
          index,
          key: rowKeyForParticipant,
          current,
          record,
          entry,
          payload: projectRelocationAuthorityPayload(entry.authorityPayload, {
            owner: aggregate.targetOwner,
            descriptor: aggregate.targetDescriptor,
            nodeGeneration: aggregate.targetDescriptorLifecycleGeneration,
            objectGeneration: record.snapshot.objectGeneration,
            ownerTransition: entry.ownerTransition
          })
        });
      }

      const targetLeaseKey = ownerKey(aggregate.targetOwner.ownerId);
      const leaseRead = await this.provider.read(targetLeaseKey, signal);
      if (
        leaseRead.kind !== 'found' ||
        !matchesLiveOwnerLease(
          leaseRead,
          aggregate.targetOwner.ownerId,
          aggregate.targetOwner.leaseGeneration
        )
      ) {
        return { kind: 'stale' };
      }

      const capacityChanges = capacityMutations(
        {
          descriptor: aggregate.targetDescriptor,
          capacity: aggregate.capacity,
          pending: -1,
          active: 1
        },
        ...authorityRows
          .filter((row) => row.entry.ownerTransition === 'newOwner')
          .map((row) => ({ ...row.record.snapshot.allocation, active: -1 as const }))
      );
      const membershipConditions: SingleKeyCondition[] = [];
      for (const row of authorityRows) {
        if (row.record.snapshot.allocation.objectKind !== 'actor') continue;
        const actor = decodeActorAuthorityPayload(
          serviceRelocationAuthorityApplicationPayload(row.payload)
        );
        if (actor?.currentSpotKind !== ZLinkSpotKind.User) continue;
        const spotKey = encodeAuthorityKey('user_spot', actor.currentSpotId);
        const participantSpot = authorityRows.find(
          (candidate) => candidate.entry.authorityKey === spotKey.value
        );
        if (participantSpot !== undefined) {
          if (
            participantSpot.record.snapshot.allocation.objectKind !== 'user_spot' ||
            participantSpot.record.snapshot.objectGeneration !== actor.currentSpotGeneration
          )
            return { kind: 'stale' };
          continue;
        }
        if (
          membershipConditions.some(
            (condition) => condition.key.value === authorityKey(spotKey.value).value
          )
        )
          continue;
        const conditions = await this.userSpotMembershipConditions(
          actor.currentSpotId,
          actor.currentSpotGeneration,
          signal,
          aggregate.targetOwner
        );
        if (!Array.isArray(conditions)) return { kind: 'stale' };
        membershipConditions.push(
          ...conditions.filter(
            (condition) =>
              !membershipConditions.some((existing) => existing.key.value === condition.key.value)
          )
        );
      }
      const relocationMutations: ZLinkStoreMutation[] = [];
      for (const row of authorityRows) {
        const isRepresentative = row.index === representativeIndex;
        const relocation = commitAuthorityRelocation(
          row.record.snapshot.relocation,
          fence.aggregateId.value,
          isRepresentative ? targetAttemptGeneration : undefined
        );
        if (
          isRepresentative &&
          row.record.snapshot.relocation?.phase === 'prepared' &&
          (targetAttemptGeneration === undefined || relocation === undefined)
        )
          return { kind: 'stale' };
        if (relocation === undefined) continue;
        relocationMutations.push({
          kind: 'put',
          key: row.key,
          bytes: encodeAuthorityRecord({
            ...row.record,
            snapshot: { ...row.record.snapshot, relocation }
          })
        });
      }
      if (
        authorityRows.some(
          (row) =>
            row.record.snapshot.relocation?.relocationId === fence.aggregateId.value &&
            row.record.snapshot.relocation.phase === 'prepared'
        ) &&
        (representativeIndex < 0 || targetAttemptGeneration === undefined)
      )
        return { kind: 'stale' };
      const replyBatch = RelocationReplyStore.acceptedBatch(
        fence.capturedRequests ?? [],
        aggregate.targetOwner
      );
      const isolation = await this.isolation.groupCondition(entries, signal, membershipConditions);
      if (isolation === undefined) return { kind: 'stale' };
      const publication: ZLinkStoreWriteRequest = {
        conditions: [
          { kind: 'version', key: rowKey, expected: aggregateRead.value.version },
          isolation,
          leaseValueCondition(targetLeaseKey, aggregate.targetOwner),
          ...membershipConditions,
          ...replyBatch.conditions,
          ...authorityRows.map((row) => ({
            kind: 'version' as const,
            key: row.key,
            expected: row.current.value.version
          }))
        ],
        mutations: [
          {
            kind: 'put',
            key: rowKey,
            bytes: encodeAggregateRecord({ ...aggregate, state: 'committed' })
          },
          ...relocationMutations,
          ...capacityChanges,
          ...replyBatch.mutations
        ]
      };
      try {
        validateStoreWriteRequest(publication);
      } catch (error) {
        if (!(error instanceof StoreBatchBoundError)) throw error;
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.InternalFailure,
          'Relocation target commit exceeds Location Store batch limits.',
          error
        );
      }
      const published = await this.provider.write(publication, signal);
      if (published.kind === 'conflict') {
        aggregateRead = await this.provider.read(rowKey, signal);
        if (aggregateRead.kind === 'missing') return { kind: 'stale' };
        aggregate = decodeAggregateRecord(aggregateRead.value.bytes, fence);
        if (aggregate.state === 'prepared') {
          // Re-read the prepared fence after a conflict with the target lease. A changed
          // aggregate or participant fence returns stale.
          continue;
        }
        if (aggregate.state !== 'committed') return { kind: 'stale' };
      } else {
        aggregate = { ...aggregate, state: 'committed' };
      }
      if (deferMarkerNormalization !== true) {
        await this.normalizeCommittedAggregate(fence, aggregate, signal);
      }
      return { kind: 'committed' };
    }
  }

  override async abortAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<ZLinkAggregateAbortResult> {
    return this.observeStore('compare_exchange', () => this.abortAggregateRequest(fence, signal));
  }

  private async abortAggregateRequest(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<ZLinkAggregateAbortResult> {
    validateAggregateFence(fence);
    const rowKey = aggregateKey(fence);
    for (;;) {
      const current = await this.provider.read(rowKey, signal);
      if (current.kind === 'missing') return { kind: 'stale' };
      const aggregate = decodeAggregateRecord(current.value.bytes, fence);
      if (aggregate.state === 'aborted') {
        await this.clearAggregateMarkersByScan(fence, signal);
        return { kind: 'alreadyAborted' };
      }
      if (aggregate.state === 'committed') return { kind: 'stale' };
      const request = await this.aggregateAbortWrite(
        fence,
        rowKey,
        current.value.version,
        aggregate,
        signal
      );
      if (request === undefined) return { kind: 'stale' };
      const result = await this.provider.write(request, signal);
      if (result.kind === 'conflict') continue;
      await this.clearAggregateMarkersByScan(fence, signal);
      return { kind: 'aborted' };
    }
  }

  private async preparedSourceAbortWrite(
    record: AuthorityRecord,
    marker: AggregateParticipantFenceRecord,
    mutation: ZLinkAuthorityMutation,
    signal?: AbortSignal
  ): Promise<ZLinkStoreWriteRequest | 'changed' | undefined> {
    // Only a source Preserve that keeps the payload and leaves the relocation record to this
    // repository competes with the target NewOwner; every other write to a held row conflicts.
    if (
      mutation.kind !== 'put' ||
      mutation.generationTransition !== 'preserve' ||
      mutation.relocation !== undefined ||
      Buffer.compare(record.snapshot.payload, mutation.payload) !== 0 ||
      !isPreparedAuthorityRelocation(record.snapshot.relocation, marker.aggregateId)
    ) {
      return undefined;
    }
    const fence = aggregateFence(aggregateId(marker.aggregateId), marker.aggregateGeneration);
    const key = aggregateKey(fence);
    const current = await this.provider.read(key, signal);
    if (current.kind === 'missing') return undefined;
    const aggregate = decodeAggregateRecord(current.value.bytes, fence);
    if (aggregate.state === 'committed') return 'changed';
    if (aggregate.state !== 'prepared') return undefined;
    // Preserve and NewOwner compete on the participant and aggregate versions.
    return this.aggregateAbortWrite(fence, key, current.value.version, aggregate, signal);
  }

  private async aggregateAbortWrite(
    fence: ZLinkAggregateFence,
    key: ZLinkStoreKey,
    version: ZLinkStoreVersion,
    aggregate: AggregateRecord,
    signal?: AbortSignal
  ): Promise<ZLinkStoreWriteRequest | undefined> {
    const inventory = await this.readAggregateInventoryOrConcurrentChange(
      fence,
      key,
      version,
      aggregate,
      signal
    );
    if (inventory.kind === 'changed') return undefined;
    const entries = inventory.entries;
    if (entries.length !== aggregate.participantCount) return undefined;
    const isolation = await this.isolation.groupCondition(entries, signal);
    if (isolation === undefined) return undefined;
    return {
      conditions: [{ kind: 'version', key, expected: version }, isolation],
      mutations: [
        {
          kind: 'put',
          key,
          bytes: encodeAggregateRecord({ ...aggregate, state: 'aborted' })
        },
        ...(aggregate.state === 'prepared'
          ? capacityMutations({
              descriptor: aggregate.targetDescriptor,
              capacity: aggregate.capacity,
              pending: -1
            })
          : [])
      ]
    };
  }

  override async cleanupDiscardedAuthority(
    key: ZLinkAuthorityKey,
    fence: ZLinkDiscardedAuthorityFence,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<boolean> {
    return cleanupDiscardedAuthority(
      this,
      async (current) =>
        (await this.tryReleaseEndedReservation(key, current.storeVersion.value, signal, {
          discarded: fence
        })) === 'reclaimed',
      key,
      fence,
      owner,
      signal
    );
  }

  override async releaseEndedReservation(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    signal?: AbortSignal,
    request?: ZLinkEndedOwnerReleaseIntent
  ): Promise<boolean> {
    return this.observeStore('release', () =>
      this.releaseEndedReservationRequest(key, expectedStoreVersion, signal, request)
    );
  }

  private async releaseEndedReservationRequest(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    signal?: AbortSignal,
    request?: ZLinkEndedOwnerReleaseIntent,
    requiredOwner?: ZLinkLocationOwnerToken
  ): Promise<boolean> {
    return (
      (await this.tryReleaseEndedReservation(
        key,
        expectedStoreVersion,
        signal,
        request,
        undefined,
        requiredOwner
      )) === 'reclaimed'
    );
  }

  private async tryReleaseEndedReservation(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    signal?: AbortSignal,
    request?: ZLinkEndedOwnerReleaseIntent | { readonly discarded: ZLinkDiscardedAuthorityFence },
    deadlineUnixMs?: bigint,
    requiredOwner?: ZLinkLocationOwnerToken
  ): Promise<'notReclaimable' | 'conflict' | 'reclaimed'> {
    const discarded =
      request !== undefined && 'discarded' in request ? request.discarded : undefined;
    const creation = request !== undefined && 'key' in request ? request : undefined;
    for (;;) {
      throwIfOperationExpired(signal, deadlineUnixMs);
      const rowKey = authorityKey(key.value);
      const current = await this.resolveAuthority(
        rowKey,
        await this.provider.read(rowKey, signal),
        async (value) => ({
          kind: 'found' as const,
          value,
          ...(await this.readAuthorityAggregate(rowKey, value, signal))
        }),
        signal
      );
      if (current.kind === 'missing') {
        return 'conflict';
      }
      const { record, aggregate } = current;
      if (
        publicAuthorityVersion(rowKey, record, aggregate?.state, current.value.version).value !==
        expectedStoreVersion
      )
        return 'conflict';
      const snapshot = record.snapshot;
      if (
        discarded !== undefined &&
        !sameAuthorityIncarnation(
          authoritySnapshot(snapshot, current.value.version, current.value.storeNow),
          discarded
        )
      )
        return 'reclaimed';
      const actor =
        snapshot.allocation.objectKind === 'actor'
          ? decodeActorAuthorityPayload(
              serviceRelocationAuthorityApplicationPayload(snapshot.payload)
            )
          : undefined;
      const actorClosing = actor?.state === 'closing';
      if (
        snapshot.allocation.state === 'active'
          ? request === undefined && !actorClosing
          : snapshot.pendingCreation === undefined
      )
        return 'notReclaimable';
      const leaseKey = ownerKey(snapshot.ownerId);
      const owner = {
        ownerId: snapshot.ownerId,
        leaseGeneration: snapshot.ownerLeaseGeneration
      };
      const readySpot =
        snapshot.allocation.objectKind === 'actor'
          ? undefined
          : decodeServiceReadySpotAuthority(snapshot.payload);
      const releaseCandidate =
        snapshot.allocation.state === 'active' &&
        requiredOwner === undefined &&
        record.aggregate === undefined &&
        snapshot.relocation === undefined &&
        !hasRelocationAuthority(snapshot.payload) &&
        (discarded !== undefined ||
          (request === undefined && actorClosing) ||
          (creation !== undefined &&
            creation.key.kind === snapshot.allocation.objectKind &&
            creation.intent.stableType === snapshot.allocation.stableType &&
            (readySpot !== undefined || actor?.state === 'ready' || actorClosing) &&
            (readySpot === undefined ||
              (readySpot.kind === creation.key.kind &&
                readySpot.stableType === creation.intent.stableType &&
                readySpot.spotId === creation.key.globalId))));
      const descriptorKey = meshKey(
        snapshot.allocation.descriptor.meshName,
        snapshot.allocation.descriptor.rid
      );
      const descriptorRead = this.provider.read(descriptorKey, signal);
      const leaseRead = this.provider.read(leaseKey, signal).then((read) => {
        const ownerLive = sameLiveOwner(read, snapshot);
        const ownerReleaseAllowed =
          releaseCandidate &&
          !ownerLive &&
          // This process recorded the discard itself, so no other owner can still run the object.
          (discarded !== undefined ||
            actorClosing ||
            this.ownerLeaseReleaseDelay.allows(owner, readStoreNow(read)));
        return { read, ownerLive, ownerReleaseAllowed };
      });
      const memberObservations = leaseRead.then(async (leaseObservation) => {
        if (
          snapshot.allocation.state !== 'active' ||
          leaseObservation.ownerLive ||
          !releaseCandidate ||
          readySpot?.kind !== 'user_spot'
        )
          return {
            members: [] as EndedSpotMember[],
            owners: new Map<string, ZLinkStoreReadResult>(),
            allOwnersReleased: true
          };

        const members = await this.readEndedSpotMembers(
          readySpot.spotId,
          snapshot.objectGeneration,
          signal
        );
        if (discarded !== undefined) {
          return {
            members,
            owners: new Map<string, ZLinkStoreReadResult>(),
            allOwnersReleased: true
          };
        }
        const targetsByOwner = new Map<string, EndedSpotMember[]>();
        for (const member of members) {
          const targets = targetsByOwner.get(member.ownerId) ?? [];
          targets.push(member);
          targetsByOwner.set(member.ownerId, targets);
        }
        const owners = new Map<string, ZLinkStoreReadResult>();
        let allOwnersReleased = true;
        await Promise.all(
          [...targetsByOwner].map(async ([ownerId, targets]) => {
            const observation = await this.provider.read(ownerKey(ownerId), signal).then((read) => {
              for (const member of targets) {
                const owner = { ownerId: member.ownerId, leaseGeneration: member.leaseGeneration };
                const allowed =
                  !sameLiveLease(read, owner) &&
                  this.ownerLeaseReleaseDelay.allows(owner, readStoreNow(read));
                allOwnersReleased &&= allowed;
              }
              return read;
            });
            owners.set(ownerId, observation);
          })
        );
        return { members, owners, allOwnersReleased };
      });
      const [leaseObservation, descriptor, memberObservation] = await Promise.all([
        leaseRead,
        descriptorRead,
        memberObservations
      ]);
      const lease = leaseObservation.read;
      const ownerLive = leaseObservation.ownerLive;
      const ownerReleaseAllowed = leaseObservation.ownerReleaseAllowed;
      if (
        requiredOwner !== undefined &&
        (!ownerLive ||
          requiredOwner.ownerId !== snapshot.ownerId ||
          requiredOwner.leaseGeneration !== snapshot.ownerLeaseGeneration)
      )
        return 'notReclaimable';
      const members = memberObservation.members;
      if (discarded !== undefined && members.length > 0) return 'notReclaimable';
      if (snapshot.allocation.state === 'active') {
        if (ownerLive) return 'notReclaimable';
        if (!releaseCandidate && creation === undefined) return 'notReclaimable';
        if (!releaseCandidate)
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            'Object owner lease is unavailable.'
          );
        if (!ownerReleaseAllowed)
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            'Object owner lease release is waiting for the invalid lease delay.'
          );
      } else {
        if (
          ownerLive &&
          descriptor.kind === 'found' &&
          reviveMeshDescriptor(
            decodeCanonicalDescriptorRecord<ZLinkMeshNodeDescriptor>(descriptor.value.bytes)
              .descriptor
          ).lifecycleGeneration === snapshot.allocation.descriptorLifecycleGeneration
        )
          return 'notReclaimable';
      }
      if (
        snapshot.allocation.state !== 'active' &&
        (record.aggregate !== undefined ||
          snapshot.relocation !== undefined ||
          hasRelocationAuthority(snapshot.payload))
      )
        return 'notReclaimable';
      // Location runtime §6.1: the authority and every ended-owner member are released in
      // one conditional batch. Each member is fenced by its row version and the observed
      // (invalid) state of its own owner lease; member capacity is returned like the Spot's.
      const conditions: ZLinkStoreCondition[] = [
        { kind: 'version', key: rowKey, expected: current.value.version },
        conditionFor(descriptorKey, descriptor)
      ];
      const mutations: ZLinkStoreWriteRequest['mutations'][number][] = [
        { kind: 'delete', key: rowKey }
      ];
      const owners = new Map<string, ZLinkStoreReadResult>([[snapshot.ownerId, lease]]);
      for (const [ownerId, observation] of memberObservation.owners)
        owners.set(ownerId, observation);
      if (!memberObservation.allOwnersReleased)
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'User Spot member owner lease release is waiting for the invalid lease delay.'
        );
      for (const member of members) {
        conditions.push({ kind: 'version', key: member.key, expected: member.version });
        mutations.push({ kind: 'delete', key: member.key });
      }
      for (const [ownerId, observation] of owners)
        conditions.push(conditionFor(ownerKey(ownerId), observation));
      mutations.push(
        ...capacityMutations(
          ...[snapshot.allocation, ...members.map((member) => member.allocation)].map(
            (allocation) => ({
              ...allocation,
              [allocation.state === 'active' ? 'active' : 'pending']: -1
            })
          )
        )
      );
      if (members.length !== 0) {
        const isolation = await this.isolation.groupCondition([], signal, [
          { key: rowKey },
          ...members
        ]);
        if (isolation === undefined) return 'notReclaimable';
        conditions.push(isolation);
      }
      const result = await this.writeBounded(
        { conditions, mutations },
        'User Spot member release exceeds one Location Store batch.',
        signal
      );
      if (result.kind === 'applied') return 'reclaimed';
      await macrotaskBoundary();
    }
  }

  /**
   * Reads every Actor membership of one User Spot incarnation from complete snapshot scans
   * (location runtime §6.1), from Actor authorities alone. An expired snapshot
   * discards the earlier pages and restarts; a Store failure propagates. A member authority
   * that is relocating, part of an aggregate or not yet activated keeps the Spot.
   */
  private async readEndedSpotMembers(
    spotId: string,
    spotGeneration: bigint,
    signal?: AbortSignal,
    requireReadable = false
  ): Promise<EndedSpotMember[]> {
    membershipSnapshot: for (;;) {
      const members: EndedSpotMember[] = [];
      let unavailableMember = false;
      let cursor: ZLinkStoreScanCursor | undefined;
      do {
        const page = await this.provider.scan(
          {
            prefix: `${AUTHORITY_PREIMAGE_PREFIX}actor\0`,
            cursor,
            limit: ZLINK_PROVIDER_MAX_PAGE_SIZE
          },
          signal
        );
        if (page.kind === 'expired') continue membershipSnapshot;
        for (const item of page.value.items) {
          if (tryDecodeScannedAuthorityKey(item.key) === undefined) continue;
          const record = await this.decodeScannedAuthorityRecord(item.key, item.value, signal);
          if (record === undefined) {
            if (requireReadable) unavailableMember = true;
            continue;
          }
          const authority = record.snapshot;
          if (authority.allocation.objectKind !== 'actor') continue;
          const actor = decodeActorAuthorityPayload(
            serviceRelocationAuthorityApplicationPayload(authority.payload)
          );
          if (
            actor?.currentSpotKind !== ZLinkSpotKind.User ||
            actor.currentSpotId !== spotId ||
            actor.currentSpotGeneration !== spotGeneration
          )
            continue;
          if (
            authority.allocation.state !== 'active' ||
            record.aggregate !== undefined ||
            authority.relocation !== undefined ||
            hasRelocationAuthority(authority.payload) ||
            decodeActorAuthorityPayload(authority.payload)?.state !== 'ready'
          ) {
            unavailableMember = true;
            continue;
          }
          members.push({
            key: item.key,
            version: item.value.version,
            ownerId: authority.ownerId,
            leaseGeneration: authority.ownerLeaseGeneration,
            allocation: authority.allocation
          });
        }
        cursor = page.value.nextCursor;
      } while (cursor !== undefined);
      if (unavailableMember)
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'User Spot still has a relocating or unactivated member.'
        );
      return members;
    }
  }

  override async reserve(
    request: ZLinkObjectReserveRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectReserveResult> {
    return this.observeStore('compare_exchange', () =>
      this.reserveRequest(request, signal, deadlineUnixMs)
    );
  }

  /** Empty when the batch already holds the lease of this host as its target (§6.1). */
  private requesterConditions(target: ZLinkLocationOwnerToken): ZLinkStoreCondition[] | undefined {
    const writer = this.writerLease.owner;
    if (writer === undefined) return undefined;
    if (writer.ownerId !== target.ownerId)
      return [leaseValueCondition(ownerKey(writer.ownerId), writer)];
    return writer.leaseGeneration === target.leaseGeneration ? [] : undefined;
  }

  private async reserveRequest(
    request: ZLinkObjectReserveRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectReserveResult> {
    const encodedAuthorityKey = encodeAuthorityKey(request.key.kind, request.key.globalId);
    const reservationId = request.reservationId ?? randomUUID();
    const terminalRowKey =
      request.operation === undefined ? undefined : creationTerminalKey(request.operation);
    let reclaimVersion: string | undefined;
    let capacityConflict = false;
    for (;;) {
      throwIfOperationExpired(signal, deadlineUnixMs);
      const rowKey = authorityKey(encodedAuthorityKey.value);
      const descriptorKey = meshKey(request.target.meshName, request.target.nodeRid);
      const leaseKey = ownerKey(request.target.owner.ownerId);
      const current = await this.provider.read(rowKey, signal);
      if (current.kind === 'found') {
        const record = await this.decodeAuthorityRecord(rowKey, current.value, signal);
        const snapshot = authoritySnapshot(
          record.snapshot,
          current.value.version,
          current.value.storeNow
        );
        if (
          snapshot.allocation.objectKind !== request.key.kind ||
          snapshot.allocation.stableType !== request.intent.stableType
        ) {
          return { kind: 'typeMismatch', current: snapshot };
        }
        if (reclaimVersion !== undefined && snapshot.storeVersion.value !== reclaimVersion)
          return { kind: 'conflict', current: snapshot };
        const reclaim = await this.tryReleaseEndedReservation(
          encodedAuthorityKey,
          current.value.version.value,
          signal,
          request,
          deadlineUnixMs
        );
        if (reclaim === 'notReclaimable')
          return snapshot.allocation.state === 'active'
            ? { kind: 'alreadyExists', current: snapshot }
            : { kind: 'conflict', current: snapshot };
        reclaimVersion = reclaim === 'conflict' ? snapshot.storeVersion.value : undefined;
        continue;
      }
      if (reclaimVersion !== undefined)
        return { kind: 'conflict', current: { kind: 'missing', storeNow: current.storeNow } };
      if (terminalRowKey !== undefined) {
        const existingTerminal = await this.provider.read(terminalRowKey, signal);
        if (existingTerminal.kind === 'found') {
          return {
            kind: 'alreadyCompleted',
            terminalEnvelope: Buffer.from(existingTerminal.value.bytes)
          };
        }
      }
      const [descriptorRead, leaseRead] = await Promise.all([
        this.provider.read(descriptorKey, signal),
        this.provider.read(leaseKey, signal)
      ]);
      const descriptor = liveTargetDescriptor(descriptorRead, leaseRead, request.target);
      const requester = this.requesterConditions(request.target.owner);
      if (
        descriptor === undefined ||
        descriptor.state !== ZLinkFrameworkRuntimeState.Serving ||
        requester === undefined
      ) {
        return { kind: 'conflict', current: { kind: 'missing', storeNow: current.storeNow } };
      }
      const limits = capacityReservationConditions(descriptor, request.capacity);
      if (
        limits === undefined ||
        (capacityConflict && !(await this.capacityStillAvailable(limits, signal)))
      ) {
        return { kind: 'placementCapacityExhausted' };
      }
      const generations = await this.issueAuthorityGenerations(
        encodedAuthorityKey,
        [OBJECT_COUNTER, AUTHORITY_OWNER_COUNTER],
        signal
      );
      if (generations === undefined) return { kind: 'generationExhausted' };
      const [generation, authorityOwnerGeneration] = generations.values;
      const allocation: ZLinkPlacementAllocation = {
        state: 'reserved',
        objectKind: request.key.kind,
        stableType: request.intent.stableType,
        descriptor: {
          meshName: request.target.meshName,
          rid: request.target.nodeRid
        },
        descriptorLifecycleGeneration: request.target.nodeLifecycleGeneration,
        capacity: cloneCapacity(request.capacity)
      };
      const record: AuthorityRecord = {
        snapshot: {
          payload: Buffer.from(request.creatingPayload),
          objectGeneration: generation!,
          authorityOwnerGeneration: authorityOwnerGeneration!,
          ownerId: request.target.owner.ownerId,
          ownerLeaseGeneration: request.target.owner.leaseGeneration,
          allocation,
          pendingCreation: { reservationId }
        }
      };
      const conditions: ZLinkStoreCondition[] = [
        { kind: 'missing', key: rowKey },
        ...(terminalRowKey === undefined
          ? []
          : [{ kind: 'missing' as const, key: terminalRowKey }]),
        versionCondition(descriptorKey, descriptorRead),
        leaseValueCondition(leaseKey, request.target.owner),
        ...requester,
        ...limits,
        ...generations.conditions
      ];
      const mutations: ZLinkStoreWriteRequest['mutations'][number][] = [
        { kind: 'put', key: rowKey, bytes: encodeAuthorityRecord(record) },
        ...generations.mutations,
        ...capacityMutations({ ...allocation, pending: 1 })
      ];
      // §7.1: the reads above can outlast the deadline, and nothing is submitted after it.
      throwIfOperationExpired(signal, deadlineUnixMs);
      request.onReserving?.();
      const result = await this.provider.write({ conditions, mutations }, signal);
      if (result.kind === 'conflict') {
        // The normal write checks marker absence in its own batch.
        await this.requireVisibleAuthority(rowKey, signal);
        if (!(await this.writerLease.isHeld(signal)))
          return { kind: 'conflict', current: { kind: 'missing', storeNow: result.storeNow } };
        capacityConflict = true;
        continue;
      }
      const version = result.putVersions.find((entry) => entry.key.value === rowKey.value)?.version;
      if (version === undefined) throw new Error('Authority reserve did not return a row version.');
      return {
        kind: 'reserved',
        reservationId,
        creating: authoritySnapshot(record.snapshot, version, result.storeNow)
      };
    }
  }

  override async commit(
    request: ZLinkObjectCommitRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectCommitResult> {
    return this.observeStore('compare_exchange', () =>
      this.commitRequest(request, signal, deadlineUnixMs)
    );
  }

  private async commitRequest(
    request: ZLinkObjectCommitRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectCommitResult> {
    const key = encodeAuthorityKey(request.key.kind, request.key.globalId);
    const rowKey = authorityKey(key.value);
    for (;;) {
      throwIfOperationExpired(signal, deadlineUnixMs);
      const current = await this.provider.read(rowKey, signal);
      if (current.kind === 'missing') return { kind: 'stale' };
      const record = await this.decodeAuthorityRecord(rowKey, current.value, signal);
      if (
        record.terminal === 'committed' &&
        record.snapshot.pendingCreation === undefined &&
        record.snapshot.allocation.state === 'active'
      ) {
        return {
          kind: 'alreadyCommitted',
          ready: authoritySnapshot(record.snapshot, current.value.version, current.value.storeNow)
        };
      }
      if (
        record.snapshot.pendingCreation?.reservationId !== request.reservationId ||
        current.value.version.value !== request.expectedStoreVersion ||
        record.snapshot.allocation.state !== 'reserved' ||
        !sameCreationTarget(record.snapshot, request.target)
      ) {
        return { kind: 'stale' };
      }
      const descriptorKey = meshKey(request.target.meshName, request.target.nodeRid);
      const leaseKey = ownerKey(request.target.owner.ownerId);
      const [descriptorRead, leaseRead] = await Promise.all([
        this.provider.read(descriptorKey, signal),
        this.provider.read(leaseKey, signal)
      ]);
      if (liveTargetDescriptor(descriptorRead, leaseRead, request.target) === undefined) {
        return { kind: 'stale' };
      }
      const ready: AuthorityRecord = {
        terminal: 'committed',
        snapshot: {
          ...record.snapshot,
          payload: Buffer.from(request.readyPayload),
          allocation: { ...record.snapshot.allocation, state: 'active' },
          pendingCreation: undefined
        }
      };
      const mutations: ZLinkStoreWriteRequest['mutations'][number][] = [
        { kind: 'put', key: rowKey, bytes: encodeAuthorityRecord(ready) },
        ...capacityMutations({ ...record.snapshot.allocation, pending: -1, active: 1 })
      ];
      const result = await this.provider.write(
        {
          conditions: [
            { kind: 'version', key: rowKey, expected: current.value.version },
            versionCondition(descriptorKey, descriptorRead),
            leaseValueCondition(leaseKey, request.target.owner)
          ],
          mutations
        },
        signal
      );
      if (result.kind === 'conflict') continue;
      const version = result.putVersions.find((entry) => entry.key.value === rowKey.value)?.version;
      if (version === undefined) throw new Error('Authority commit did not return a row version.');
      return {
        kind: 'committed',
        ready: authoritySnapshot(ready.snapshot, version, result.storeNow)
      };
    }
  }

  override async abort(
    request: ZLinkObjectAbortRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectAbortResult> {
    return this.observeStore('compare_exchange', () =>
      this.abortRequest(request, signal, deadlineUnixMs)
    );
  }

  private async abortRequest(
    request: ZLinkObjectAbortRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectAbortResult> {
    const key = encodeAuthorityKey(request.key.kind, request.key.globalId);
    const rowKey = authorityKey(key.value);
    for (;;) {
      throwIfOperationExpired(signal, deadlineUnixMs);
      const current = await this.provider.read(rowKey, signal);
      if (current.kind === 'missing') return { kind: 'stale' };
      const record = await this.decodeAuthorityRecord(rowKey, current.value, signal);
      if (
        record.snapshot.pendingCreation?.reservationId !== request.reservationId ||
        current.value.version.value !== request.expectedStoreVersion ||
        record.snapshot.allocation.state !== 'reserved' ||
        !sameCreationTarget(record.snapshot, request.target)
      ) {
        return { kind: 'stale' };
      }
      const descriptorKey = meshKey(request.target.meshName, request.target.nodeRid);
      const leaseKey = ownerKey(request.target.owner.ownerId);
      const [descriptorRead, leaseRead] = await Promise.all([
        this.provider.read(descriptorKey, signal),
        this.provider.read(leaseKey, signal)
      ]);
      if (liveTargetDescriptor(descriptorRead, leaseRead, request.target) === undefined)
        return { kind: 'stale' };
      const mutations: ZLinkStoreWriteRequest['mutations'][number][] = [
        { kind: 'delete', key: rowKey },
        ...capacityMutations({ ...record.snapshot.allocation, pending: -1 })
      ];
      const result = await this.provider.write(
        {
          conditions: [
            { kind: 'version', key: rowKey, expected: current.value.version },
            versionCondition(descriptorKey, descriptorRead),
            leaseValueCondition(leaseKey, {
              ownerId: record.snapshot.ownerId,
              leaseGeneration: record.snapshot.ownerLeaseGeneration
            })
          ],
          mutations
        },
        signal
      );
      if (result.kind === 'conflict') continue;
      return { kind: 'aborted' };
    }
  }

  override async completeCreation(
    request: ZLinkObjectCreationCompleteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCreationCompleteResult> {
    return this.observeStore('compare_exchange', () =>
      this.completeCreationRequest(request, signal)
    );
  }

  private async completeCreationRequest(
    request: ZLinkObjectCreationCompleteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCreationCompleteResult> {
    if (request.key.kind !== 'actor' && request.key.kind !== 'user_spot') {
      throw new TypeError('Creation terminal requires an Actor or User Spot creation.');
    }
    const terminal = createTerminalRecord(request, this.nowProvider());
    const rowKey = authorityKey(encodeAuthorityKey(request.key.kind, request.key.globalId).value);
    const terminalRowKey = creationTerminalKey(terminal.operation);
    for (;;) {
      signal?.throwIfAborted();
      // §7: Read authority FIRST, THEN creation-terminal.
      const current = await this.provider.read(rowKey, signal);
      const existingTerminal = await this.provider.read(terminalRowKey, signal);
      if (existingTerminal.kind === 'found') {
        if (current.kind === 'found') await this.requireVisibleAuthority(rowKey, signal);
        return {
          kind: 'alreadyCompleted',
          terminal: retainedCreationTerminal(
            terminal.operation,
            existingTerminal.value.bytes,
            existingTerminal.value.expiresAt,
            existingTerminal.value.storeNow
          )
        };
      }
      if (current.kind === 'missing') return { kind: 'stale' };
      const record = await this.decodeAuthorityRecord(
        rowKey,
        current.value,
        signal,
        'conditionalWrite'
      );
      if (
        record.snapshot.allocation.objectKind !== request.key.kind ||
        record.snapshot.pendingCreation?.reservationId !== request.reservationId ||
        current.value.version.value !== request.expectedStoreVersion ||
        record.snapshot.allocation.state !== 'reserved' ||
        !sameCreationTarget(record.snapshot, request.target)
      ) {
        return { kind: 'stale' };
      }
      const descriptorKey = meshKey(request.target.meshName, request.target.nodeRid);
      const leaseKey = ownerKey(request.target.owner.ownerId);
      const [descriptorRead, leaseRead] = await Promise.all([
        this.provider.read(descriptorKey, signal),
        this.provider.read(leaseKey, signal)
      ]);
      if (liveTargetDescriptor(descriptorRead, leaseRead, request.target) === undefined) {
        return { kind: 'stale' };
      }
      const terminalAtStore = {
        ...terminal,
        storeNow: current.value.storeNow
      };
      // §7: Omit the terminal record if its retention (deadline + 5 min) has already passed.
      const retentionMs = terminalAtStore.expiresAt.getTime() - current.value.storeNow.getTime();
      const writeTerminal = retentionMs > 0;
      const actor =
        request.key.kind === 'actor' && request.completion.kind === 'created'
          ? decodeActorAuthorityPayload(
              serviceRelocationAuthorityApplicationPayload(request.completion.readyPayload)
            )
          : undefined;
      const membershipConditions =
        actor?.currentSpotKind === ZLinkSpotKind.User
          ? await this.userSpotMembershipConditions(
              actor.currentSpotId,
              actor.currentSpotGeneration,
              signal,
              request.target.owner
            )
          : [];
      if (!Array.isArray(membershipConditions)) return { kind: 'stale' };
      const ready: AuthorityRecord | undefined =
        request.completion.kind === 'created'
          ? {
              terminal: 'committed',
              snapshot: {
                ...record.snapshot,
                payload: Buffer.from(request.completion.readyPayload),
                allocation: { ...record.snapshot.allocation, state: 'active' },
                pendingCreation: undefined
              }
            }
          : undefined;
      const mutations: ZLinkStoreWriteRequest['mutations'][number][] =
        ready === undefined
          ? [{ kind: 'delete', key: rowKey }]
          : [{ kind: 'put', key: rowKey, bytes: encodeAuthorityRecord(ready) }];
      const conditions: ZLinkStoreCondition[] = [
        { kind: 'version', key: rowKey, expected: current.value.version },
        ...(writeTerminal ? [{ kind: 'missing' as const, key: terminalRowKey }] : []),
        ...membershipConditions,
        versionCondition(descriptorKey, descriptorRead),
        leaseValueCondition(leaseKey, request.target.owner)
      ];
      const allMutations: ZLinkStoreWriteRequest['mutations'][number][] = [
        ...mutations,
        ...capacityMutations({
          ...record.snapshot.allocation,
          pending: -1,
          active: request.completion.kind === 'created' ? 1 : undefined
        }),
        ...(writeTerminal
          ? [
              {
                kind: 'put' as const,
                key: terminalRowKey,
                bytes: terminalAtStore.terminalEnvelope,
                retentionMs
              }
            ]
          : [])
      ];
      const result = await this.provider.write({ conditions, mutations: allMutations }, signal);
      if (result.kind === 'conflict') {
        await this.requireVisibleAuthority(rowKey, signal);
        continue;
      }
      const publishedTerminal = {
        ...terminalAtStore,
        storeNow: result.storeNow
      };
      if (request.completion.kind !== 'created') {
        return { kind: request.completion.kind, terminal: publishedTerminal };
      }
      const version = result.putVersions.find((entry) => entry.key.value === rowKey.value)?.version;
      if (version === undefined || ready === undefined) {
        throw new Error('Creation completion did not return an authority row version.');
      }
      return {
        kind: 'created',
        ready: authoritySnapshot(ready.snapshot, version, result.storeNow),
        terminal: publishedTerminal
      };
    }
  }

  override async readCreationRequest(
    reservationId: string,
    signal?: AbortSignal
  ): Promise<Uint8Array | undefined> {
    return this.observeStore('read', async () => {
      const result = await this.provider.read(creationRequestKey(reservationId), signal);
      return result.kind === 'found' ? result.value.bytes : undefined;
    });
  }

  override async readCreationTerminal(
    operation: ZLinkCreationOperationIdentity,
    signal?: AbortSignal
  ): Promise<ZLinkCreationTerminalReadResult> {
    return this.observeStore('read', () => this.readCreationTerminalRequest(operation, signal));
  }

  private async readCreationTerminalRequest(
    operation: ZLinkCreationOperationIdentity,
    signal?: AbortSignal
  ): Promise<ZLinkCreationTerminalReadResult> {
    validateCreationOperation(operation);
    const result = await this.provider.read(creationTerminalKey(operation), signal);
    return result.kind === 'missing'
      ? { kind: 'missing', storeNow: result.storeNow }
      : {
          kind: 'found',
          terminalEnvelope: Buffer.from(result.value.bytes)
        };
  }

  async confirmIsolation(
    token: ZLinkLocationOwnerToken,
    host: IsolationHost,
    signal?: AbortSignal
  ): Promise<void> {
    const capturedStoreId = this.storeId;
    await this.isolation.confirm(token, host, signal);
    if (
      !this.replacedOwnerIds.has(token.ownerId) &&
      (capturedStoreId === undefined || this.storeId === capturedStoreId)
    ) {
      this.writerLease.hold(token);
    }
  }

  override async claimOwnerLease(
    ownerId: string,
    leaseTtlMs: number,
    signal?: AbortSignal,
    host?: IsolationHost,
    attempt?: number,
    deadlineMs?: number
  ): Promise<ZLinkOwnerLeaseClaimResult> {
    return this.observeStore('compare_exchange', () =>
      this.claimOwnerLeaseRequest(ownerId, leaseTtlMs, signal, host, attempt, deadlineMs)
    );
  }

  private async claimOwnerLeaseRequest(
    ownerId: string,
    leaseTtlMs: number,
    signal?: AbortSignal,
    host?: IsolationHost,
    attempt?: number,
    deadlineMs?: number
  ): Promise<ZLinkOwnerLeaseClaimResult> {
    requireOwnerInput(ownerId, leaseTtlMs);
    if (host !== undefined) this.ownerLeaseReleaseDelay.configure(host.releaseWaitMs);
    const storeId = await this.identifyStore(signal);
    for (;;) {
      const baseline = this.confirmedOwnerCounter;
      const [owner, counter] = await Promise.all([
        this.provider.read(ownerKey(ownerId), signal),
        this.provider.read(OWNER_COUNTER_KEY, signal)
      ]);
      if (!this.checkOwnerCounter(storeId, baseline, counter)) {
        return { kind: 'storeChanged' };
      }
      if (owner.kind === 'found') return { kind: 'conflict' };
      const generation = counterNextValue(counter);
      // Counters retain the next value to issue. Issuing MAX_GENERATION would
      // require persisting MAX_GENERATION + 1, outside the stored range.
      if (generation >= MAX_GENERATION) return { kind: 'generationExhausted' };
      const token = { ownerId, leaseGeneration: generation };
      const conditions: ZLinkStoreCondition[] = [
        { kind: 'missing', key: ownerKey(ownerId) },
        counter.kind === 'missing'
          ? { kind: 'missing', key: OWNER_COUNTER_KEY }
          : { kind: 'version', key: OWNER_COUNTER_KEY, expected: counter.value.version },
        storeIdCondition(storeId)
      ];
      const { result, staleScan } = await this.isolation.writeLease(
        token,
        {
          conditions,
          mutations: [
            {
              kind: 'put',
              key: ownerKey(ownerId),
              bytes: encodeOwnerRecord(ownerId, generation),
              retentionMs: leaseTtlMs
            },
            {
              kind: 'put',
              key: OWNER_COUNTER_KEY,
              bytes: encodeText((generation + 1n).toString())
            }
          ]
        },
        host,
        signal,
        attempt,
        deadlineMs
      );
      if (staleScan) return { kind: 'conflict' };
      if (result.kind === 'conflict') {
        // The refused batch held the Store ID. An emptied Store must not be claimed again.
        if (!(await isCurrentStoreId(this.provider, storeId, signal)))
          return { kind: 'storeChanged' };
        continue;
      }
      this.writerLease.hold(token);
      return {
        kind: 'claimed',
        token,
        leaseExpiresAt: new Date(result.storeNow.getTime() + leaseTtlMs),
        storeNow: result.storeNow
      };
    }
  }

  override async readOwnerLease(
    ownerId: string,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReadResult> {
    const order = this.peerOwnerReadObserver?.beginRead();
    const result = await this.observeStore('read', () =>
      this.readOwnerLeaseRequest(ownerId, signal)
    );
    if (order !== undefined) {
      this.peerOwnerReadObserver?.onOwnerLeaseRead(ownerId, order, result);
    }
    return result;
  }

  private async readOwnerLeaseRequest(
    ownerId: string,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReadResult> {
    const result = await this.provider.read(ownerKey(ownerId), signal);
    if (result.kind === 'missing') return { kind: 'missing', storeNow: result.storeNow };
    const leaseExpiresAt = requireOwnerLeaseExpiry(result.value);
    const record = decodeOwnerRecord(result.value.bytes);
    if (record.ownerId !== ownerId) {
      throw new Error('Location Store owner lease record is invalid.');
    }
    return {
      kind: 'found',
      token: { ownerId, leaseGeneration: BigInt(record.leaseGeneration) },
      leaseExpiresAt,
      storeNow: result.value.storeNow
    };
  }

  override async renewOwnerLease(
    token: ZLinkLocationOwnerToken,
    leaseTtlMs: number,
    signal?: AbortSignal,
    host?: IsolationHost,
    attempt?: number,
    deadlineMs?: number
  ): Promise<ZLinkOwnerLeaseRenewResult> {
    return this.observeStore('lease_renew', () =>
      this.renewOwnerLeaseRequest(token, leaseTtlMs, signal, host, attempt, deadlineMs)
    );
  }

  private async renewOwnerLeaseRequest(
    token: ZLinkLocationOwnerToken,
    leaseTtlMs: number,
    signal?: AbortSignal,
    host?: IsolationHost,
    attempt?: number,
    deadlineMs?: number
  ): Promise<ZLinkOwnerLeaseRenewResult> {
    requireOwnerInput(token.ownerId, leaseTtlMs);
    const capturedStoreId = this.storeId;
    const key = ownerKey(token.ownerId);
    const current = await this.provider.read(key, signal);
    if (
      current.kind === 'missing' ||
      BigInt(decodeOwnerRecord(current.value.bytes).leaseGeneration) !== token.leaseGeneration
    ) {
      if (
        capturedStoreId !== undefined &&
        !(await isCurrentStoreId(this.provider, capturedStoreId, signal))
      ) {
        return { kind: 'storeChanged' };
      }
      return { kind: 'stale' };
    }
    const scan = await this.isolation.writeLease(
      token,
      {
        conditions: [{ kind: 'version', key, expected: current.value.version }],
        mutations: [
          {
            kind: 'put',
            key,
            bytes: current.value.bytes,
            retentionMs: leaseTtlMs
          }
        ]
      },
      host,
      signal,
      attempt,
      deadlineMs
    );
    if (scan.staleScan) return { kind: 'unresolved' };
    const { result } = scan;
    if (result.kind === 'conflict') {
      // Exact read distinguishes a real lease loss from a self-conflict of this same token (§5.1).
      const after = await this.provider.read(key, signal);
      if (
        after.kind === 'missing' ||
        BigInt(decodeOwnerRecord(after.value.bytes).leaseGeneration) !== token.leaseGeneration
      ) {
        if (
          capturedStoreId !== undefined &&
          !(await isCurrentStoreId(this.provider, capturedStoreId, signal))
        ) {
          return { kind: 'storeChanged' };
        }
        return { kind: 'stale' };
      }
      return { kind: 'unresolved' };
    }
    if (host !== undefined) this.scheduleIsolationRelease(scan);
    return {
      kind: 'renewed',
      leaseExpiresAt: new Date(result.storeNow.getTime() + leaseTtlMs),
      storeNow: result.storeNow
    };
  }

  override async releaseOwnerLease(
    token: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReleaseResult> {
    return this.observeStore('release', () => this.releaseOwnerLeaseRequest(token, signal));
  }

  private async releaseOwnerLeaseRequest(
    token: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReleaseResult> {
    const key = ownerKey(token.ownerId);
    // 'stale' means the token no longer holds the lease. A version conflict on the same
    // generation is a renewal of this token that landed first, so read again and retry.
    for (;;) {
      const current = await this.provider.read(key, signal);
      if (current.kind === 'missing') return 'stale';
      const record = decodeOwnerRecord(current.value.bytes);
      if (BigInt(record.leaseGeneration) !== token.leaseGeneration) return 'stale';
      const result = await this.provider.write(
        {
          conditions: [{ kind: 'version', key, expected: current.value.version }],
          mutations: [{ kind: 'delete', key }]
        },
        signal
      );
      if (result.kind === 'applied') return 'released';
      signal?.throwIfAborted();
    }
  }

  override async updateMeshNode(
    descriptor: ZLinkMeshNodeDescriptor,
    intent: ZLinkMeshNodeWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('compare_exchange', () =>
      this.updateMeshNodeRequest(descriptor, intent, signal)
    );
  }

  private async updateMeshNodeRequest(
    descriptor: ZLinkMeshNodeDescriptor,
    intent: ZLinkMeshNodeWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const scope = capacityScope(descriptor);
    if (!this.confirmedCapacities.has(scope)) this.confirmedCapacities.set(scope, undefined);
    return this.updateDescriptor(
      meshKey(descriptor.meshName, descriptor.rid),
      descriptor,
      intent,
      reviveMeshDescriptor,
      sameMeshDescriptor,
      canRenewMesh,
      signal
    );
  }

  override async removeMeshNode(
    key: ZLinkMeshNodeDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.observeStore('release', () => this.removeMeshNodeRequest(key, owner, signal));
  }

  private async removeMeshNodeRequest(
    key: ZLinkMeshNodeDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    const rowKey = meshKey(key.meshName, key.rid);
    const current = await this.provider.read(rowKey, signal);
    if (current.kind === 'missing') return WriteStatus.IgnoredStale;
    const descriptor = reviveMeshDescriptor(
      decodeCanonicalDescriptorRecord<ZLinkMeshNodeDescriptor>(current.value.bytes).descriptor
    );
    if (
      descriptor.ownerId !== owner.ownerId ||
      descriptor.leaseGeneration !== owner.leaseGeneration
    ) {
      return WriteStatus.IgnoredStale;
    }
    const result = await this.provider.write(
      {
        conditions: [{ kind: 'version', key: rowKey, expected: current.value.version }],
        mutations: [{ kind: 'delete', key: rowKey }]
      },
      signal
    );
    if (result.kind === 'applied') this.confirmedCapacities.delete(capacityScope(key));
    return result.kind === 'applied' ? WriteStatus.Stored : WriteStatus.IgnoredStale;
  }

  override async listMeshNodes(
    meshName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> {
    return this.observeStore('read', () => this.listMeshNodesRequest(meshName, page, signal));
  }

  async listAllMeshNodes(
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> {
    return this.observeStore('read', () =>
      this.scanMeshNodesByPrefix(opaqueRecordPreimage('mesh-node', ''), page, signal)
    );
  }

  private listMeshNodesRequest(
    meshName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> {
    return this.scanMeshNodesByPrefix(meshPrefix(meshName), page, signal);
  }

  private async scanMeshNodesByPrefix(
    prefix: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> {
    signal?.throwIfAborted();
    const result = await this.provider.scan(
      {
        prefix,
        cursor:
          page.continuationToken === undefined
            ? undefined
            : ({ value: page.continuationToken } as ZLinkStoreScanCursor),
        limit: page.pageSize ?? zlinkRuntimeDefaultLocationOptions.listPageSize
      },
      signal
    );
    signal?.throwIfAborted();
    if (result.kind === 'expired') {
      throw new Error('Location Store scan snapshot expired.');
    }
    const items = await Promise.all(
      result.value.items.map(async (item) => {
        const descriptor = reviveMeshDescriptor(
          decodeCanonicalDescriptorRecord<ZLinkMeshNodeDescriptor>(item.value.bytes).descriptor
        );
        const scope = capacityScope(descriptor);
        const capacity = await readCapacity(this.provider, scope, signal);
        if (this.confirmedCapacities.has(scope)) this.confirmedCapacities.set(scope, capacity);
        return {
          ...descriptor,
          populationCapacity: projectCapacityCounters(descriptor.populationCapacity, capacity)
        };
      })
    );
    return {
      items,
      continuationToken: result.value.nextCursor?.value
    };
  }

  override async updateClientServer(
    descriptor: ZLinkClientServerServerDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('compare_exchange', () =>
      this.updateClientServerRequest(descriptor, intent, signal)
    );
  }

  private async updateClientServerRequest(
    descriptor: ZLinkClientServerServerDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    validateClientServerDescriptor(descriptor);
    const normalized = reviveClientServerDescriptor(descriptor);
    return this.updateDescriptor(
      clientServerKey(normalized.channelName, normalized.serverRid),
      normalized,
      intent,
      reviveClientServerDescriptor,
      sameClientServerDescriptor,
      canRenewClientServer,
      signal
    );
  }

  override async removeClientServer(
    key: ZLinkClientServerServerDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.observeStore('release', () => this.removeClientServerRequest(key, owner, signal));
  }

  private async removeClientServerRequest(
    key: ZLinkClientServerServerDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.removeDescriptor(
      clientServerKey(key.channelName, key.serverRid),
      owner,
      reviveClientServerDescriptor,
      signal
    );
  }

  override async listClientServers(
    channelName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> {
    return this.observeStore('read', () =>
      this.listClientServersRequest(channelName, page, signal)
    );
  }

  private async listClientServersRequest(
    channelName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> {
    return this.listDescriptors(
      clientServerPrefix(channelName),
      page,
      reviveClientServerDescriptor,
      signal
    );
  }

  override async updateFanoutPublisher(
    descriptor: ZLinkFanoutPublisherDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('compare_exchange', () =>
      this.updateFanoutPublisherRequest(descriptor, intent, signal)
    );
  }

  private async updateFanoutPublisherRequest(
    descriptor: ZLinkFanoutPublisherDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    validateFanoutPublisherDescriptor(descriptor);
    const normalized = reviveFanoutDescriptor(descriptor);
    return this.updateDescriptor(
      fanoutKey(normalized.channelName, normalized.publisherRid),
      normalized,
      intent,
      reviveFanoutDescriptor,
      sameFanoutDescriptor,
      canRenewFanout,
      signal
    );
  }

  override async removeFanoutPublisher(
    key: ZLinkFanoutPublisherDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.observeStore('release', () =>
      this.removeFanoutPublisherRequest(key, owner, signal)
    );
  }

  private async removeFanoutPublisherRequest(
    key: ZLinkFanoutPublisherDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.removeDescriptor(
      fanoutKey(key.channelName, key.publisherRid),
      owner,
      reviveFanoutDescriptor,
      signal
    );
  }

  override async listFanoutPublishers(
    channelName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> {
    return this.observeStore('read', () =>
      this.listFanoutPublishersRequest(channelName, page, signal)
    );
  }

  private async listFanoutPublishersRequest(
    channelName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> {
    return this.listDescriptors(fanoutPrefix(channelName), page, reviveFanoutDescriptor, signal);
  }

  override async updateSpot(
    location: ZLinkSpotLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('compare_exchange', () =>
      this.updateSpotRequest(location, intent, signal)
    );
  }

  private async updateSpotRequest(
    location: ZLinkSpotLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.updateOwnedLocation(
      spotKey(location.meshName, String(location.spotId)),
      normalizeSpot(location),
      intent,
      signal
    );
  }

  override async removeSpot(
    key: ZLinkSpotLocationKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.observeStore('release', () => this.removeSpotRequest(key, owner, signal));
  }

  private async removeSpotRequest(
    key: ZLinkSpotLocationKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.removeOwnedLocation(spotKey(key.meshName, String(key.spotId)), owner, signal);
  }

  override async resolveSpot(
    key: ZLinkSpotLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkSpotLocation | undefined> {
    return this.observeStore('read', () => this.resolveSpotRequest(key, signal));
  }

  private async resolveSpotRequest(
    key: ZLinkSpotLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkSpotLocation | undefined> {
    const value = await this.readOwnedLocation<ZLinkSpotLocation>(
      spotKey(key.meshName, String(key.spotId)),
      signal
    );
    return value === undefined ? undefined : normalizeSpot(value);
  }

  override async listSpots(
    filter: ZLinkSpotLocationFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkSpotLocation>> {
    return this.observeStore('read', () => this.listSpotsRequest(filter, page, signal));
  }

  private async listSpotsRequest(
    filter: ZLinkSpotLocationFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkSpotLocation>> {
    return this.listOwnedLocations(
      `${PREFIX}spot:`,
      page,
      normalizeSpot,
      (value) => matchesSpot(value, filter),
      signal
    );
  }

  override async updateActor(
    location: ZLinkActorLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('compare_exchange', () =>
      this.updateActorRequest(location, intent, signal)
    );
  }

  private async updateActorRequest(
    location: ZLinkActorLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.updateOwnedLocation(
      actorKey(location.meshName, location.actorId),
      normalizeActor(location),
      intent,
      signal,
      location
    );
  }

  override async removeActor(
    key: ZLinkActorLocationKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.observeStore('release', () => this.removeActorRequest(key, owner, signal));
  }

  private async removeActorRequest(
    key: ZLinkActorLocationKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    return this.removeOwnedLocation(actorKey(key.meshName, key.actorId), owner, signal);
  }

  override async resolveActor(
    key: ZLinkActorLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkActorLocation | undefined> {
    return this.observeStore('read', () => this.resolveActorRequest(key, signal));
  }

  private async resolveActorRequest(
    key: ZLinkActorLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkActorLocation | undefined> {
    const value = await this.readOwnedLocation<ZLinkActorLocation>(
      actorKey(key.meshName, key.actorId),
      signal
    );
    return value === undefined ? undefined : normalizeActor(value);
  }

  override async listActors(
    filter: ZLinkActorLocationFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkActorLocation>> {
    return this.observeStore('read', () => this.listActorsRequest(filter, page, signal));
  }

  private async listActorsRequest(
    filter: ZLinkActorLocationFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkActorLocation>> {
    return this.listOwnedLocations(
      `${PREFIX}actor:`,
      page,
      normalizeActor,
      (value) => matchesActor(value, filter),
      signal
    );
  }

  override async updateRoute(
    location: ZLinkRouteLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('compare_exchange', () =>
      this.updateRouteRequest(location, intent, signal)
    );
  }

  private async updateRouteRequest(
    location: ZLinkRouteLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const rowKey = routeKey(String(location.routeKind), location.routeKey);
    const normalized = normalizeRoute(location);
    const current = await this.provider.read(rowKey, signal);
    let generation = 1n;
    let condition: ZLinkStoreCondition = { kind: 'missing', key: rowKey };
    if (current.kind === 'found') {
      const record = decodeJson<DescriptorRecord<ZLinkRouteLocation>>(current.value.bytes);
      const stored = normalizeRoute(record.descriptor);
      generation = BigInt(record.generation);
      if (intent === 1) {
        const ownerLease = await this.provider.read(ownerKey(stored.ownerId), signal);
        if (ownerLease.kind === 'found') {
          return {
            status: WriteStatus.RejectedConflict,
            generation,
            updatedAt: current.value.storeNow
          };
        }
      } else if (
        intent === 2 &&
        (stored.ownerId !== normalized.ownerId ||
          (normalized.generation !== 0n && stored.generation !== normalized.generation))
      ) {
        return {
          status: WriteStatus.IgnoredStale,
          generation,
          updatedAt: current.value.storeNow
        };
      }
      if (intent !== 2) generation += 1n;
      condition = { kind: 'version', key: rowKey, expected: current.value.version };
    } else if (intent === 2) {
      return rejected(new Date());
    }
    const stored = { ...normalized, generation };
    const conditions: ZLinkStoreCondition[] = [condition];
    if (current.kind === 'missing') {
      const writer = this.writerLease.condition();
      if (writer === undefined) return rejected(current.storeNow);
      conditions.push(writer);
    }
    const result = await this.provider.write(
      {
        conditions,
        mutations: [
          {
            kind: 'put',
            key: rowKey,
            bytes: encodeJson<DescriptorRecord<ZLinkRouteLocation>>({
              generation: generation.toString(),
              descriptor: stored
            })
          }
        ]
      },
      signal
    );
    return result.kind === 'applied'
      ? { status: WriteStatus.Stored, generation, updatedAt: result.storeNow }
      : rejected(result.storeNow);
  }

  override async removeRoute(
    key: ZLinkRouteLocationKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    return this.observeStore('release', () => this.removeRouteRequest(key, owner, signal));
  }

  private async removeRouteRequest(
    key: ZLinkRouteLocationKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const rowKey = routeKey(String(key.routeKind), key.routeKey);
    const current = await this.provider.read(rowKey, signal);
    if (current.kind === 'missing') return rejected(current.storeNow);
    const record = decodeJson<DescriptorRecord<ZLinkRouteLocation>>(current.value.bytes);
    if (
      record.descriptor.ownerId !== owner.ownerId ||
      record.descriptor.generation !== owner.leaseGeneration
    ) {
      return {
        status: WriteStatus.IgnoredStale,
        generation: BigInt(record.generation),
        updatedAt: current.value.storeNow
      };
    }
    const result = await this.provider.write(
      {
        conditions: [{ kind: 'version', key: rowKey, expected: current.value.version }],
        mutations: [{ kind: 'delete', key: rowKey }]
      },
      signal
    );
    return result.kind === 'applied'
      ? {
          status: WriteStatus.Stored,
          generation: BigInt(record.generation),
          updatedAt: result.storeNow
        }
      : rejected(result.storeNow);
  }

  override async resolveRoute(
    key: ZLinkRouteLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkRouteLocation | undefined> {
    return this.observeStore('read', () => this.resolveRouteRequest(key, signal));
  }

  private async resolveRouteRequest(
    key: ZLinkRouteLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkRouteLocation | undefined> {
    const value = await this.readOwnedLocation<ZLinkRouteLocation>(
      routeKey(String(key.routeKind), key.routeKey),
      signal
    );
    return value === undefined ? undefined : normalizeRoute(value);
  }

  override async listRoutes(
    filter: ZLinkRouteLocationFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkRouteLocation>> {
    return this.observeStore('read', () => this.listRoutesRequest(filter, page, signal));
  }

  private async listRoutesRequest(
    filter: ZLinkRouteLocationFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkRouteLocation>> {
    return this.listOwnedLocations(
      `${PREFIX}route:`,
      page,
      normalizeRoute,
      (value) => matchesRoute(value, filter),
      signal
    );
  }

  override async removeAllByOwner(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<bigint> {
    return this.observeStore('release', () => this.removeAllByOwnerRequest(owner, signal));
  }

  private async removeAllByOwnerRequest(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<bigint> {
    const leaseKey = ownerKey(owner.ownerId);
    const lease = await this.provider.read(leaseKey, signal);
    if (liveOwnerLeaseGeneration(lease) !== owner.leaseGeneration) return 0n;
    return this.removeOwnedAuthorities(owner, signal);
  }

  private async removeOwnedAuthorities(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<bigint> {
    const OWNER_CLEANUP_MAX_BATCH_SIZE = 512;
    let removed = 0n;
    for (;;) {
      let cursor: ZLinkStoreScanCursor | undefined;
      let expired = false;
      do {
        signal?.throwIfAborted();
        const result = await this.provider.scan(
          {
            prefix: AUTHORITY_PREIMAGE_PREFIX,
            cursor,
            limit: 1_000
          },
          signal
        );
        if (result.kind === 'expired') {
          expired = true;
          break;
        }
        const pendingActive: OwnerCleanupActiveItem[] = [];
        for (const item of result.value.items) {
          signal?.throwIfAborted();
          const key = tryDecodeScannedAuthorityKey(item.key);
          if (key === undefined) continue;
          const record = await this.decodeScannedAuthorityRecord(
            item.key,
            item.value,
            signal,
            'conditionalWrite'
          );
          if (record === undefined) continue;
          if (
            record.snapshot.ownerId !== owner.ownerId ||
            record.snapshot.ownerLeaseGeneration !== owner.leaseGeneration ||
            record.aggregate !== undefined
          )
            continue;
          if (record.snapshot.allocation.state === 'active') {
            pendingActive.push({
              rowKey: item.key,
              version: item.value.version,
              allocation: record.snapshot.allocation
            });
            if (pendingActive.length >= OWNER_CLEANUP_MAX_BATCH_SIZE) {
              const flushed = await this.flushActiveCleanupItems(owner, pendingActive, signal);
              removed += flushed.removed;
              pendingActive.length = 0;
              if (flushed.ownerInvalid) return removed;
            }
            continue;
          }
          if (pendingActive.length > 0) {
            const flushed = await this.flushActiveCleanupItems(owner, pendingActive, signal);
            removed += flushed.removed;
            pendingActive.length = 0;
            if (flushed.ownerInvalid) return removed;
          }
          const reservationId = record.snapshot.pendingCreation?.reservationId;
          if (reservationId === undefined) continue;
          const aborted = await this.abortRequest(
            {
              key: decodeAuthorityKey(key),
              reservationId,
              expectedStoreVersion: item.value.version.value,
              target: {
                meshName: record.snapshot.allocation.descriptor.meshName,
                nodeRid: record.snapshot.allocation.descriptor.rid,
                nodeLifecycleGeneration: record.snapshot.allocation.descriptorLifecycleGeneration,
                owner: {
                  ownerId: record.snapshot.ownerId,
                  leaseGeneration: record.snapshot.ownerLeaseGeneration
                }
              }
            },
            signal
          );
          if (aborted.kind === 'aborted') removed += 1n;
          else if (aborted.kind === 'stale') {
            if (
              await this.releaseEndedReservationRequest(
                key,
                item.value.version.value,
                signal,
                undefined,
                owner
              )
            )
              removed += 1n;
          }
        }
        if (pendingActive.length > 0) {
          const flushed = await this.flushActiveCleanupItems(owner, pendingActive, signal);
          removed += flushed.removed;
          if (flushed.ownerInvalid) return removed;
        }
        cursor = result.value.nextCursor;
      } while (cursor !== undefined);
      if (expired) continue;
      return removed;
    }
  }

  private buildOwnerCleanupBatchRequest(
    owner: ZLinkLocationOwnerToken,
    items: readonly OwnerCleanupActiveItem[]
  ): ZLinkStoreWriteRequest {
    const leaseKey = ownerKey(owner.ownerId);
    return {
      conditions: [
        leaseValueCondition(leaseKey, owner),
        ...items.map((item) => ({
          kind: 'version' as const,
          key: item.rowKey,
          expected: item.version
        }))
      ],
      mutations: [
        ...items.map((item) => ({ kind: 'delete' as const, key: item.rowKey })),
        ...capacityMutations(...items.map((item) => ({ ...item.allocation, active: -1 as const })))
      ]
    };
  }

  private fitsOwnerCleanupBatchLimit(
    owner: ZLinkLocationOwnerToken,
    items: readonly OwnerCleanupActiveItem[]
  ): boolean {
    const fenced = fenceAuthorityWrites(this.buildOwnerCleanupBatchRequest(owner, items));
    const keys = new Set<string>();
    for (const condition of fenced.conditions) {
      if (condition.kind === 'sumAtMost') {
        for (const key of condition.keys) keys.add(key.value);
      } else {
        keys.add(condition.key.value);
      }
    }
    for (const mutation of fenced.mutations) keys.add(mutation.key.value);
    return (
      keys.size <= ZLINK_PROVIDER_MAX_WRITE_KEYS &&
      storeWriteRequestSize(fenced) <= ZLINK_PROVIDER_MAX_WRITE_BYTES
    );
  }

  private async flushActiveCleanupItems(
    owner: ZLinkLocationOwnerToken,
    items: readonly OwnerCleanupActiveItem[],
    signal?: AbortSignal
  ): Promise<{ removed: bigint; ownerInvalid: boolean }> {
    let removed = 0n;
    let offset = 0;
    while (offset < items.length) {
      signal?.throwIfAborted();
      let end = items.length;
      if (end - offset > 1 && !this.fitsOwnerCleanupBatchLimit(owner, items.slice(offset, end))) {
        let lo = 1;
        let hi = end - offset - 1;
        while (lo < hi) {
          const mid = (lo + hi + 1) >> 1;
          if (this.fitsOwnerCleanupBatchLimit(owner, items.slice(offset, offset + mid))) {
            lo = mid;
          } else {
            hi = mid - 1;
          }
        }
        end = offset + lo;
      }
      const result = await this.deleteActiveCleanupChunk(owner, items.slice(offset, end), signal);
      removed += result.removed;
      if (result.ownerInvalid) return { removed, ownerInvalid: true };
      offset = end;
    }
    return { removed, ownerInvalid: false };
  }

  private async deleteActiveCleanupChunk(
    owner: ZLinkLocationOwnerToken,
    chunk: readonly OwnerCleanupActiveItem[],
    signal?: AbortSignal
  ): Promise<{ removed: bigint; ownerInvalid: boolean }> {
    signal?.throwIfAborted();
    const result = await this.provider.write(
      this.buildOwnerCleanupBatchRequest(owner, chunk),
      signal
    );
    if (result.kind === 'applied') {
      return { removed: BigInt(chunk.length), ownerInvalid: false };
    }
    signal?.throwIfAborted();
    const leaseRead = await this.provider.read(ownerKey(owner.ownerId), signal);
    if (!sameLiveLease(leaseRead, owner)) {
      return { removed: 0n, ownerInvalid: true };
    }
    if (chunk.length === 1) {
      return { removed: 0n, ownerInvalid: false };
    }
    const mid = chunk.length >> 1;
    const left = await this.deleteActiveCleanupChunk(owner, chunk.slice(0, mid), signal);
    if (left.ownerInvalid) return left;
    const right = await this.deleteActiveCleanupChunk(owner, chunk.slice(mid), signal);
    return { removed: left.removed + right.removed, ownerInvalid: right.ownerInvalid };
  }

  private async updateDescriptor<T extends OwnedDescriptor>(
    rowKey: ZLinkStoreKey,
    descriptor: T,
    intent: ZLinkMeshNodeWriteIntent,
    revive: (descriptor: T) => T,
    same: (left: T, right: T) => boolean,
    canRenew: (current: T, next: T) => boolean,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const leaseKey = ownerKey(descriptor.ownerId);
    const [lease, current] = await Promise.all([
      this.provider.read(leaseKey, signal),
      this.provider.read(rowKey, signal)
    ]);
    if (lease.kind === 'missing') return rejected(lease.storeNow);
    if (!matchesLiveOwnerLease(lease, descriptor.ownerId, descriptor.leaseGeneration)) {
      return rejected(lease.value.storeNow);
    }

    let generation = 1n;
    if (current.kind === 'found') {
      const record = decodeCanonicalDescriptorRecord<T>(current.value.bytes);
      const stored = revive(record.descriptor);
      if (record.generation !== undefined) generation = BigInt(record.generation);
      if (same(stored, descriptor))
        return { status: WriteStatus.Stored, generation, updatedAt: current.value.storeNow };
      const currentLease = await this.provider.read(ownerKey(stored.ownerId), signal);
      const currentLeaseGeneration = liveOwnerLeaseGeneration(currentLease);
      const sameExecution =
        stored.lifecycleGeneration === descriptor.lifecycleGeneration &&
        this.replacedOwnerIds.has(stored.ownerId);
      if (
        intent === ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim &&
        stored.ownerId !== descriptor.ownerId &&
        !sameExecution &&
        currentLeaseGeneration !== stored.leaseGeneration &&
        !this.ownerLeaseReleaseDelay.allows(
          { ownerId: stored.ownerId, leaseGeneration: stored.leaseGeneration },
          readStoreNow(currentLease)
        )
      )
        throw new ZLinkOwnerLeaseReleaseDelayPendingError();
      const takeover = canTakeOverStoredLocation(
        intent,
        stored.ownerId,
        stored.leaseGeneration,
        descriptor.ownerId,
        descriptor.leaseGeneration,
        currentLeaseGeneration,
        sameExecution
      );
      const renew =
        (intent === ZLinkLocationWriteIntent.Renew ||
          intent === ZLinkInternalMeshNodeWriteIntent.FixedRidRenew) &&
        canRenew(stored, descriptor);
      if (!takeover && !renew) {
        return {
          status:
            (intent === ZLinkLocationWriteIntent.NewClaim ||
              intent === ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim ||
              intent === ZLinkInternalMeshNodeWriteIntent.RecoveryClaim) &&
            currentLeaseGeneration !== undefined
              ? WriteStatus.RejectedConflict
              : WriteStatus.IgnoredStale,
          generation,
          updatedAt: current.value.storeNow
        };
      }
      if (takeover) generation += 1n;
    } else if (
      intent === ZLinkLocationWriteIntent.Renew ||
      intent === ZLinkInternalMeshNodeWriteIntent.FixedRidRenew
    ) {
      return rejected(lease.value.storeNow);
    }

    return this.writeDescriptorWithReconciliation(
      leaseKey,
      descriptor.ownerId,
      descriptor.leaseGeneration,
      rowKey,
      current,
      encodeCanonicalDescriptorRecord(descriptor),
      generation,
      signal
    );
  }

  private async writeDescriptorWithReconciliation(
    leaseKey: ZLinkStoreKey,
    ownerId: string,
    leaseGeneration: bigint,
    rowKey: ZLinkStoreKey,
    predecessor: ZLinkStoreReadResult,
    encodedDescriptor: Uint8Array,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    let currentRow = predecessor;

    for (let attempt = 0; attempt <= MAX_DESCRIPTOR_WRITE_RETRIES; attempt += 1) {
      const rowCondition: ZLinkStoreCondition =
        currentRow.kind === 'found'
          ? { kind: 'version', key: rowKey, expected: currentRow.value.version }
          : { kind: 'missing', key: rowKey };
      let result: Awaited<ReturnType<ZLinkLocationStore['write']>>;
      try {
        result = await this.provider.write(
          {
            conditions: [leaseValueCondition(leaseKey, { ownerId, leaseGeneration }), rowCondition],
            mutations: [{ kind: 'put', key: rowKey, bytes: encodedDescriptor }]
          },
          signal
        );
      } catch (failure) {
        // Location runtime §10: the Store may have applied a write whose result
        // was lost. Re-read the same key; the same bytes confirm the write.
        const confirmed = await this.provider.read(rowKey, signal).catch(() => undefined);
        if (
          confirmed?.kind === 'found' &&
          Buffer.from(confirmed.value.bytes).equals(Buffer.from(encodedDescriptor))
        ) {
          return { status: WriteStatus.Stored, generation, updatedAt: confirmed.value.storeNow };
        }
        throw failure;
      }
      if (result.kind === 'applied') {
        return { status: WriteStatus.Stored, generation, updatedAt: result.storeNow };
      }
      if (attempt === MAX_DESCRIPTOR_WRITE_RETRIES) return ignoredStale(result.storeNow);

      const [refreshedLease, refreshedRow] = await Promise.all([
        this.provider.read(leaseKey, signal),
        this.provider.read(rowKey, signal)
      ]);
      if (
        refreshedLease.kind === 'missing' ||
        !matchesLiveOwnerLease(refreshedLease, ownerId, leaseGeneration) ||
        !sameDescriptorPredecessor(predecessor, refreshedRow)
      ) {
        return ignoredStale(result.storeNow);
      }

      currentRow = refreshedRow;
    }
    throw new Error('Descriptor write retry loop exhausted unexpectedly.');
  }

  private async removeDescriptor<T extends OwnedDescriptor>(
    rowKey: ZLinkStoreKey,
    owner: ZLinkLocationOwnerToken,
    revive: (descriptor: T) => T,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    const current = await this.provider.read(rowKey, signal);
    if (current.kind === 'missing') return WriteStatus.IgnoredStale;
    const descriptor = revive(decodeCanonicalDescriptorRecord<T>(current.value.bytes).descriptor);
    if (
      descriptor.ownerId !== owner.ownerId ||
      descriptor.leaseGeneration !== owner.leaseGeneration
    ) {
      return WriteStatus.IgnoredStale;
    }
    const result = await this.provider.write(
      {
        conditions: [{ kind: 'version', key: rowKey, expected: current.value.version }],
        mutations: [{ kind: 'delete', key: rowKey }]
      },
      signal
    );
    return result.kind === 'applied' ? WriteStatus.Stored : WriteStatus.IgnoredStale;
  }

  private async listDescriptors<T extends OwnedDescriptor>(
    prefix: string,
    page: ZLinkPageRequest,
    revive: (descriptor: T) => T,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<T>> {
    const result = await this.provider.scan(
      {
        prefix,
        cursor:
          page.continuationToken === undefined
            ? undefined
            : ({ value: page.continuationToken } as ZLinkStoreScanCursor),
        limit: page.pageSize ?? zlinkRuntimeDefaultLocationOptions.listPageSize
      },
      signal
    );
    if (result.kind === 'expired') {
      throw new Error('Location Store scan snapshot expired.');
    }
    return {
      items: result.value.items.map((item) =>
        revive(decodeCanonicalDescriptorRecord<T>(item.value.bytes).descriptor)
      ),
      continuationToken: result.value.nextCursor?.value
    };
  }

  private async userSpotMembershipConditions(
    spotId: string,
    objectGeneration: bigint,
    signal?: AbortSignal,
    conditionedOwner?: ZLinkLocationOwnerToken
  ): Promise<
    | SingleKeyCondition[]
    | {
        readonly failureKind:
          ZLinkFrameworkErrorKind.NotFound | ZLinkFrameworkErrorKind.Unavailable;
      }
  > {
    const key = authorityKey(encodeAuthorityKey('user_spot', spotId).value);
    const read = await this.provider.read(key, signal);
    if (read.kind === 'missing') return { failureKind: ZLinkFrameworkErrorKind.NotFound };
    const record = await this.decodeAuthorityRecord(key, read.value, signal);
    const snapshot = record.snapshot;
    if (
      record.aggregate !== undefined ||
      snapshot.allocation.objectKind !== 'user_spot' ||
      snapshot.allocation.state !== 'active' ||
      snapshot.objectGeneration !== objectGeneration ||
      decodeServiceReadySpotAuthority(snapshot.payload)?.kind !== 'user_spot'
    )
      return { failureKind: ZLinkFrameworkErrorKind.Unavailable };
    const leaseKey = ownerKey(snapshot.ownerId);
    const lease = await this.provider.read(leaseKey, signal);
    if (!sameLiveOwner(lease, snapshot))
      return { failureKind: ZLinkFrameworkErrorKind.Unavailable };
    return [
      { kind: 'version', key, expected: read.value.version },
      ...(conditionedOwner?.ownerId === snapshot.ownerId &&
      conditionedOwner.leaseGeneration === snapshot.ownerLeaseGeneration
        ? []
        : [
            leaseValueCondition(leaseKey, {
              ownerId: snapshot.ownerId,
              leaseGeneration: snapshot.ownerLeaseGeneration
            })
          ])
    ];
  }

  private async updateOwnedLocation<T extends LeaseOwnedLocation>(
    rowKey: ZLinkStoreKey,
    location: T,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal,
    membership?: Pick<ZLinkActorLocation, 'spotKind' | 'spotId' | 'spotGeneration'>
  ): Promise<ZLinkLocationWriteResult> {
    const leaseKey = ownerKey(location.ownerId);
    const [lease, current] = await Promise.all([
      this.provider.read(leaseKey, signal),
      this.provider.read(rowKey, signal)
    ]);
    if (lease.kind === 'missing') return rejected(lease.storeNow);
    if (liveOwnerLeaseGeneration(lease) !== locationOwnerGeneration(location)) {
      return rejected(lease.value.storeNow);
    }

    let generation = 1n;
    let rowCondition: ZLinkStoreCondition = { kind: 'missing', key: rowKey };
    if (current.kind === 'found') {
      const record = decodeJson<DescriptorRecord<T>>(current.value.bytes);
      generation = BigInt(record.generation);
      const stored = record.descriptor;
      if (intent === 2) {
        if (
          stored.ownerId !== location.ownerId ||
          locationOwnerGeneration(stored) !== locationOwnerGeneration(location)
        ) {
          return {
            status: WriteStatus.IgnoredStale,
            generation,
            updatedAt: current.value.storeNow
          };
        }
      } else {
        const currentLease = await this.provider.read(ownerKey(stored.ownerId), signal);
        const currentLeaseGeneration = liveOwnerLeaseGeneration(currentLease);
        const takeover = canTakeOverStoredLocation(
          intent,
          stored.ownerId,
          locationOwnerGeneration(stored),
          location.ownerId,
          locationOwnerGeneration(location),
          currentLeaseGeneration
        );
        if (!takeover) {
          return {
            status: WriteStatus.RejectedConflict,
            generation,
            updatedAt: current.value.storeNow
          };
        }
        generation += 1n;
      }
      rowCondition = { kind: 'version', key: rowKey, expected: current.value.version };
    } else if (intent === 2) {
      return rejected(lease.value.storeNow);
    }

    const previousMembership =
      current.kind === 'found' && membership !== undefined
        ? decodeJson<DescriptorRecord<ZLinkActorLocation>>(current.value.bytes).descriptor
        : undefined;
    const membershipConditions =
      membership?.spotKind === ZLinkSpotKind.User &&
      (previousMembership?.spotKind !== ZLinkSpotKind.User ||
        String(previousMembership.spotId) !== String(membership.spotId) ||
        BigInt(previousMembership.spotGeneration) !== membership.spotGeneration)
        ? await this.userSpotMembershipConditions(
            String(membership.spotId),
            membership.spotGeneration,
            signal,
            { ownerId: location.ownerId, leaseGeneration: locationOwnerGeneration(location) }
          )
        : [];
    if (!Array.isArray(membershipConditions)) return rejected(lease.value.storeNow);

    const result = await this.provider.write(
      {
        conditions: [
          leaseValueCondition(leaseKey, {
            ownerId: location.ownerId,
            leaseGeneration: locationOwnerGeneration(location)
          }),
          rowCondition,
          ...membershipConditions
        ],
        mutations: [
          {
            kind: 'put',
            key: rowKey,
            bytes: encodeJson<DescriptorRecord<T>>({
              generation: generation.toString(),
              descriptor: location
            })
          }
        ]
      },
      signal
    );
    return result.kind === 'applied'
      ? { status: WriteStatus.Stored, generation, updatedAt: result.storeNow }
      : rejected(result.storeNow);
  }

  private async removeOwnedLocation(
    rowKey: ZLinkStoreKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    const current = await this.provider.read(rowKey, signal);
    if (current.kind === 'missing') return WriteStatus.IgnoredStale;
    const record = decodeJson<DescriptorRecord<LeaseOwnedLocation>>(current.value.bytes);
    const descriptor = record.descriptor as unknown as {
      readonly ownerId: string;
      readonly leaseGeneration?: bigint;
    };
    const leaseGeneration = descriptor.leaseGeneration ?? BigInt(record.generation);
    if (descriptor.ownerId !== owner.ownerId || leaseGeneration !== owner.leaseGeneration) {
      return WriteStatus.IgnoredStale;
    }
    const result = await this.provider.write(
      {
        conditions: [{ kind: 'version', key: rowKey, expected: current.value.version }],
        mutations: [{ kind: 'delete', key: rowKey }]
      },
      signal
    );
    return result.kind === 'applied' ? WriteStatus.Stored : WriteStatus.IgnoredStale;
  }

  private async readOwnedLocation<T extends StoredLocation>(
    rowKey: ZLinkStoreKey,
    signal?: AbortSignal
  ): Promise<T | undefined> {
    const result = await this.provider.read(rowKey, signal);
    return result.kind === 'missing'
      ? undefined
      : decodeJson<DescriptorRecord<T>>(result.value.bytes).descriptor;
  }

  private async listOwnedLocations<T extends StoredLocation>(
    prefix: string,
    page: ZLinkPageRequest,
    revive: (value: T) => T,
    matches: (value: T) => boolean,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<T>> {
    const requested = page.pageSize ?? zlinkRuntimeDefaultLocationOptions.listPageSize;
    let cursor =
      page.continuationToken === undefined
        ? undefined
        : ({ value: page.continuationToken } as ZLinkStoreScanCursor);
    const items: T[] = [];
    do {
      const result = await this.provider.scan(
        {
          prefix,
          cursor,
          limit: requested
        },
        signal
      );
      if (result.kind === 'expired') {
        throw new Error('Location Store scan snapshot expired.');
      }
      for (const item of result.value.items) {
        const value = revive(decodeJson<DescriptorRecord<T>>(item.value.bytes).descriptor);
        if (matches(value)) items.push(value);
        if (items.length === requested) {
          return {
            items,
            continuationToken: result.value.nextCursor?.value
          };
        }
      }
      cursor = result.value.nextCursor;
    } while (cursor !== undefined);
    return { items };
  }

  private async readAuthorityAggregate(
    rowKey: ZLinkStoreKey,
    value: ZLinkStoreValue,
    signal?: AbortSignal
  ): Promise<{ record: AuthorityRecord; aggregate: AggregateRecord | undefined }> {
    const record = await this.decodeAuthorityRecord(rowKey, value, signal);
    const marker = record.aggregate;
    if (marker === undefined) return { record, aggregate: undefined };
    const fence = aggregateFence(aggregateId(marker.aggregateId), marker.aggregateGeneration);
    const aggregateRead = await this.provider.read(aggregateKey(fence), signal);
    let aggregate: AggregateRecord;
    try {
      if (aggregateRead.kind === 'missing') {
        throw new TypeError('Aggregate participant references a missing authority record.');
      }
      aggregate = decodeAggregateRecord(aggregateRead.value.bytes, fence);
    } catch (error) {
      throw new UnresolvedAggregateValue(error);
    }
    return {
      record:
        aggregate.state === 'aborted'
          ? withoutAbortedAggregate(record, marker.aggregateId)
          : record,
      aggregate
    };
  }

  private async readAuthoritySnapshot(
    rowKey: ZLinkStoreKey,
    value: ZLinkStoreValue,
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot> {
    const { record, aggregate } = await this.readAuthorityAggregate(rowKey, value, signal);
    return this.projectAuthority(rowKey, value, record, aggregate, signal);
  }

  private async projectAuthority(
    rowKey: ZLinkStoreKey,
    { version, storeNow }: ZLinkStoreValue,
    record: AuthorityRecord,
    aggregate: AggregateRecord | undefined,
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot> {
    const marker = record.aggregate;
    const publicVersion = publicAuthorityVersion(rowKey, record, aggregate?.state, version);
    if (marker === undefined || aggregate === undefined) {
      return authoritySnapshot(record.snapshot, publicVersion, storeNow);
    }
    if (aggregate.state !== 'committed') {
      return {
        ...authoritySnapshot(record.snapshot, publicVersion, storeNow),
        aggregateMarker: {
          aggregateId: marker.aggregateId,
          aggregateGeneration: marker.aggregateGeneration
        }
      };
    }
    const fence = aggregateFence(aggregateId(marker.aggregateId), marker.aggregateGeneration);
    return authoritySnapshot(
      await this.readCommittedParticipant(fence, record, marker, aggregate, signal),
      publicVersion,
      storeNow
    );
  }

  private async readCommittedParticipant(
    fence: ZLinkAggregateFence,
    record: AuthorityRecord,
    marker: AggregateParticipantFenceRecord,
    aggregate: AggregateRecord,
    signal?: AbortSignal
  ): Promise<StoredAuthoritySnapshot> {
    let payload: Uint8Array;
    try {
      const sealedPayload = await this.aggregateInventory.readAuthorityPayload(
        fence,
        marker.index,
        marker.authorityPayloadSha256,
        signal
      );
      payload = projectRelocationAuthorityPayload(sealedPayload, {
        owner: aggregate.targetOwner,
        descriptor: aggregate.targetDescriptor,
        nodeGeneration: aggregate.targetDescriptorLifecycleGeneration,
        objectGeneration: record.snapshot.objectGeneration,
        ownerTransition: marker.ownerTransition
      });
    } catch (error) {
      if (!(error instanceof ZLinkAggregateInventoryError) && !isAuthorityDataLost(error))
        throw error;
      throw new UnresolvedAggregateValue(error);
    }
    return committedParticipantSnapshot(record, marker, aggregate, payload);
  }

  private async readAggregateInventoryOrConcurrentChange(
    fence: ZLinkAggregateFence,
    rowKey: ZLinkStoreKey,
    expectedVersion: ZLinkStoreVersion,
    aggregate: AggregateRecord,
    signal?: AbortSignal
  ): Promise<
    | { readonly kind: 'entries'; readonly entries: readonly StoredAggregateInventoryEntry[] }
    | { readonly kind: 'changed'; readonly latest?: AggregateRecord }
  > {
    try {
      const entries = await this.aggregateInventory.read(
        fence,
        Buffer.from(aggregate.inventoryDigestSha256, 'hex'),
        signal
      );
      return { kind: 'entries', entries };
    } catch (error) {
      if (!(error instanceof ZLinkAggregateInventoryMissingValueError)) throw error;
      const latest = await this.provider.read(rowKey, signal);
      if (latest.kind === 'missing') return { kind: 'changed' };
      if (latest.value.version.value !== expectedVersion.value) {
        return { kind: 'changed', latest: decodeAggregateRecord(latest.value.bytes, fence) };
      }
      throw error;
    }
  }

  private async normalizeCommittedAggregate(
    fence: ZLinkAggregateFence,
    aggregate: AggregateRecord,
    signal?: AbortSignal
  ): Promise<void> {
    if (!(await this.aggregateInventory.hasRoot(fence, signal))) return;
    let entries: readonly StoredAggregateInventoryEntry[];
    try {
      entries = await this.aggregateInventory.read(
        fence,
        Buffer.from(aggregate.inventoryDigestSha256, 'hex'),
        signal
      );
    } catch (error) {
      if (error instanceof ZLinkAggregateInventoryMissingValueError) return;
      throw error;
    }
    let failure: unknown;
    await parallelForEach(entries, LOCATION_STORE_WRITE_CONCURRENCY, async (entry, index) => {
      try {
        await this.normalizeParticipantRow(
          fence,
          { value: entry.authorityKey } as ZLinkAuthorityKey,
          undefined,
          signal,
          { aggregate, index, entry }
        );
      } catch (error) {
        failure ??= error;
      }
    });
    if (failure !== undefined) throw failure;
  }

  // False retires a missing or replaced row. Store failures reject for renewal retry.
  async normalizeCommittedParticipant(
    fence: ZLinkAggregateFence,
    key: ZLinkAuthorityKey,
    expected: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<boolean> {
    return this.normalizeParticipantRow(fence, key, expected, signal);
  }

  private async normalizeParticipantRow(
    fence: ZLinkAggregateFence,
    key: ZLinkAuthorityKey,
    expected: ZLinkAuthoritySnapshot | undefined,
    signal?: AbortSignal,
    initial?: {
      aggregate: AggregateRecord;
      index: number;
      entry: StoredAggregateInventoryEntry;
    }
  ): Promise<boolean> {
    const rowKey = authorityKey(key.value);
    signal?.throwIfAborted();
    const current = await this.provider.read(rowKey, signal);
    if (current.kind === 'missing') return false;
    const record = await this.decodeAuthorityRecord(rowKey, current.value, signal);
    const marker = record.aggregate;
    if (marker === undefined) return true;
    if (
      marker.aggregateId !== fence.aggregateId.value ||
      marker.aggregateGeneration !== fence.aggregateGeneration
    ) {
      return false;
    }
    let snapshot: StoredAuthoritySnapshot;
    if (initial !== undefined) {
      const { aggregate, index, entry } = initial;
      if (!sameAggregateMarkerEntry(marker, fence, index, entry)) {
        throw new Error('Committed aggregate participant fence changed.');
      }
      const payload = projectRelocationAuthorityPayload(entry.authorityPayload, {
        owner: aggregate.targetOwner,
        descriptor: aggregate.targetDescriptor,
        nodeGeneration: aggregate.targetDescriptorLifecycleGeneration,
        objectGeneration: record.snapshot.objectGeneration,
        ownerTransition: entry.ownerTransition
      });
      snapshot = committedParticipantSnapshot(record, marker, aggregate, payload);
    } else {
      signal?.throwIfAborted();
      const { aggregate } = await this.readAuthorityAggregate(rowKey, current.value, signal);
      if (aggregate?.state !== 'committed' || expected === undefined) {
        throw new Error('Participant aggregate is not committed.');
      }
      signal?.throwIfAborted();
      snapshot = await this.readCommittedParticipant(fence, record, marker, aggregate, signal);
      if (
        snapshot.objectGeneration !== expected.objectGeneration ||
        snapshot.authorityOwnerGeneration !== expected.authorityOwnerGeneration ||
        snapshot.ownerId !== expected.ownerId ||
        snapshot.ownerLeaseGeneration !== expected.ownerLeaseGeneration
      ) {
        return false;
      }
    }
    const normalized: AuthorityRecord = {
      ...record,
      snapshot,
      aggregate: undefined,
      visibleStoreVersion: undefined
    };
    signal?.throwIfAborted();
    const result = await this.provider.write(
      {
        conditions: [
          {
            kind: 'version',
            key: rowKey,
            expected: current.value.version
          }
        ],
        mutations: [
          {
            kind: 'put',
            key: rowKey,
            bytes: encodeAuthorityRecord(normalized)
          }
        ]
      },
      signal
    );
    if (result.kind === 'applied') return true;
    if (result.kind === 'corrupt') {
      throw new Error('Committed aggregate participant normalization CAS failed.');
    }

    signal?.throwIfAborted();
    const latest = await this.provider.read(rowKey, signal);
    if (latest.kind === 'missing') return false;
    const latestRecord = await this.decodeAuthorityRecord(rowKey, latest.value, signal);
    const latestMarker = latestRecord.aggregate;
    if (latestMarker === undefined) return true;
    if (
      latestMarker.aggregateId !== fence.aggregateId.value ||
      latestMarker.aggregateGeneration !== fence.aggregateGeneration
    ) {
      return false;
    }
    if (
      initial !== undefined &&
      !sameAggregateMarkerEntry(latestMarker, fence, initial.index, initial.entry)
    ) {
      return false;
    }
    if (
      latestRecord.snapshot.objectGeneration !== record.snapshot.objectGeneration ||
      latestRecord.snapshot.authorityOwnerGeneration !== record.snapshot.authorityOwnerGeneration ||
      latestRecord.snapshot.ownerId !== record.snapshot.ownerId ||
      latestRecord.snapshot.ownerLeaseGeneration !== record.snapshot.ownerLeaseGeneration
    ) {
      return false;
    }
    throw new Error('Committed aggregate participant normalization CAS failed.');
  }

  private async abortAggregateStaging(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<void> {
    const key = aggregateKey(fence);
    for (;;) {
      const current = await this.provider.read(key, signal);
      if (current.kind === 'missing') return;
      const record = decodeAggregateRecord(current.value.bytes, fence);
      if (record.state === 'aborted') {
        await this.clearAggregateMarkersByScan(fence, signal);
        return;
      }
      if (record.state !== 'preparing') return;
      const request = await this.aggregateAbortWrite(
        fence,
        key,
        current.value.version,
        record,
        signal
      );
      if (request === undefined) return;
      const result = await this.provider.write(request, signal);
      if (result.kind === 'applied') {
        await this.clearAggregateMarkersByScan(fence, signal);
        return;
      }
    }
  }

  /** False when an unreadable authority can still hold a marker of the terminal aggregate. */
  private async clearTerminalAggregateMarkers(
    fence: ZLinkAggregateFence,
    committedRecord: Uint8Array | undefined,
    entries: readonly { readonly authorityKey: string }[] | undefined,
    signal?: AbortSignal
  ): Promise<boolean> {
    if (entries === undefined)
      return this.clearAggregateMarkersByScan(fence, signal, committedRecord);
    return this.clearAggregateMarkers(
      fence,
      entries.map((entry) => authorityKey(entry.authorityKey)),
      signal,
      committedRecord
    );
  }

  private async clearAggregateMarkersByScan(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal,
    committedRecord?: Uint8Array
  ): Promise<boolean> {
    let cleared = true;
    let cursor: ZLinkStoreScanCursor | undefined;
    for (;;) {
      const result = await this.provider.scan(
        {
          prefix: AUTHORITY_PREIMAGE_PREFIX,
          cursor,
          limit: 1_000
        },
        signal
      );
      if (result.kind === 'expired') {
        cursor = undefined;
        continue;
      }
      const matching: ZLinkStoreKey[] = [];
      for (const { key, value } of result.value.items) {
        if (tryDecodeScannedAuthorityKey(key) === undefined) continue;
        const record = await this.decodeScannedAuthorityRecord(key, value, signal);
        if (canHoldAggregateMarker(record, value, fence)) matching.push(key);
      }
      if (!(await this.clearAggregateMarkers(fence, matching, signal, committedRecord)))
        cleared = false;
      if (result.value.nextCursor === undefined) return cleared;
      cursor = result.value.nextCursor;
    }
  }

  private async clearAggregateMarkers(
    fence: ZLinkAggregateFence,
    keys: readonly ZLinkStoreKey[],
    signal?: AbortSignal,
    committedRecord?: Uint8Array
  ): Promise<boolean> {
    let cleared = true;
    await parallelForEach(keys, LOCATION_STORE_WRITE_CONCURRENCY, async (key) => {
      if (!(await this.clearAggregateMarker(fence, key, signal, committedRecord))) cleared = false;
    });
    return cleared;
  }

  /**
   * Removes one marker, or returns false when an unreadable authority can still hold it. A
   * committed participant takes its committed values in the same write.
   */
  private async clearAggregateMarker(
    fence: ZLinkAggregateFence,
    key: ZLinkStoreKey,
    signal?: AbortSignal,
    committedRecord?: Uint8Array
  ): Promise<boolean> {
    for (;;) {
      const current = await this.resolveAuthority(
        key,
        await this.provider.read(key, signal),
        async (value) => {
          const record = await this.decodeScannedAuthorityRecord(key, value, signal);
          if (!canHoldAggregateMarker(record, value, fence)) return { kind: 'cleared' as const };
          if (record?.aggregate === undefined) return { kind: 'unreadable' as const };
          const snapshot =
            committedRecord === undefined
              ? withoutAbortedAggregate(record, fence.aggregateId.value).snapshot
              : await this.readCommittedParticipant(
                  fence,
                  record,
                  record.aggregate,
                  decodeAggregateRecord(committedRecord, fence),
                  signal
                );
          return { kind: 'marked' as const, version: value.version, record, snapshot };
        },
        signal
      );
      if (current.kind === 'unreadable') return false;
      if (current.kind !== 'marked') return true;
      const result = await this.provider.write(
        {
          conditions: [{ kind: 'version', key, expected: current.version }],
          mutations: [
            {
              kind: 'put',
              key,
              bytes: encodeAuthorityRecord({
                ...current.record,
                snapshot: current.snapshot,
                aggregate: undefined,
                visibleStoreVersion: undefined
              } satisfies AuthorityRecord)
            }
          ]
        },
        signal
      );
      if (result.kind === 'applied') return true;
    }
  }
}

function withoutAbortedAggregate(record: AuthorityRecord, aggregateId: string): AuthorityRecord {
  const snapshot =
    record.snapshot.relocation?.relocationId === aggregateId
      ? { ...record.snapshot, relocation: undefined }
      : record.snapshot;
  return {
    ...record,
    snapshot,
    aggregate: undefined,
    visibleStoreVersion: undefined
  };
}

/**
 * An unreadable authority counts when its bytes name the aggregate. Without that name the
 * damage left no reference to the aggregate record, so the authority does not retain it.
 */
function canHoldAggregateMarker(
  record: AuthorityRecord | undefined,
  value: ZLinkStoreValue,
  fence: ZLinkAggregateFence
): boolean {
  if (record === undefined) return Buffer.from(value.bytes).includes(fence.aggregateId.value);
  return (
    record.aggregate?.aggregateId === fence.aggregateId.value &&
    record.aggregate.aggregateGeneration === fence.aggregateGeneration
  );
}

function publicAuthorityVersion(
  rowKey: ZLinkStoreKey,
  record: AuthorityRecord,
  state: AggregateRecord['state'] | undefined,
  physical: ZLinkStoreVersion
): ZLinkStoreVersion {
  if (state === 'preparing' || state === 'prepared') {
    if (record.visibleStoreVersion === undefined) {
      throw unreadableAuthorityRecord(
        rowKey,
        new TypeError('Aggregate participant is missing visibleStoreVersion.')
      );
    }
    return { value: record.visibleStoreVersion } as ZLinkStoreVersion;
  }
  return physical;
}

type OwnedDescriptor =
  ZLinkMeshNodeDescriptor | ZLinkClientServerServerDescriptor | ZLinkFanoutPublisherDescriptor;

type LeaseOwnedLocation = ZLinkSpotLocation | ZLinkActorLocation;
type StoredLocation = LeaseOwnedLocation | ZLinkRouteLocation;

/** The values of a committed participant. Every read and every marker removal uses them. */
function committedParticipantSnapshot(
  record: AuthorityRecord,
  marker: Pick<
    AggregateParticipantFenceRecord,
    'aggregateId' | 'ownerTransition' | 'targetAuthorityOwnerGeneration'
  >,
  aggregate: Pick<
    AggregateRecord,
    'targetOwner' | 'targetDescriptor' | 'targetDescriptorLifecycleGeneration'
  >,
  payload: Uint8Array
): StoredAuthoritySnapshot {
  const { relocation } = record.snapshot;
  const snapshot = {
    ...record.snapshot,
    payload: Buffer.from(payload),
    relocation: commitAuthorityRelocation(relocation, marker.aggregateId) ?? relocation
  };
  if (marker.ownerTransition !== 'newOwner') return snapshot;
  return {
    ...snapshot,
    authorityOwnerGeneration: marker.targetAuthorityOwnerGeneration,
    ownerId: aggregate.targetOwner.ownerId,
    ownerLeaseGeneration: aggregate.targetOwner.leaseGeneration,
    allocation: {
      ...snapshot.allocation,
      descriptor: { ...aggregate.targetDescriptor },
      descriptorLifecycleGeneration: aggregate.targetDescriptorLifecycleGeneration,
      capacity: cloneCapacity(snapshot.allocation.capacity)
    }
  };
}

function validateProviderAggregateRequest(request: ZLinkAggregatePrepareRequest): void {
  requireText(request.aggregateId.value, 'aggregate ID');
  if (request.aggregateGeneration < 1n || request.participants.length < 1) {
    throw new RangeError('Aggregate generation and participant count are invalid.');
  }
  for (const participant of request.participants) {
    if (participant.relocation !== undefined)
      encodeAuthorityAggregate(undefined, participant.relocation);
    requireText(participant.authorityKey.value, 'aggregate authority key');
    requireText(participant.expectedStoreVersion.value, 'aggregate expected Store version');
    if (
      participant.authorityPayload.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES ||
      participant.membershipMutation.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES
    ) {
      throw new RangeError(
        `Aggregate participant value exceeds ${ZLINK_PROVIDER_MAX_VALUE_BYTES / (1024 * 1024)} MiB.`
      );
    }
  }
}

function validateAggregateFence(fence: ZLinkAggregateFence): void {
  requireText(fence.aggregateId.value, 'aggregate ID');
  if (fence.aggregateGeneration < 1n) {
    throw new RangeError('Aggregate generation must be positive.');
  }
}

function aggregateRecord(
  request: ZLinkAggregatePrepareRequest,
  inventoryDigestSha256: string
): AggregateRecord {
  return {
    state: 'preparing',
    aggregateId: request.aggregateId.value,
    aggregateGeneration: request.aggregateGeneration,
    participantCount: request.participants.length,
    inventoryDigestSha256,
    targetDescriptor: { ...request.targetDescriptor },
    targetDescriptorLifecycleGeneration: request.targetDescriptorLifecycleGeneration,
    capacity: cloneCapacity(request.capacity),
    targetOwner: { ...request.targetOwner }
  };
}

function sameAggregatePrepare(record: AggregateRecord, preparingBytes: Uint8Array): boolean {
  return encodeAggregateRecord({ ...record, state: 'preparing' }).equals(preparingBytes);
}

function encodeAggregateRecord(record: AggregateRecord): Buffer {
  return encodeAggregateStorageJson({
    ...record,
    aggregateGeneration: record.aggregateGeneration.toString(),
    targetDescriptor: {
      meshName: record.targetDescriptor.meshName,
      routingIdHex: encodeRoutingIdStorageHex(record.targetDescriptor.rid)
    },
    targetDescriptorLifecycleGeneration: record.targetDescriptorLifecycleGeneration.toString(),
    targetOwner: {
      ownerId: record.targetOwner.ownerId,
      ownerLeaseGeneration: record.targetOwner.leaseGeneration.toString()
    },
    capacity: canonicalAuthorityCapacity(record.capacity)
  });
}

function decodeAggregateRecord(bytes: Uint8Array, fence: ZLinkAggregateFence): AggregateRecord {
  const value = jsonObject(JSON.parse(decodeText(bytes)));
  const descriptor = jsonObject(value.targetDescriptor);
  const owner = jsonObject(value.targetOwner);
  const capacity = jsonObject(value.capacity);
  const state = value.state;
  const participantCount = value.participantCount;
  const digest = value.inventoryDigestSha256;
  if (
    value.aggregateId !== fence.aggregateId.value ||
    value.aggregateGeneration !== fence.aggregateGeneration.toString() ||
    (state !== 'preparing' &&
      state !== 'prepared' &&
      state !== 'committed' &&
      state !== 'aborted') ||
    typeof participantCount !== 'number' ||
    !Number.isSafeInteger(participantCount) ||
    participantCount < 0 ||
    participantCount > 0x7fff_ffff ||
    typeof digest !== 'string' ||
    !/^[0-9a-f]{64}$/.test(digest) ||
    typeof descriptor.meshName !== 'string' ||
    typeof descriptor.routingIdHex !== 'string' ||
    typeof owner.ownerId !== 'string'
  ) {
    throw new TypeError('Location Store aggregate record is invalid.');
  }
  const record: AggregateRecord = {
    state,
    aggregateId: fence.aggregateId.value,
    aggregateGeneration: fence.aggregateGeneration,
    participantCount,
    inventoryDigestSha256: digest,
    targetDescriptor: {
      meshName: descriptor.meshName,
      rid: decodeRoutingId(descriptor.routingIdHex, descriptor.routingIdHex)
    },
    targetDescriptorLifecycleGeneration: generation(value.targetDescriptorLifecycleGeneration),
    targetOwner: {
      ownerId: owner.ownerId,
      leaseGeneration: generation(owner.ownerLeaseGeneration)
    },
    capacity: {
      actors: Number(capacity.actors),
      spots: Number(capacity.spots),
      spotType: capacity.spotType === null ? undefined : decodeAuthoritySpotType(capacity.spotType)
    }
  };
  const counts = [
    record.capacity.actors,
    record.capacity.spots,
    record.capacity.spotType?.count ?? 0
  ];
  if (
    counts.some((count) => !Number.isInteger(count) || count < 0 || count > 0x7fff_ffff) ||
    !encodeAggregateRecord(record).equals(bytes)
  ) {
    throw new TypeError('Location Store aggregate record is not canonical.');
  }
  return record;
}

function sameAggregateMarkerEntry(
  marker: AggregateParticipantFenceRecord | undefined,
  fence: ZLinkAggregateFence,
  index: number,
  entry: {
    readonly expectedStoreVersion: string;
    readonly ownerTransition: 'preserve' | 'newOwner';
    readonly authorityPayloadSha256: string;
    readonly membershipMutationSha256: string;
  }
): boolean {
  return (
    marker !== undefined &&
    marker.aggregateId === fence.aggregateId.value &&
    marker.aggregateGeneration === fence.aggregateGeneration &&
    marker.index === index &&
    marker.expectedStoreVersion === entry.expectedStoreVersion &&
    marker.ownerTransition === entry.ownerTransition &&
    marker.authorityPayloadSha256 === entry.authorityPayloadSha256 &&
    marker.membershipMutationSha256 === entry.membershipMutationSha256
  );
}

function aggregateTarget(
  request: ZLinkAggregatePrepareRequest
): ZLinkObjectCommitRequest['target'] {
  return {
    meshName: request.targetDescriptor.meshName,
    nodeRid: request.targetDescriptor.rid,
    nodeLifecycleGeneration: request.targetDescriptorLifecycleGeneration,
    owner: { ...request.targetOwner }
  };
}

function addCapacityVector(
  left: ZLinkCapacityVector,
  right: ZLinkCapacityVector
): ZLinkCapacityVector {
  let spotType = left.spotType;
  if (right.spotType !== undefined) {
    if (
      spotType !== undefined &&
      (spotType.objectKind !== right.spotType.objectKind ||
        spotType.stableType !== right.spotType.stableType)
    ) {
      throw new TypeError('Aggregate capacity contains more than one Spot type.');
    }
    spotType = {
      ...right.spotType,
      count: (spotType?.count ?? 0) + right.spotType.count
    };
  }
  return {
    actors: left.actors + right.actors,
    spots: left.spots + right.spots,
    ...(spotType === undefined ? {} : { spotType })
  };
}

/** An authority marker refers to an aggregate value that is missing or damaged. */
class UnresolvedAggregateValue extends Error {
  constructor(override readonly cause: unknown) {
    super('Aggregate value is unresolved.');
  }
}

// Logical key preimages (21-location-runtime.md#2.4). Values are joined with
// literal NUL bytes -- the same scheme the opaque record store hashes with
// SHA-256 to derive the Redis key -- so a runtime in one language can read a
// record another language wrote. Not used for framework-internal-only rows
// (aggregate/capacity/spot/actor/route), which stay on the legacy PREFIX
// scheme since they aren't part of the public opaque contract.
function ownerKey(ownerId: string) {
  return storeKey(opaqueRecordPreimage('owner-lease', requireNoNul(ownerId, 'OwnerId')));
}

function authorityScanPrefix(prefix: string): string {
  switch (prefix) {
    case '':
      return AUTHORITY_PREIMAGE_PREFIX;
    case 'zla1:a:':
      return `${AUTHORITY_PREIMAGE_PREFIX}actor\0`;
    case 'zla1:s:':
      return `${AUTHORITY_PREIMAGE_PREFIX}spot\0`;
    default:
      throw new TypeError(`unsupported authority scan prefix: ${prefix}`);
  }
}

function authorityGenerationKeys(
  authority: ZLinkAuthorityKey,
  counters: readonly AuthorityCounter[]
) {
  const { kind, globalId } = decodeAuthorityKey(authority);
  const identity = `${kind === 'actor' ? 'actor' : 'spot'}\0${globalId}`;
  return counters.map((counter) => storeKey(`zlink:v12:${counter}\0${identity}`));
}

function authorityKey(value: string) {
  return storeKey(authorityPreimage(value));
}

function authorityPreimage(value: string): string {
  const decoded = decodeAuthorityKey({ value } as ZLinkAuthorityKey);
  // §2.3: Entry|User|Instance Spot kinds share one segment ("spot") -- one
  // Id has exactly one authority row regardless of spot kind.
  const segment = decoded.kind === 'actor' ? 'actor' : 'spot';
  return opaqueRecordPreimage('authority', segment, requireNoNul(decoded.globalId, 'Authority Id'));
}

function tryDecodeScannedAuthorityKey(key: ZLinkStoreKey): ZLinkAuthorityKey | undefined {
  const parts = key.value.split('\0', 4);
  const [namespace, segment, globalId] = parts;
  try {
    if (
      parts.length !== 3 ||
      namespace !== 'authority' ||
      (segment !== 'actor' && segment !== 'spot')
    ) {
      throw new TypeError('Authority logical key preimage is malformed.');
    }
    return encodeAuthorityKey(segment === 'actor' ? 'actor' : 'user_spot', globalId);
  } catch (error) {
    if (!(error instanceof TypeError || error instanceof RangeError)) throw error;
    unreadableAuthorityRecord(key, error);
    return undefined;
  }
}

function requireNoNul(value: string, name: string): string {
  if (value.includes('\0')) {
    throw new TypeError(`${name} must not contain a NUL byte.`);
  }
  return value;
}

function aggregateId(value: string): ZLinkAggregateId {
  return { value } as ZLinkAggregateId;
}

function aggregateFence(id: ZLinkAggregateId, generation: bigint): ZLinkAggregateFence {
  return { aggregateId: id, aggregateGeneration: generation };
}

// Opaque record key (spec 01-location-runtime §3.4 preimage `creation-request\0{reservationId}`).
function creationRequestKey(reservationId: string): ZLinkStoreKey {
  return storeKey(
    opaqueRecordPreimage('creation-request', requireNoNul(reservationId, 'reservationId'))
  );
}

function creationTerminalKey(operation: ZLinkCreationOperationIdentity) {
  validateCreationOperation(operation);
  return storeKey(creationTerminalPreimage(operation));
}

function meshPrefix(meshName: string): string {
  return `${opaqueRecordPreimage('mesh-node', requireNoNul(meshName, 'MeshName'))}\0`;
}

function meshKey(meshName: string, nodeRid: RoutingId) {
  return storeKey(
    opaqueRecordPreimage(
      'mesh-node',
      requireNoNul(meshName, 'MeshName'),
      routingIdHexSegment(nodeRid)
    )
  );
}

function clientServerPrefix(channelName: string): string {
  return `${opaqueRecordPreimage('client-server', requireNoNul(channelName, 'ChannelName'))}\0`;
}

function clientServerKey(channelName: string, serverRid: RoutingId) {
  return storeKey(
    opaqueRecordPreimage(
      'client-server',
      requireNoNul(channelName, 'ChannelName'),
      routingIdHexSegment(serverRid)
    )
  );
}

function fanoutPrefix(channelName: string): string {
  return `${opaqueRecordPreimage('fanout-publisher', requireNoNul(channelName, 'ChannelName'))}\0`;
}

function fanoutKey(channelName: string, publisherRid: RoutingId) {
  return storeKey(
    opaqueRecordPreimage(
      'fanout-publisher',
      requireNoNul(channelName, 'ChannelName'),
      routingIdHexSegment(publisherRid)
    )
  );
}

function spotKey(meshName: string, spotId: string) {
  return storeKey(`${PREFIX}spot:${encodeURIComponent(meshName)}:${encodeURIComponent(spotId)}`);
}

function actorKey(meshName: string, actorId: string) {
  return storeKey(`${PREFIX}actor:${encodeURIComponent(meshName)}:${encodeURIComponent(actorId)}`);
}

function routeKey(routeKind: string, value: string) {
  return storeKey(`${PREFIX}route:${encodeURIComponent(routeKind)}:${encodeURIComponent(value)}`);
}

function encodeText(value: string): Uint8Array {
  return Buffer.from(value, 'utf8');
}

function decodeText(value: Uint8Array): string {
  return Buffer.from(value).toString('utf8');
}

/** Counter rows are bare, canonical decimal next-to-issue values. */
function counterNextValue(counter: ZLinkStoreReadResult): bigint {
  if (counter.kind === 'missing') return 1n;
  const value = readStoreCounter(counter.value.bytes);
  if (value === undefined || value === 0n) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'Location Store generation counter is outside its canonical range.'
    );
  }
  return value;
}

function encodeJson<T>(value: T): Uint8Array {
  return Buffer.from(
    JSON.stringify(value, (key, candidate) => {
      if (typeof candidate === 'bigint') return { $bigint: candidate.toString() };
      if (candidate instanceof Uint8Array) {
        return { $bytes: Buffer.from(candidate).toString('base64') };
      }
      if (
        key === 'spotTypes' &&
        candidate !== null &&
        typeof candidate === 'object' &&
        !Array.isArray(candidate)
      ) {
        return Object.fromEntries(
          Object.entries(candidate as Record<string, unknown>).sort(([left], [right]) =>
            compareUtf16Ordinal(left, right)
          )
        );
      }
      return candidate;
    }),
    'utf8'
  );
}

function compareUtf16Ordinal(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function decodeJson<T>(value: Uint8Array): T {
  return JSON.parse(decodeText(value), (_key, candidate) => {
    if (
      candidate !== null &&
      typeof candidate === 'object' &&
      Object.keys(candidate).length === 1 &&
      typeof candidate.$bigint === 'string'
    ) {
      return BigInt(candidate.$bigint);
    }
    if (
      candidate !== null &&
      typeof candidate === 'object' &&
      Object.keys(candidate).length === 1 &&
      typeof candidate.$bytes === 'string'
    ) {
      return Buffer.from(candidate.$bytes, 'base64');
    }
    return candidate;
  }) as T;
}

function requireRecordVersion(value: unknown, kind: string): void {
  if (
    value === null ||
    typeof value !== 'object' ||
    (value as { recordVersion?: unknown }).recordVersion !== LOCATION_RECORD_VERSION
  ) {
    throw new Error(`Location Store ${kind} record has an unrecognized recordVersion.`);
  }
}

function requireOwnerLeaseExpiry(value: ZLinkStoreValue): Date {
  if (value.expiresAt === undefined)
    throw new Error('Location Store owner lease record is invalid.');
  return value.expiresAt;
}

function decodeOwnerRecord(bytes: Uint8Array): OwnerRecord {
  const record = decodeJson<OwnerRecord>(bytes);
  requireRecordVersion(record, 'owner lease');
  return record;
}

function encodeOwnerRecord(ownerId: string, leaseGeneration: bigint): Uint8Array {
  return encodeJson<OwnerRecord>({
    recordVersion: LOCATION_RECORD_VERSION,
    ownerId,
    leaseGeneration: leaseGeneration.toString()
  });
}

function encodeCanonicalDescriptorRecord<T extends OwnedDescriptor>(descriptor: T): Uint8Array {
  return Buffer.from(
    JSON.stringify({
      recordVersion: LOCATION_RECORD_VERSION,
      ownerId: descriptor.ownerId,
      leaseGeneration: descriptor.leaseGeneration.toString(),
      descriptorRevision: descriptor.descriptorRevision.toString(),
      descriptor: canonicalDescriptor(descriptor)
    } satisfies CanonicalDescriptorRecord<unknown>),
    'utf8'
  );
}

function decodeCanonicalDescriptorRecord<T extends OwnedDescriptor>(
  bytes: Uint8Array
): CanonicalDescriptorRecord<T> {
  const record = JSON.parse(decodeText(bytes)) as CanonicalDescriptorRecord<unknown>;
  requireRecordVersion(record, 'descriptor');
  return record as CanonicalDescriptorRecord<T>;
}

function canonicalDescriptor(descriptor: OwnedDescriptor): Record<string, unknown> {
  if ('rid' in descriptor) return canonicalMeshDescriptor(descriptor);
  if ('serverRid' in descriptor)
    return {
      channelName: descriptor.channelName,
      serverRoutingIdHex: encodeRoutingIdStorageHex(descriptor.serverRid),
      lifecycleGeneration: descriptor.lifecycleGeneration.toString(),
      descriptorRevision: descriptor.descriptorRevision.toString(),
      endpoint: descriptor.endpoint,
      weight: descriptor.weight,
      state: canonicalRuntimeState(descriptor.state),
      securityIdentity: descriptor.securityIdentity,
      ownerId: descriptor.ownerId,
      leaseGeneration: descriptor.leaseGeneration.toString(),
      updatedAtEpochMs: descriptor.updatedAt.getTime().toString()
    };
  const publisher = descriptor as ZLinkFanoutPublisherDescriptor;
  return {
    channelName: publisher.channelName,
    publisherRoutingIdHex: encodeRoutingIdStorageHex(publisher.publisherRid),
    lifecycleGeneration: publisher.lifecycleGeneration.toString(),
    descriptorRevision: publisher.descriptorRevision.toString(),
    endpoint: publisher.endpoint,
    state: canonicalRuntimeState(publisher.state),
    securityIdentity: publisher.securityIdentity,
    ownerId: publisher.ownerId,
    leaseGeneration: publisher.leaseGeneration.toString(),
    updatedAtEpochMs: publisher.updatedAt.getTime().toString()
  };
}

function canonicalMeshDescriptor(descriptor: ZLinkMeshNodeDescriptor): Record<string, unknown> {
  return {
    meshName: descriptor.meshName,
    routingIdHex: encodeRoutingIdStorageHex(descriptor.rid),
    lifecycleGeneration: descriptor.lifecycleGeneration.toString(),
    descriptorRevision: descriptor.descriptorRevision.toString(),
    endpoint: descriptor.endpoint,
    entrySpotId: descriptor.entrySpotId ?? null,
    channelWeights: descriptor.channelWeights,
    applicationVersion: descriptor.applicationVersion.toString(),
    objectCapabilities: descriptor.objectCapabilities.map((capability) => ({
      ...capability,
      objectKind: canonicalObjectKind(capability.objectKind),
      policy: capability.policy === 'disabled' ? 'disabled' : capability.policy
    })),
    objectRole: descriptor.objectRole,
    placementWeight: descriptor.placementWeight,
    capacity: {
      actors: descriptor.populationCapacity.actors,
      spots: descriptor.populationCapacity.spots,
      spotTypes: descriptor.populationCapacity.spotTypes.map((capacity) => ({
        ...capacity,
        objectKind: canonicalObjectKind(capacity.objectKind)
      }))
    },
    activationConcurrency: descriptor.activationConcurrency,
    maintenanceWave: descriptor.maintenanceWave ?? null,
    state: canonicalRuntimeState(descriptor.state),
    securityIdentity: descriptor.securityIdentity,
    ownerId: descriptor.ownerId,
    leaseGeneration: descriptor.leaseGeneration.toString(),
    updatedAtEpochMs: descriptor.updatedAt.getTime().toString()
  };
}

function reviveCanonicalCapacity(
  value: Record<string, unknown>
): ZLinkMeshNodeDescriptor['populationCapacity'] {
  return {
    actors: value.actors as ZLinkMeshNodeDescriptor['populationCapacity']['actors'],
    spots: value.spots as ZLinkMeshNodeDescriptor['populationCapacity']['spots'],
    spotTypes: (value.spotTypes as readonly Record<string, unknown>[]).map((capacity) => ({
      ...capacity,
      objectKind: runtimeSpotObjectKind(String(capacity.objectKind))
    })) as unknown as ZLinkMeshNodeDescriptor['populationCapacity']['spotTypes']
  };
}

function reviveCanonicalCapabilities(
  value: unknown
): ZLinkMeshNodeDescriptor['objectCapabilities'] {
  return (value as readonly Record<string, unknown>[]).map((capability) => ({
    ...capability,
    objectKind: runtimeObjectKind(String(capability.objectKind))
  })) as unknown as ZLinkMeshNodeDescriptor['objectCapabilities'];
}

function canonicalObjectKind(kind: 'actor' | 'user_spot' | 'instance_spot'): string {
  return kind === 'user_spot' ? 'userSpot' : kind === 'instance_spot' ? 'instanceSpot' : 'actor';
}

function runtimeObjectKind(kind: string): 'actor' | 'user_spot' | 'instance_spot' {
  if (kind === 'actor') return 'actor';
  if (kind === 'userSpot') return 'user_spot';
  if (kind === 'instanceSpot') return 'instance_spot';
  throw new TypeError(`Location Store descriptor has invalid objectKind '${kind}'.`);
}

function runtimeSpotObjectKind(kind: string): 'user_spot' | 'instance_spot' {
  const result = runtimeObjectKind(kind);
  if (result === 'actor')
    throw new TypeError('Location Store spot capacity cannot have actor objectKind.');
  return result;
}

function canonicalRuntimeState(state: ZLinkFrameworkRuntimeState): string {
  return (
    ['preparing', 'serving', 'relocating', 'relocated', 'draining', 'stopped', 'error'][state] ??
    (() => {
      throw new TypeError(`Location Store descriptor has invalid state '${state}'.`);
    })()
  );
}

function runtimeState(state: string): ZLinkFrameworkRuntimeState {
  const index = [
    'preparing',
    'serving',
    'relocating',
    'relocated',
    'draining',
    'stopped',
    'error'
  ].indexOf(state);
  if (index < 0) throw new TypeError(`Location Store descriptor has invalid state '${state}'.`);
  return index as ZLinkFrameworkRuntimeState;
}

function isAuthorityDataLost(error: unknown): error is ZLinkFrameworkException {
  return (
    error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost
  );
}

function unreadableAuthorityRecord(key: ZLinkStoreKey, cause: unknown): ZLinkFrameworkException {
  const [, kind, id] = key.value.split('\0', 3);
  const message = `Location Store ${kind} authority '${id}' is unreadable at ${JSON.stringify(key.value)}.`;
  logDiagnostic(undefined, 'error', 'location', 'authority_data_lost', {
    message,
    detail: { objectKind: kind, objectId: id, storeKey: key.value },
    error: cause
  });
  return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DataLost, message, cause);
}

function parseAuthorityRecord(bytes: Uint8Array): AuthorityRecord {
  const record = parseAuthorityEnvelope(bytes);
  const {
    payload,
    allocation: { objectKind }
  } = record.snapshot;
  const application = serviceRelocationAuthorityApplicationPayload(payload);
  const validPayload =
    objectKind === 'actor'
      ? decodeActorAuthorityPayload(application) !== undefined
      : decodeSpotAuthority(application)?.kind === objectKind;
  if (!validPayload) {
    throw new TypeError('Location Store authority payload is invalid.');
  }
  return record;
}

// §3.5 allows only independently validated JSON fields to qualify capacity release.
function parseAuthorityEnvelope(
  bytes: Uint8Array,
  intent: 'read' | 'cleanup' = 'read'
): AuthorityRecord {
  const value = jsonObject(JSON.parse(AUTHORITY_JSON_DECODER.decode(bytes)));
  requireRecordVersion(value, 'authority');
  if ('aggregateFence' in value || 'aggregateParticipantIndex' in value) {
    throw new TypeError('Location Store authority uses an obsolete aggregate marker.');
  }
  const aggregate =
    value.aggregate === undefined ? undefined : decodeAuthorityAggregate(value.aggregate);
  const allocation = jsonObject(value.allocation);
  const descriptor = jsonObject(allocation.descriptor);
  const capacity = jsonObject(allocation.capacity);
  const pending = value.pendingCreation === null ? null : jsonObject(value.pendingCreation);
  const state = allocation.state;
  if (state !== 'active' && state !== 'reserved') {
    throw new TypeError('Location Store authority allocation state is invalid.');
  }
  const objectKind = runtimePlacementObjectKind(
    authorityRecordText(allocation.objectKind, 'objectKind')
  );
  let pendingCreation: StoredAuthoritySnapshot['pendingCreation'];
  if (pending !== null) {
    const reservationId = authorityRecordText(pending.reservationId, 'reservationId');
    // §3.4: pendingCreation carries only reservationId for Actor, User Spot, and Instance Spot.
    if (intent === 'read' && Object.keys(pending).length !== 1) {
      throw new TypeError('Location Store pendingCreation must contain only reservationId.');
    }
    pendingCreation = { reservationId };
  }
  const routingIdHex = authorityRecordText(descriptor.routingIdHex, 'routingIdHex');
  const payloadBase64 = authorityRecordText(value.payload, 'payload');
  const payload = Buffer.from(payloadBase64, 'base64');
  if (payload.toString('base64') !== payloadBase64) {
    throw new TypeError('Location Store authority payload is not canonical base64.');
  }
  return {
    terminal: value.terminal as AuthorityRecord['terminal'],
    aggregate: aggregate?.marker,
    visibleStoreVersion:
      value.visibleStoreVersion === undefined
        ? undefined
        : authorityRecordText(value.visibleStoreVersion, 'visibleStoreVersion'),
    snapshot: {
      ...(aggregate?.relocation === undefined ? {} : { relocation: aggregate.relocation }),
      payload,
      objectGeneration: generation(authorityRecordText(value.objectGeneration, 'objectGeneration')),
      authorityOwnerGeneration: generation(
        authorityRecordText(value.authorityOwnerGeneration, 'authorityOwnerGeneration')
      ),
      ownerId: authorityRecordText(value.ownerId, 'ownerId'),
      ownerLeaseGeneration: generation(
        authorityRecordText(value.ownerLeaseGeneration, 'ownerLeaseGeneration')
      ),
      allocation: {
        state,
        objectKind,
        stableType: authorityRecordText(allocation.stableType, 'stableType'),
        descriptor: {
          meshName: authorityRecordText(descriptor.meshName, 'meshName'),
          rid: decodeRoutingId(routingIdHex, routingIdHex)
        },
        descriptorLifecycleGeneration: generation(
          authorityRecordText(
            allocation.descriptorLifecycleGeneration,
            'descriptorLifecycleGeneration'
          )
        ),
        capacity: {
          actors: authorityRecordCount(capacity.actors, 'actors'),
          spots: authorityRecordCount(capacity.spots, 'spots'),
          spotType:
            capacity.spotType === null ? undefined : decodeAuthoritySpotType(capacity.spotType)
        }
      },
      pendingCreation
    }
  };
}

function authorityRecordText(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError(`Location Store authority ${field} must be a nonempty string.`);
  }
  return value;
}

function authorityRecordCount(value: unknown, field: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`Location Store authority ${field} must be a nonnegative integer.`);
  }
  return value;
}

function runtimePlacementObjectKind(kind: string): ZLinkPlacementAllocation['objectKind'] {
  switch (kind) {
    case 'actor':
      return 'actor';
    case 'userSpot':
      return 'user_spot';
    case 'instanceSpot':
      return 'instance_spot';
    default:
      throw new Error(
        `Location Store authority record has an invalid allocation objectKind '${kind}'.`
      );
  }
}

function decodeAuthoritySpotType(value: unknown): ZLinkCapacityVector['spotType'] {
  const spotType = jsonObject(value);
  return {
    objectKind: runtimeSpotPlacementObjectKind(String(spotType.objectKind)),
    stableType: authorityRecordText(spotType.stableType, 'capacity.spotType.stableType'),
    count: authorityRecordCount(spotType.count, 'capacity.spotType.count')
  };
}

function runtimeSpotPlacementObjectKind(
  kind: string
): Exclude<ZLinkPlacementAllocation['objectKind'], 'actor'> {
  const objectKind = runtimePlacementObjectKind(kind);
  if (objectKind === 'actor') {
    throw new Error('Location Store authority capacity spotType cannot be an actor.');
  }
  return objectKind;
}

function createTerminalRecord(
  request: ZLinkObjectCreationCompleteRequest,
  now: Date
): ZLinkCreationTerminalRecord {
  const publication = request.completion.terminal;
  validateCreationOperation(publication.operation);
  if (publication.terminalEnvelope.byteLength > CREATION_TERMINAL_ENVELOPE_MAX_BYTES) {
    throw new RangeError(
      `Creation terminal envelope must not exceed ${CREATION_TERMINAL_ENVELOPE_MAX_BYTES / (1024 * 1024)} MiB.`
    );
  }
  const deadlineMs = publication.operationDeadline.getTime();
  const expiresAtMs = deadlineMs + CREATION_TERMINAL_RETENTION_MS;
  if (!Number.isSafeInteger(deadlineMs) || !Number.isSafeInteger(expiresAtMs)) {
    throw new RangeError(
      'Creation terminal expiry must be the live operation deadline plus five minutes.'
    );
  }
  return {
    operation: {
      sourceNodeRid: publication.operation.sourceNodeRid,
      sourceNodeGeneration: publication.operation.sourceNodeGeneration,
      operationId: { ...publication.operation.operationId }
    },
    terminalEnvelope: Buffer.from(publication.terminalEnvelope),
    expiresAt: new Date(expiresAtMs),
    storeNow: new Date(now)
  };
}

function retainedCreationTerminal(
  operation: ZLinkCreationOperationIdentity,
  terminalEnvelope: Uint8Array,
  expiresAt: Date | undefined,
  storeNow: Date
): ZLinkCreationTerminalRecord {
  if (expiresAt === undefined) {
    throw new Error('Retained creation terminal is missing its expiration.');
  }
  return {
    operation: {
      sourceNodeRid: operation.sourceNodeRid,
      sourceNodeGeneration: operation.sourceNodeGeneration,
      operationId: { ...operation.operationId }
    },
    terminalEnvelope: Buffer.from(terminalEnvelope),
    expiresAt: new Date(expiresAt),
    storeNow: new Date(storeNow)
  };
}

function validateCreationOperation(operation: ZLinkCreationOperationIdentity): void {
  const sourceRid = String(operation.sourceNodeRid);
  const sourceRidBytes = Buffer.byteLength(sourceRid, 'utf8');
  if (
    sourceRidBytes < 1 ||
    sourceRidBytes > ZLINK_MAX_ROUTING_ID_BYTES ||
    sourceRid.includes('\0')
  ) {
    throw new TypeError(
      `Creation terminal source node RID must contain 1..${ZLINK_MAX_ROUTING_ID_BYTES} UTF-8 bytes without NUL.`
    );
  }
  if (
    operation.sourceNodeGeneration < 1n ||
    operation.sourceNodeGeneration > MAX_U64 ||
    operation.operationId.high < 0n ||
    operation.operationId.high > MAX_U64 ||
    operation.operationId.low < 0n ||
    operation.operationId.low > MAX_U64 ||
    (operation.operationId.high === 0n && operation.operationId.low === 0n)
  ) {
    throw new RangeError('Creation terminal source generation and operation ID are invalid.');
  }
}

function requireText(value: string, name: string): string {
  if (value.length === 0 || value.includes('\0')) {
    throw new TypeError(`${name} must be non-empty text without NUL.`);
  }
  return value;
}

function authoritySnapshot(
  snapshot: StoredAuthoritySnapshot,
  storeVersion: ZLinkStoreVersion,
  storeNow: Date
): ZLinkAuthoritySnapshot {
  return {
    kind: 'snapshot',
    ...snapshot,
    payload: Buffer.from(snapshot.payload),
    pendingCreation:
      snapshot.pendingCreation === undefined
        ? undefined
        : clonePendingCreation(snapshot.pendingCreation),
    storeVersion: { value: storeVersion.value } as ZLinkAuthorityStoreVersion,
    storeNow
  };
}

function liveTargetDescriptor(
  descriptorRead: ZLinkStoreReadResult,
  leaseRead: ZLinkStoreReadResult,
  target: {
    readonly meshName: string;
    readonly nodeRid: unknown;
    readonly nodeLifecycleGeneration: bigint;
    readonly owner: ZLinkLocationOwnerToken;
    readonly generationTransition?: 'preserve';
  }
): ZLinkMeshNodeDescriptor | undefined {
  if (leaseRead.kind === 'missing') return undefined;
  const leaseExpiresAt = requireOwnerLeaseExpiry(leaseRead.value);
  if (descriptorRead.kind === 'missing') return undefined;
  const descriptor = reviveMeshDescriptor(
    decodeCanonicalDescriptorRecord<ZLinkMeshNodeDescriptor>(descriptorRead.value.bytes).descriptor
  );
  const lease = decodeOwnerRecord(leaseRead.value.bytes);
  return descriptor.meshName === target.meshName &&
    routingIdsEqual(descriptor.rid, toBackendRoutingId(target.nodeRid)) &&
    descriptor.lifecycleGeneration === target.nodeLifecycleGeneration &&
    descriptor.ownerId === target.owner.ownerId &&
    (target.generationTransition === 'preserve' ||
      descriptor.leaseGeneration === target.owner.leaseGeneration) &&
    descriptor.objectRole === ZLinkObjectRole.Server &&
    lease.ownerId === target.owner.ownerId &&
    BigInt(lease.leaseGeneration) === target.owner.leaseGeneration &&
    leaseExpiresAt.getTime() > leaseRead.value.storeNow.getTime()
    ? descriptor
    : undefined;
}

function versionCondition(key: ZLinkStoreKey, read: ZLinkStoreReadResult): ZLinkStoreCondition {
  if (read.kind === 'missing') {
    throw new Error(`Required provider row '${key}' is missing.`);
  }
  return { kind: 'version', key, expected: read.value.version };
}

function leaseValueCondition(
  key: ZLinkStoreKey,
  owner: ZLinkLocationOwnerToken
): Extract<ZLinkStoreCondition, { kind: 'value' }> {
  return { kind: 'value', key, expected: encodeOwnerRecord(owner.ownerId, owner.leaseGeneration) };
}

function cloneCapacity(value: ZLinkCapacityVector): ZLinkCapacityVector {
  return {
    actors: value.actors,
    spots: value.spots,
    spotType: value.spotType === undefined ? undefined : { ...value.spotType }
  };
}

function sameCreationTarget(
  snapshot: StoredAuthoritySnapshot,
  target: ZLinkObjectCommitRequest['target']
): boolean {
  return (
    snapshot.allocation.descriptor.meshName === target.meshName &&
    routingIdsEqual(snapshot.allocation.descriptor.rid, target.nodeRid) &&
    snapshot.allocation.descriptorLifecycleGeneration === target.nodeLifecycleGeneration &&
    snapshot.ownerId === target.owner.ownerId &&
    snapshot.ownerLeaseGeneration === target.owner.leaseGeneration
  );
}

const relocationAuthorityCodec = new ServiceRelocationAuthorityPayloadCodec();

function hasRelocationAuthority(payload: Uint8Array): boolean {
  return relocationAuthorityCodec.read(payload) !== undefined;
}

function sameLiveOwner(lease: ZLinkStoreReadResult, snapshot: StoredAuthoritySnapshot): boolean {
  if (lease.kind === 'missing') return false;
  return matchesLiveOwnerLease(lease, snapshot.ownerId, snapshot.ownerLeaseGeneration);
}

function sameLiveLease(lease: ZLinkStoreReadResult, owner: ZLinkLocationOwnerToken): boolean {
  return (
    lease.kind === 'found' && matchesLiveOwnerLease(lease, owner.ownerId, owner.leaseGeneration)
  );
}

function readStoreNow(read: ZLinkStoreReadResult): Date {
  return read.kind === 'found' ? read.value.storeNow : read.storeNow;
}

function matchesLiveOwnerLease(
  lease: Extract<ZLinkStoreReadResult, { kind: 'found' }>,
  ownerId: string,
  leaseGeneration: bigint
): boolean {
  if (requireOwnerLeaseExpiry(lease.value).getTime() <= lease.value.storeNow.getTime()) {
    return false;
  }
  const owner = decodeOwnerRecord(lease.value.bytes);
  return owner.ownerId === ownerId && BigInt(owner.leaseGeneration) === leaseGeneration;
}

function sameDescriptorPredecessor(
  expected: ZLinkStoreReadResult,
  current: ZLinkStoreReadResult
): boolean {
  if (expected.kind === 'missing' || current.kind === 'missing') {
    return expected.kind === current.kind;
  }
  return Buffer.from(expected.value.bytes).equals(Buffer.from(current.value.bytes));
}

function liveOwnerLeaseGeneration(lease: ZLinkStoreReadResult): bigint | undefined {
  if (lease.kind === 'missing') return undefined;
  if (requireOwnerLeaseExpiry(lease.value).getTime() <= lease.value.storeNow.getTime()) {
    return undefined;
  }
  return BigInt(decodeOwnerRecord(lease.value.bytes).leaseGeneration);
}

function canTakeOverStoredLocation(
  intent: ZLinkMeshNodeWriteIntent,
  currentOwnerId: string,
  currentLeaseGeneration: bigint,
  nextOwnerId: string,
  nextLeaseGeneration: bigint,
  liveLeaseGeneration: bigint | undefined,
  sameExecution = false
): boolean {
  if (intent === ZLinkLocationWriteIntent.Takeover) {
    // Takeover is an explicit handoff operation. The provider CAS still
    // fences concurrent stale writes while the next owner lease is checked.
    return true;
  }
  const recovery = intent === ZLinkInternalMeshNodeWriteIntent.RecoveryClaim;
  if (
    intent !== ZLinkLocationWriteIntent.NewClaim &&
    intent !== ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim &&
    !recovery
  ) {
    return false;
  }
  // Same node execution republishing under a new OwnerId after Store replacement (§5.1).
  if (sameExecution) return true;
  // Recovery replaces only this owner's row from an earlier lease generation.
  if (liveLeaseGeneration === undefined) return !recovery;
  return (
    currentOwnerId === nextOwnerId &&
    currentLeaseGeneration !== nextLeaseGeneration &&
    liveLeaseGeneration === nextLeaseGeneration
  );
}

function reviveMeshDescriptor(descriptor: ZLinkMeshNodeDescriptor): ZLinkMeshNodeDescriptor {
  const value = descriptor as unknown as Record<string, unknown>;
  if ('routingIdHex' in value) {
    const capacity = value.capacity as Record<string, unknown>;
    return {
      meshName: String(value.meshName),
      rid: decodeRoutingId(String(value.routingIdHex), value.routingIdHex),
      lifecycleGeneration: BigInt(String(value.lifecycleGeneration)),
      descriptorRevision: BigInt(String(value.descriptorRevision)),
      endpoint: String(value.endpoint),
      objectRole: value.objectRole as ZLinkObjectRole,
      entrySpotId:
        value.entrySpotId === null ? undefined : (value.entrySpotId as string | undefined),
      placementWeight: Number(value.placementWeight),
      populationCapacity: reviveCanonicalCapacity(capacity),
      activationConcurrency:
        value.activationConcurrency as ZLinkMeshNodeDescriptor['activationConcurrency'],
      channelWeights: value.channelWeights as Readonly<Record<string, number>>,
      applicationVersion: BigInt(String(value.applicationVersion)),
      spotTypes: [],
      objectCapabilities: reviveCanonicalCapabilities(value.objectCapabilities),
      maintenanceWave:
        value.maintenanceWave === null ? undefined : (value.maintenanceWave as string | undefined),
      state: runtimeState(String(value.state)),
      securityIdentity: String(value.securityIdentity),
      ownerId: String(value.ownerId),
      leaseGeneration: BigInt(String(value.leaseGeneration)),
      updatedAt: new Date(Number(value.updatedAtEpochMs))
    };
  }
  return {
    ...descriptor,
    rid: descriptor.rid,
    updatedAt:
      descriptor.updatedAt instanceof Date ? descriptor.updatedAt : new Date(descriptor.updatedAt)
  };
}

function reviveClientServerDescriptor(
  descriptor: ZLinkClientServerServerDescriptor
): ZLinkClientServerServerDescriptor {
  const value = descriptor as unknown as Record<string, unknown>;
  if ('serverRoutingIdHex' in value) {
    return {
      channelName: String(value.channelName),
      serverRid: decodeRoutingId(String(value.serverRoutingIdHex), value.serverRoutingIdHex),
      lifecycleGeneration: BigInt(String(value.lifecycleGeneration)),
      descriptorRevision: BigInt(String(value.descriptorRevision)),
      endpoint: String(value.endpoint),
      weight: Number(value.weight),
      state: runtimeState(String(value.state)),
      securityIdentity: String(value.securityIdentity),
      ownerId: String(value.ownerId),
      leaseGeneration: BigInt(String(value.leaseGeneration)),
      updatedAt: new Date(Number(value.updatedAtEpochMs))
    };
  }
  return {
    ...descriptor,
    serverRid: descriptor.serverRid,
    updatedAt: reviveDate(descriptor.updatedAt)
  };
}

function reviveFanoutDescriptor(
  descriptor: ZLinkFanoutPublisherDescriptor
): ZLinkFanoutPublisherDescriptor {
  const value = descriptor as unknown as Record<string, unknown>;
  if ('publisherRoutingIdHex' in value) {
    return {
      channelName: String(value.channelName),
      publisherRid: decodeRoutingId(
        String(value.publisherRoutingIdHex),
        value.publisherRoutingIdHex
      ),
      lifecycleGeneration: BigInt(String(value.lifecycleGeneration)),
      descriptorRevision: BigInt(String(value.descriptorRevision)),
      endpoint: String(value.endpoint),
      state: runtimeState(String(value.state)),
      securityIdentity: String(value.securityIdentity),
      ownerId: String(value.ownerId),
      leaseGeneration: BigInt(String(value.leaseGeneration)),
      updatedAt: new Date(Number(value.updatedAtEpochMs))
    };
  }
  return {
    ...descriptor,
    publisherRid: descriptor.publisherRid,
    updatedAt: reviveDate(descriptor.updatedAt)
  };
}

function reviveDate(value: Date): Date {
  return value instanceof Date ? value : new Date(value);
}

function normalizeSpot(value: ZLinkSpotLocation): ZLinkSpotLocation {
  return {
    ...value,
    spotId: String(value.spotId),
    ownerNodeRid: String(value.ownerNodeRid),
    updatedAt: reviveDate(value.updatedAt)
  };
}

function normalizeActor(value: ZLinkActorLocation): ZLinkActorLocation {
  return {
    ...value,
    actorRef: {
      ...value.actorRef,
      nodeRid: String(value.actorRef.nodeRid)
    },
    ownerNodeRid: String(value.ownerNodeRid),
    spotId: String(value.spotId),
    updatedAt: reviveDate(value.updatedAt)
  };
}

function normalizeRoute(value: ZLinkRouteLocation): ZLinkRouteLocation {
  return {
    ...value,
    ownerNodeRid: String(value.ownerNodeRid),
    value: Buffer.from(value.value),
    updatedAt: reviveDate(value.updatedAt)
  };
}

function matchesSpot(value: ZLinkSpotLocation, filter: ZLinkSpotLocationFilter): boolean {
  return (
    (filter.meshName === undefined || value.meshName === filter.meshName) &&
    (filter.spotType === undefined || value.spotType === filter.spotType) &&
    (filter.nodeRid === undefined || routingIdsEqual(value.ownerNodeRid, filter.nodeRid)) &&
    (filter.spotKind === undefined || value.spotKind === filter.spotKind)
  );
}

function matchesActor(value: ZLinkActorLocation, filter: ZLinkActorLocationFilter): boolean {
  return (
    (filter.actorType === undefined || value.actorType === filter.actorType) &&
    (filter.nodeRid === undefined || routingIdsEqual(value.ownerNodeRid, filter.nodeRid)) &&
    (filter.spotId === undefined || String(value.spotId) === String(filter.spotId)) &&
    (filter.locationKind === undefined || value.spotKind === filter.locationKind)
  );
}

function matchesRoute(value: ZLinkRouteLocation, filter: ZLinkRouteLocationFilter): boolean {
  return (
    (filter.routeKind === undefined || value.routeKind === filter.routeKind) &&
    (filter.ownerNodeRid === undefined ||
      routingIdsEqual(value.ownerNodeRid, filter.ownerNodeRid)) &&
    (filter.ownerId === undefined || value.ownerId === filter.ownerId)
  );
}

function locationOwnerGeneration(value: LeaseOwnedLocation): bigint {
  return value.leaseGeneration;
}

function sameMeshDescriptor(
  left: ZLinkMeshNodeDescriptor,
  right: ZLinkMeshNodeDescriptor
): boolean {
  return descriptorFingerprint(left, ['updatedAt']) === descriptorFingerprint(right, ['updatedAt']);
}

function sameClientServerDescriptor(
  left: ZLinkClientServerServerDescriptor,
  right: ZLinkClientServerServerDescriptor
): boolean {
  return descriptorFingerprint(left, ['updatedAt']) === descriptorFingerprint(right, ['updatedAt']);
}

function sameFanoutDescriptor(
  left: ZLinkFanoutPublisherDescriptor,
  right: ZLinkFanoutPublisherDescriptor
): boolean {
  return descriptorFingerprint(left, ['updatedAt']) === descriptorFingerprint(right, ['updatedAt']);
}

function canRenewMesh(current: ZLinkMeshNodeDescriptor, next: ZLinkMeshNodeDescriptor): boolean {
  return (
    current.ownerId === next.ownerId &&
    current.lifecycleGeneration === next.lifecycleGeneration &&
    current.leaseGeneration <= next.leaseGeneration &&
    next.descriptorRevision > current.descriptorRevision
  );
}

function canRenewClientServer(
  current: ZLinkClientServerServerDescriptor,
  next: ZLinkClientServerServerDescriptor
): boolean {
  return (
    sameOwnerGeneration(current, next) &&
    next.descriptorRevision > current.descriptorRevision &&
    descriptorFingerprint(current, ['descriptorRevision', 'weight', 'state', 'updatedAt']) ===
      descriptorFingerprint(next, ['descriptorRevision', 'weight', 'state', 'updatedAt'])
  );
}

function canRenewFanout(
  current: ZLinkFanoutPublisherDescriptor,
  next: ZLinkFanoutPublisherDescriptor
): boolean {
  return (
    sameOwnerGeneration(current, next) &&
    next.descriptorRevision > current.descriptorRevision &&
    descriptorFingerprint(current, ['descriptorRevision', 'state', 'updatedAt']) ===
      descriptorFingerprint(next, ['descriptorRevision', 'state', 'updatedAt'])
  );
}

function sameOwnerGeneration(left: OwnedDescriptor, right: OwnedDescriptor): boolean {
  return (
    left.ownerId === right.ownerId &&
    left.leaseGeneration === right.leaseGeneration &&
    left.lifecycleGeneration === right.lifecycleGeneration
  );
}

function descriptorFingerprint(descriptor: OwnedDescriptor, omitted: readonly string[]): string {
  // Descriptor rows are canonicalized through routing-id hex.  Comparing the
  // in-memory shape here would distinguish a binding RoutingId instance from
  // the equivalent ID revived from a canonical row, incorrectly rejecting a
  // legitimate renew as stale.
  const canonical = canonicalDescriptor(descriptor);
  for (const key of omitted) {
    delete canonical[key === 'updatedAt' ? 'updatedAtEpochMs' : key];
  }
  return Buffer.from(encodeJson(canonical)).toString('base64');
}

function validateClientServerDescriptor(descriptor: ZLinkClientServerServerDescriptor): void {
  validateDescriptorIdentity(
    [
      descriptor.channelName,
      String(descriptor.serverRid),
      descriptor.endpoint,
      descriptor.securityIdentity,
      descriptor.ownerId
    ],
    'ClientServer'
  );
  validateDescriptorGenerations(descriptor, 'ClientServer');
  if (!isValidPublicWeight(descriptor.weight)) {
    throw new RangeError(
      `ClientServer descriptor weight must be an integer in 0..${ZLINK_MAX_PUBLIC_WEIGHT}.`
    );
  }
}

function validateFanoutPublisherDescriptor(descriptor: ZLinkFanoutPublisherDescriptor): void {
  validateDescriptorIdentity(
    [
      descriptor.channelName,
      String(descriptor.publisherRid),
      descriptor.endpoint,
      descriptor.securityIdentity,
      descriptor.ownerId
    ],
    'Fanout publisher'
  );
  validateDescriptorGenerations(descriptor, 'Fanout publisher');
}

function validateDescriptorIdentity(values: readonly string[], kind: string): void {
  if (values.some((value) => Buffer.byteLength(value, 'utf8') < 1 || value.includes('\0'))) {
    throw new TypeError(`${kind} descriptor identity and endpoint are required.`);
  }
}

function validateDescriptorGenerations(descriptor: OwnedDescriptor, kind: string): void {
  if (
    descriptor.lifecycleGeneration < 1n ||
    descriptor.lifecycleGeneration > MAX_GENERATION ||
    descriptor.descriptorRevision < 1n ||
    descriptor.descriptorRevision > MAX_GENERATION ||
    descriptor.leaseGeneration < 1n ||
    descriptor.leaseGeneration > MAX_GENERATION
  ) {
    throw new RangeError(`${kind} descriptor generations are invalid.`);
  }
}

function rejected(updatedAt: Date): ZLinkLocationWriteResult {
  return {
    status: WriteStatus.RejectedConflict,
    generation: 0n,
    updatedAt
  };
}

function ignoredStale(updatedAt: Date): ZLinkLocationWriteResult {
  return {
    status: WriteStatus.IgnoredStale,
    generation: 0n,
    updatedAt
  };
}

function requireOwnerInput(ownerId: string, leaseTtlMs: number): void {
  if (Buffer.byteLength(ownerId, 'utf8') < 1 || ownerId.includes('\0')) {
    throw new TypeError('Owner ID must be non-empty UTF-8 without NUL.');
  }
  if (!Number.isSafeInteger(leaseTtlMs) || leaseTtlMs < 1) {
    throw new RangeError('Owner lease TTL must be a positive safe integer.');
  }
}

// Store SPI §6: preserve caller failures and classify provider failures once.
function locationStoreProviderFailure(error: unknown, signal?: AbortSignal): unknown {
  if (
    error instanceof StoreHandoffError ||
    error instanceof ZLinkFrameworkException ||
    error instanceof TypeError ||
    error instanceof RangeError ||
    signal?.aborted === true
  )
    return error;
  return new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    'Location Store provider is unavailable.',
    error
  );
}
