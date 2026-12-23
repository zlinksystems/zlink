import type { IsolationHost } from './authority-isolation';
import { scheduleDeadline } from '../execution/deadline-timer';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import type { ZLinkExecutionDecision } from '../admission';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { inspectRuntime } from '../internal-observation';
import {
  ZLinkDescriptorPublicationUnconfirmedError,
  ZLinkMeshNodeDescriptorConflictException
} from './descriptor-publication';
import { ZLinkOwnerLeaseReleaseDelayPendingError } from './owner-lease-release-delay';
import { isIndeterminateLocationStoreFailure } from './location-store-failure';
import { listAllMeshNodeDescriptors } from './location-store-pages';
import {
  ZLinkInternalMeshNodeWriteIntent,
  type ZLinkMeshNodeWriteIntent
} from './domain-store-contract';
import { MILLISECONDS_PER_SECOND } from '../diagnostics/runtime-metrics';
import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides
} from '../../contracts/Locations/Options';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import { randomUUID } from 'node:crypto';
import type { RoutingId } from '../../contracts/Common';
import {
  ZLinkLocationAutoConnectType,
  ZLinkFrameworkRuntimeState,
  ZLinkLocationKind,
  ZLinkLocationTopologyState,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  type ZLinkLocationRuntimeQuery,
  type ZLinkLocationOwnerToken,
  type ZLinkOwnerLeaseRenewed,
  type ZLinkActorLocation,
  type ZLinkActorLocationFilter,
  type ZLinkActorLocationKey,
  type ZLinkLocationKey,
  type ZLinkLocationPage,
  type ZLinkLocationRuntimeStatus,
  type ZLinkLocationServiceSummary,
  type ZLinkLocationServiceSummaryFilter,
  type ZLinkMeshNodeDescriptor,
  type ZLinkLocationTopologyEntry,
  type ZLinkLocationTopologyFilter,
  type ZLinkLocationWriteResult,
  type ZLinkAuthorityKey,
  type ZLinkAuthoritySnapshot,
  type ZLinkPageRequest,
  type ZLinkPeerLocation,
  type ZLinkPeerLocationFilter,
  type ZLinkPeerLocationKey,
  type ZLinkRouteLocation,
  type ZLinkRouteLocationFilter,
  type ZLinkRouteLocationKey,
  type ZLinkSpotLocation,
  type ZLinkSpotLocationFilter,
  type ZLinkSpotLocationKey
} from './internal-location-contracts';
import type {
  ZLinkLocationObjectEntry,
  ZLinkLocationObjectFilter
} from '../../contracts/Locations/RuntimeQuery';
import { ZLinkAuthorityScanCursor as PublicAuthorityScanCursor } from '../../contracts/Locations/Authority';
import { decodeAuthorityKey, encodeAuthorityKey } from './authority-key-codec';
import type {
  ZLinkActorLocationStore,
  ZLinkActorLocationQueryStore,
  ZLinkAuthorityStore,
  ZLinkClientServerLocationStore,
  ZLinkFanoutLocationStore,
  ZLinkOwnerLeaseStore,
  ZLinkPeerLocationStore,
  ZLinkRouteLocationStore,
  ZLinkSpotLocationStore,
  ZLinkSpotLocationQueryStore
} from './internal-store-contracts';
import type { ZLinkDomainLocationStore } from './domain-store-contract';
import { zlinkLocationAutoConnectTypeName, zlinkLocationRoleName } from './canonical-codec';
import { ZLinkLocationKeyCodec } from './key-codec';
import { ZLinkLiveRowFilter, ZLinkOwnerLeaseTracker } from './lease-tracker';
import { createDeadlineExceededError, isAbortError, isDeadlineExceededError } from '../abort';
import { DEFAULT_HOST_CONTROL_TIMEOUT_MS } from '../../contracts/Configuration/InternalDefaults';
import type {
  ZLinkExecutionRecovery,
  ZLinkOwnershipLostEvent,
  ZLinkRecoveryOutcome
} from './lifecycle-runtime';

type ZLinkOwnerLeaseRenewedHandler = (
  renewal: ZLinkOwnerLeaseRenewed,
  wasOwnerLeaseUsable: boolean,
  previousStoreNow?: Date
) => void;

export interface ZLinkLocationRuntimeStores {
  readonly locationStore: ZLinkDomainLocationStore;
  readonly authorityStore: ZLinkAuthorityStore;
  readonly clientServerStore?: ZLinkClientServerLocationStore;
  readonly fanoutStore?: ZLinkFanoutLocationStore;
  readonly peerStore: ZLinkPeerLocationStore;
  readonly spotStore: ZLinkSpotLocationStore;
  readonly actorStore: ZLinkActorLocationStore;
  readonly routeStore: ZLinkRouteLocationStore;
  readonly ownerLeaseStore: ZLinkOwnerLeaseStore;
}

export interface ZLinkLocationRuntimeOptions {
  readonly stores: ZLinkLocationRuntimeStores;
  readonly options?: ZLinkLocationOptionOverrides;
  readonly ownerId?: string;
  readonly events?: ZLinkLocationEventSink;
  readonly leaseTracker?: ZLinkOwnerLeaseTracker;
  readonly now?: () => Date;
  readonly monotonicNowMs?: () => number;
  readonly setTimer?: (callback: () => void, delayMs: number) => unknown;
  readonly clearTimer?: (handle: unknown) => void;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly meshNames?: readonly string[];
  readonly leaseScopes?: readonly {
    readonly kind: 'mesh' | 'channel';
    readonly name: string;
  }[];
}

export interface ZLinkLocationEventSink {
  peerRowUpdated(key: ZLinkLocationKey, peer: ZLinkPeerLocation): void;
  peerRowRemoved(key: ZLinkLocationKey): void;
  desiredSetChanged(change: {
    readonly autoConnectType: ZLinkLocationAutoConnectType;
    readonly meshName: string;
    readonly connectedEndpoints: readonly string[];
    readonly disconnectedEndpoints: readonly string[];
  }): void;
  spotRowUpdated(key: ZLinkSpotLocationKey, spot: ZLinkSpotLocation): void;
  spotRowRemoved(key: ZLinkSpotLocationKey): void;
  spotResolveMiss(key: ZLinkSpotLocationKey): void;
  actorRowUpdated(key: ZLinkActorLocationKey, actor: ZLinkActorLocation): void;
  actorRowRemoved(key: ZLinkActorLocationKey): void;
  actorResolveMiss(key: ZLinkActorLocationKey): void;
  routeRowUpdated(key: ZLinkRouteLocationKey, route: ZLinkRouteLocation): void;
  routeRowRemoved(key: ZLinkRouteLocationKey): void;
  routeResolveMiss(key: ZLinkRouteLocationKey): void;
}

export class ZLinkOwnerCleanupError extends Error {
  constructor(cause: unknown) {
    super(`Owner cleanup failed: ${errorMessage(cause)}`, { cause });
    this.name = 'ZLinkOwnerCleanupError';
  }
}

export class ZLinkOwnerLeaseClaimError extends Error {
  constructor(readonly kind: 'conflict' | 'generationExhausted') {
    super(`Owner lease claim failed with '${kind}'.`);
    this.name = 'ZLinkOwnerLeaseClaimError';
  }
}

interface ZLinkSuccessfulLease {
  readonly startedAtMs: number;
  readonly admissionDeadlineMs: number;
  readonly owner: ZLinkLocationOwnerToken;
}

/** An object that no lease after `lease`, the last one that left it open, has confirmed. */
interface ZLinkRetainedExecution {
  readonly recover?: ZLinkExecutionRecovery;
  readonly lease: ZLinkSuccessfulLease;
  confirmation?: Promise<void>;
}

interface ZLinkStoreOutage {
  /** The last failed renewal that followed a successful one, and the lease held at that time. */
  startedAtMs: number;
  lease: ZLinkSuccessfulLease;
  cutoffMs: number;
  /** The last lease whose admission deadline passed. A later lease has to confirm its objects first. */
  expiredLease?: ZLinkSuccessfulLease;
  discarded: boolean;
  readonly retained: Map<object, ZLinkRetainedExecution>;
  /** Confirmed under the current token. A new token has to replace theirs as well. */
  readonly recovered: Map<object, ZLinkRetainedExecution>;
}

export class ZLinkLocationRuntime implements ZLinkLocationRuntimeQuery {
  readonly ownerId: string;
  private readonly options: Required<ZLinkLocationOptionOverrides>;
  private readonly stores: ZLinkLocationRuntimeStores;
  private readonly events?: ZLinkLocationEventSink;
  private readonly setTimer: (callback: () => void, delayMs: number) => unknown;
  private readonly clearTimer: (handle: unknown) => void;
  private readonly monotonicNowMs: () => number;
  private readonly liveRows: ZLinkLiveRowFilter;
  private readonly leaseTracker: ZLinkOwnerLeaseTracker;
  private readonly ownershipLostHandlers = new Set<(event: ZLinkOwnershipLostEvent) => void>();
  private ownerLeaseRecoveryPublication?: (
    renewal: ZLinkOwnerLeaseRenewed,
    wasOwnerLeaseUsable: boolean
  ) => void;
  private readonly ownerLeaseRenewedHandlers = new Set<ZLinkOwnerLeaseRenewedHandler>();
  private readonly ownerLeaseRenewalFailedHandlers = new Set<() => void>();
  private heartbeatTimer: unknown;
  private heartbeatRenewal?: Promise<unknown>;
  private startupStop?: AbortController;
  private nodeRidValue?: RoutingId;
  private started = false;
  private ownerCleanupRequired = false;
  private ownerCleanupOperation?:
    Promise<void> | { operation: Promise<void>; join: (signal?: AbortSignal) => void };
  private readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  private readonly meshNames: readonly string[];
  private readonly leaseScopes: readonly {
    readonly kind: 'mesh' | 'channel';
    readonly name: string;
  }[];
  private leaseOperationStartedAtMs = 0;
  private ownerToken?: ZLinkLocationOwnerToken;
  private lastOwnerToken?: ZLinkLocationOwnerToken;
  private previousLeaseGeneration?: bigint;
  private ownerLeaseDeadlineMs?: number;
  private lastSuccessfulLease?: ZLinkSuccessfulLease;
  private storeOutage?: ZLinkStoreOutage;
  private isolatedKeys: ReadonlySet<string> = new Set();
  private readonly isolationHost: IsolationHost;
  private readonly discardedExecutions = new WeakSet<object>();
  /**
   * Their relocation, creation or close is in progress and their record names a replaced token. They
   * start no new work, and their record decides when they settle.
   */
  private readonly lostExecutions = new WeakSet<object>();
  private readonly discardedAuthorities = new Map<
    ZLinkExecutionRecovery | { readonly key: ZLinkAuthorityKey },
    {
      settled?: Promise<void> | 'failed';
      pending?: Promise<void>;
    }
  >();
  private readonly executions = new Map<
    object,
    {
      readonly key?: ZLinkAuthorityKey;
      readonly steadyReady: () => boolean;
      readonly discard: (error: unknown) => void | Promise<void>;
      readonly captureRecovery?: (reference: WeakRef<object>) => ZLinkExecutionRecovery | undefined;
    }
  >();
  private ownerDeadlineTimer: unknown;
  private ownerAdmissionClosed = true;
  private lastNotifiedOwnerAdmissionOpen = false;
  private readonly ownerAdmissionChangedHandlers = new Set<(open: boolean) => void>();
  private readonly executionWakes = new Set<() => void>();

  trackExecution(
    owner: object,
    steadyReady: () => boolean,
    discard: (error: unknown) => void | Promise<void>,
    captureRecovery?: (reference: WeakRef<object>) => ZLinkExecutionRecovery | undefined,
    key?: ZLinkAuthorityKey
  ): void {
    if (key !== undefined && this.isolatedKeys.has(key.value)) {
      this.discardedExecutions.add(owner);
      this.wakeExecution();
      throw this.executionFailure();
    }
    if (!this.discardedExecutions.has(owner) && !this.executions.has(owner))
      this.executions.set(owner, { steadyReady, discard, captureRecovery, key });
  }

  /** The ACK certifies completed disposal, including callbacks that were already running. */
  private async closeIsolatedAuthorities(keys: ReadonlySet<string>): Promise<void> {
    this.isolatedKeys = keys;
    if (keys.size === 0) return;
    let pending = false;
    for (const [owner, execution] of this.executions) {
      const key =
        execution.key?.value ?? execution.captureRecovery?.(new WeakRef(owner))?.key.value;
      if (key === undefined || !keys.has(key)) continue;
      // Admission ends immediately. Existing work must settle before disposal can be acknowledged.
      if (!this.discardSteadyExecution(owner)) pending = true;
    }
    for (const [recovery, record] of this.discardedAuthorities) {
      if (!keys.has(recovery.key.value)) continue;
      if (record.settled === 'failed') pending = true;
      else await record.settled;
    }
    if (pending || !this.started) throw this.executionFailure();
  }

  forgetExecution(owner: object): void {
    this.executions.delete(owner);
    this.storeOutage?.recovered.delete(owner);
    if (this.storeOutage?.retained.delete(owner) === true) this.endStoreOutage();
  }

  discardExecution(owner: object): void {
    if (!this.started) return;
    const execution = this.executions.get(owner);
    if (execution === undefined && this.discardedExecutions.has(owner)) return;
    const recovery = execution?.captureRecovery?.(new WeakRef(owner));
    this.discardedExecutions.add(owner);
    this.wakeExecution();
    this.forgetExecution(owner);
    if (execution === undefined) return;
    const record: { settled?: Promise<void> | 'failed'; pending?: Promise<void> } = {};
    const authority =
      recovery ?? (execution.key === undefined ? undefined : { key: execution.key });
    if (authority !== undefined) this.discardedAuthorities.set(authority, record);
    try {
      const settled = execution.discard(this.executionFailure());
      if (settled !== undefined) {
        record.settled = settled;
        void settled.then(
          () => {
            record.settled = undefined;
            if (authority !== undefined && recovery === undefined)
              this.discardedAuthorities.delete(authority);
          },
          (error: unknown) => {
            record.settled = 'failed';
            this.lastError = errorMessage(error);
          }
        );
      } else if (authority !== undefined && recovery === undefined) {
        this.discardedAuthorities.delete(authority);
      }
    } catch (error) {
      this.lastError = errorMessage(error);
      // A failed local disposal never qualifies as settled authority cleanup.
      record.settled = 'failed';
    }
  }

  /** Ends the execution of the object now, and disposes it once no other lifecycle owns it. */
  discardSteadyExecution(owner: object): boolean {
    const execution = this.executions.get(owner);
    if (execution === undefined) return false;
    if (!execution.steadyReady()) {
      this.discardedExecutions.add(owner);
      this.wakeExecution();
      return false;
    }
    this.discardExecution(owner);
    return true;
  }

  /**
   * Judges an object that opens on this host: its relocation returned it or brought it here, its
   * creation opened or ended, or its close was withdrawn. It must not run with the record of a
   * replaced token. One that another lifecycle still owns only starts no new work until it settles.
   */
  settleExecution(owner: object): void {
    const execution = this.executions.get(owner);
    if (execution === undefined) return;
    if (!this.isExecutionLost(owner)) this.lostExecutions.delete(owner);
    else if (execution.steadyReady()) this.discardExecution(owner);
    else this.lostExecutions.add(owner);
  }

  /** The failure that ends the work of an object this host has lost, before or after it settles. */
  executionLoss(owner: object): Error | undefined {
    return this.isExecutionLost(owner) ? this.executionFailure() : undefined;
  }

  private isExecutionLost(owner: object): boolean {
    if (this.discardedExecutions.has(owner)) return true;
    // A retained object is rebound to the current token or discarded by its recovery.
    if (!this.started || this.storeOutage?.retained.has(owner) === true) return false;
    const recorded = this.executions.get(owner)?.captureRecovery?.(new WeakRef(owner))?.incarnation;
    return (
      recorded !== undefined && recorded.ownerLeaseGeneration !== this.ownerToken?.leaseGeneration
    );
  }

  /**
   * Runs when this host drops its ended owner token, before it claims another one. Every record
   * names that token, so only the objects retained since before the outage stay, and recovery
   * rebinds them (location runtime §5.1). An object that another lifecycle owns starts no new work
   * and is judged when it settles. Without a record it is still being created.
   */
  private discardReplacedExecutions(): void {
    this.latchStoreOutage();
    const outage = this.storeOutage?.discarded === false ? this.storeOutage : undefined;
    if (outage !== undefined) {
      for (const [owner, record] of outage.recovered) outage.retained.set(owner, record);
      outage.recovered.clear();
    }
    for (const [owner, { steadyReady, captureRecovery }] of this.executions) {
      if (outage?.retained.has(owner) === true) continue;
      if (steadyReady()) this.discardExecution(owner);
      else if (captureRecovery?.(new WeakRef(owner)) !== undefined) this.lostExecutions.add(owner);
    }
    this.wakeExecution();
  }

  executionFailure() {
    return createInternalFrameworkException(
      this.started
        ? ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
        : ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
      this.started ? 'Object execution authority was discarded.' : 'Location runtime is stopped.'
    );
  }

  executionAllowed(owner: object | undefined): boolean {
    const decision = this.executionDecision(owner);
    if (decision === 'lost') throw this.executionFailure();
    return decision === 'allowed';
  }

  /** `started` asks for a callback that yielded: a replaced token does not end what already runs. */
  executionDecision(
    owner: object | undefined,
    wake?: () => void,
    started = false
  ): ZLinkExecutionDecision {
    if (!this.started) return 'lost';
    const outage = this.storeOutage;
    this.latchStoreOutage();
    if (
      owner !== undefined &&
      (this.discardedExecutions.has(owner) || (!started && this.lostExecutions.has(owner)))
    )
      return 'lost';
    const allowed =
      outage === undefined
        ? this.ownerToken !== undefined &&
          this.ownerLeaseDeadlineMs !== undefined &&
          !this.ownerAdmissionClosed
        : this.outageAllowsExecution(outage, owner);
    if (allowed) return 'allowed';
    if (wake !== undefined) this.executionWakes.add(wake);
    return 'paused';
  }

  /** The only execution decision during an outage: one object, or the host without an owner. */
  private outageAllowsExecution(outage: ZLinkStoreOutage, owner: object | undefined): boolean {
    const admissionOpen = this.ownerAdmissionOpen;
    const { expiredLease } = outage;
    if (admissionOpen && expiredLease === undefined) return true;
    // Objects that await confirmation precede those that the current lease retained.
    const record =
      owner !== undefined ? outage.retained.get(owner) : outage.retained.values().next().value;
    if (record !== undefined && record.lease !== this.lastSuccessfulLease)
      // A deadline that passed before the last confirmation of the object does not close it again.
      return admissionOpen && record.lease.startedAtMs > expiredLease!.startedAtMs;
    return (
      admissionOpen ||
      (record !== undefined && this.options.storeOutageRetention) ||
      ((owner === undefined ? outage.recovered.size > 0 : outage.recovered.has(owner)) &&
        this.ownerLeaseUsable)
    );
  }

  get boundExecutionUsable(): boolean {
    return this.executionDecision(undefined) === 'allowed';
  }

  [inspectRuntime]() {
    return {
      lastSuccessfulLeaseStartedAtMs: this.lastSuccessfulLease?.startedAtMs,
      storeOutage:
        this.storeOutage === undefined
          ? undefined
          : {
              startedAtMs: this.storeOutage.startedAtMs,
              cutoffMs: this.storeOutage.cutoffMs,
              discarded: this.storeOutage.discarded
            }
    };
  }

  ownerLeaseHealthy = false;
  ownerLeaseRenewedAt?: Date;
  lastError?: string;

  get ownerLeaseUsable(): boolean {
    return (
      this.ownerToken !== undefined &&
      this.ownerLeaseDeadlineMs !== undefined &&
      this.monotonicNowMs() < this.ownerLeaseDeadlineMs
    );
  }

  get ownerAdmissionOpen(): boolean {
    return !this.ownerAdmissionClosed && this.ownerLeaseUsable;
  }

  onOwnerAdmissionChanged(listener: (open: boolean) => void): () => void {
    this.ownerAdmissionChangedHandlers.add(listener);
    return () => {
      this.ownerAdmissionChangedHandlers.delete(listener);
    };
  }

  private notifyOwnerAdmissionState(): void {
    const open = this.ownerAdmissionOpen;
    if (open === this.lastNotifiedOwnerAdmissionOpen) return;
    this.lastNotifiedOwnerAdmissionOpen = open;
    for (const listener of [...this.ownerAdmissionChangedHandlers]) {
      try {
        listener(open);
      } catch {
        // Isolate listener failures so fencing transitions never block timers or peers.
      }
    }
  }

  confirmOwnerPublication(owner: ZLinkLocationOwnerToken): void {
    if (owner !== this.ownerToken || this.lastOwnerToken === undefined) return;
    this.lastOwnerToken = undefined;
    this.ownerAdmissionClosed = !this.ownerLeaseUsable;
    this.scheduleOwnerDeadlines();
    this.notifyOwnerAdmissionState();
    this.wakeExecution();
  }

  constructor(runtimeOptions: ZLinkLocationRuntimeOptions) {
    this.stores = runtimeOptions.stores;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...runtimeOptions.options };
    this.isolationHost = {
      releaseAfterMs: this.options.ownerLeaseTtlMs + this.options.ownerLeaseRenewIntervalMs,
      close: (keys) => this.closeIsolatedAuthorities(keys)
    };
    this.ownerId = runtimeOptions.ownerId ?? randomUUID().replaceAll('-', '');
    this.events = runtimeOptions.events;
    this.metrics = runtimeOptions.metrics;
    this.meshNames = [...new Set(runtimeOptions.meshNames ?? [])];
    this.leaseScopes =
      runtimeOptions.leaseScopes ?? this.meshNames.map((name) => ({ kind: 'mesh', name }));
    this.monotonicNowMs = runtimeOptions.monotonicNowMs ?? (() => performance.now());
    if (runtimeOptions.setTimer === undefined && runtimeOptions.clearTimer === undefined) {
      this.setTimer = scheduleDeadline;
      this.clearTimer = (handle) => (handle as ReturnType<typeof scheduleDeadline>).cancel();
    } else {
      this.setTimer =
        runtimeOptions.setTimer ?? ((callback, delayMs) => setTimeout(callback, delayMs));
      this.clearTimer =
        runtimeOptions.clearTimer ?? ((handle) => clearTimeout(handle as NodeJS.Timeout));
    }
    this.leaseTracker =
      runtimeOptions.leaseTracker ??
      new ZLinkOwnerLeaseTracker({
        store: this.stores.ownerLeaseStore,
        options: this.options,
        monotonicNowMs: this.monotonicNowMs
      });
    this.liveRows = new ZLinkLiveRowFilter();
  }

  get isStarted(): boolean {
    return this.started;
  }

  get nodeRid(): RoutingId | undefined {
    return this.nodeRidValue;
  }

  get currentOwnerToken(): ZLinkLocationOwnerToken | undefined {
    return this.ownerToken;
  }

  /**
   * The lease generation this host held right before its current token, while the current lease is
   * valid. A Session owner still accepts it from the Actor owner (Session-Actor binding §5).
   */
  get previousOwnerLeaseGeneration(): bigint | undefined {
    return this.ownerLeaseUsable ? this.previousLeaseGeneration : undefined;
  }

  /** Location runtime §5: a descriptor publication ends within the renew timeout. */
  async writeDescriptor<T>(
    action: (signal?: AbortSignal) => Promise<T>,
    signal?: AbortSignal
  ): Promise<T> {
    try {
      return await withTimeout(action, this.options.ownerLeaseRenewTimeoutMs, signal);
    } catch (error) {
      if (error instanceof ZLinkOwnerLeaseReleaseDelayPendingError) throw error;
      if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
      throw new ZLinkDescriptorPublicationUnconfirmedError(error);
    }
  }

  closeOwnerLeaseAdmission(error: unknown): void {
    this.ownerLeaseDeadlineMs = undefined;
    this.ownerAdmissionClosed = true;
    this.notifyOwnerAdmissionState();
    this.recordFailure(errorMessage(error));
  }

  get ownerLeaseRecoveryRequired(): boolean {
    // A failed local disposal can never progress, so it must not keep recovery running.
    for (const [recovery, record] of this.discardedAuthorities)
      if (
        'cleanup' in recovery &&
        record.settled !== 'failed' &&
        !this.isolatedKeys.has(recovery.key.value)
      )
        return true;
    return this.storeOutage !== undefined && this.storeOutage.retained.size > 0;
  }

  async reclaimOwnerAuthorities(
    publication: Promise<void> = Promise.resolve(),
    signal?: AbortSignal
  ): Promise<void> {
    const outage = this.storeOutage;
    const owner = this.ownerToken;
    // Observe rejection immediately, including when every object is already terminal.
    const confirmedPublication = publication.then(
      () => undefined,
      (error) => {
        if (
          outage !== undefined &&
          (error instanceof ZLinkMeshNodeDescriptorConflictException ||
            !isIndeterminateLocationStoreFailure(error, signal))
        )
          this.discardRetained(outage);
        throw error;
      }
    );
    const recoveries =
      outage === undefined || owner === undefined || outage.discarded
        ? []
        : [...outage.retained].map(([execution, record]) =>
            this.recoverExecution(outage, execution, record, owner, confirmedPublication, signal)
          );
    await Promise.all([confirmedPublication, ...recoveries]);
    if (owner !== undefined && this.ownerLeaseUsable) {
      // Start Actor operations first; each Spot waits only for its own member incarnations.
      const discarded = [...this.discardedAuthorities].sort(
        ([left], [right]) =>
          Number(decodeAuthorityKey(left.key).kind !== 'actor') -
          Number(decodeAuthorityKey(right.key).kind !== 'actor')
      );
      const operations: Promise<void>[] = [];
      for (const [recovery, record] of discarded) {
        if (!('cleanup' in recovery) || this.isolatedKeys.has(recovery.key.value)) continue;
        if (record.pending !== undefined) {
          operations.push(record.pending);
          continue;
        }
        if (record.settled !== undefined) continue;
        const pending = (async () => {
          const identity = decodeAuthorityKey(recovery.key);
          if (identity.kind !== 'actor') {
            const members = [...this.discardedAuthorities].filter(
              ([member]) =>
                'memberOf' in member &&
                member.memberOf?.spotId === identity.globalId &&
                member.memberOf.objectGeneration === recovery.incarnation.objectGeneration
            );
            await Promise.all(members.map(([, member]) => member.pending));
            if (members.some(([member]) => this.discardedAuthorities.has(member))) return;
          }
          if (!this.ownerLeaseUsable || this.ownerToken !== owner) return;
          if (await recovery.cleanup(owner, signal)) this.discardedAuthorities.delete(recovery);
        })();
        record.pending = pending;
        operations.push(
          pending.finally(() => {
            record.pending = undefined;
          })
        );
      }
      await Promise.all(operations);
    }
    this.endStoreOutage();
  }

  /** Ends the outage once a later lease is open and no object awaits its confirmation. */
  private endStoreOutage(): void {
    const outage = this.storeOutage;
    if (
      outage === undefined ||
      outage.discarded ||
      outage.retained.size > 0 ||
      outage.lease === this.lastSuccessfulLease ||
      !this.ownerAdmissionOpen
    )
      return;
    this.storeOutage = undefined;
    this.scheduleOwnerDeadlines();
    this.wakeExecution();
  }

  private discardRetained(outage: ZLinkStoreOutage, meshName?: string): void {
    if (this.storeOutage !== outage) return;
    for (const [execution, { recover }] of outage.retained)
      if (meshName === undefined || recover?.meshName === meshName)
        this.discardExecution(execution);
  }

  private recoverExecution(
    outage: ZLinkStoreOutage,
    execution: object,
    record: ZLinkRetainedExecution,
    owner: ZLinkLocationOwnerToken,
    publication: Promise<void>,
    signal?: AbortSignal
  ): Promise<void> {
    // Only a renewal after the failure can confirm it; an earlier one may still be finishing.
    if (record.lease === this.lastSuccessfulLease) return Promise.resolve();
    let ownReply: Promise<void> | undefined;
    record.confirmation ??= (async () => {
      const outcome = await record.recover?.run(
        owner,
        () =>
          outage.retained.get(execution) === record &&
          this.monotonicNowMs() + this.options.ownerLeaseRenewTimeoutMs <= outage.cutoffMs,
        signal
      );
      if (typeof outcome === 'object') {
        ownReply = outcome.reply;
        return;
      }
      if (outcome === 'recovered') await publication;
      this.settleRecovery(outage, execution, record, owner, outcome ?? 'lost');
    })().finally(() => {
      record.confirmation = undefined;
      // The reply of that own write decides the object, and the next renewal can come after T.
      void ownReply
        ?.then(async () => {
          if (outage.retained.get(execution) === record && sameOwnerToken(this.ownerToken, owner))
            await this.recoverExecution(outage, execution, record, owner, publication, signal);
        })
        .catch((error: unknown) => {
          this.lastError = errorMessage(error);
        });
    });
    return record.confirmation;
  }

  /** The only judgement of a confirmation result (location runtime §5.1). */
  private settleRecovery(
    outage: ZLinkStoreOutage,
    execution: object,
    record: ZLinkRetainedExecution,
    owner: ZLinkLocationOwnerToken,
    outcome: Exclude<ZLinkRecoveryOutcome, object>
  ): void {
    // An object that ended or was discarded meanwhile has nothing left to settle.
    const current = this.storeOutage === outage ? outage.retained.get(execution) : undefined;
    if (current === undefined) return;
    if (outcome === 'lost') {
      // An object that is moving or closing is confirmed again by the next renewal.
      if (this.executions.get(execution)?.steadyReady() === true) this.discardExecution(execution);
      return;
    }
    // Another failure followed this confirmation, so only a later renewal can settle the object.
    if (current !== record || outcome === 'unconfirmed') return;
    if (outcome === 'recovered') {
      this.latchStoreOutage();
      if (outage.discarded) return;
      if (!sameOwnerToken(this.ownerToken, owner)) {
        this.discardExecution(execution);
        return;
      }
      outage.recovered.set(execution, record);
    }
    // A relocating object leaves retention: the relocation seal and its settlement own it.
    outage.retained.delete(execution);
    this.endStoreOutage();
    this.wakeExecution();
  }

  private recoverPublishedExecutions(
    meshName: string,
    owner: ZLinkLocationOwnerToken,
    publication: Promise<ZLinkLocationWriteResult>,
    signal?: AbortSignal
  ): void {
    const outage = this.storeOutage;
    if (outage === undefined || outage.discarded) return;
    const confirmed = publication.then((result) => {
      if (result.status !== ZLinkLocationWriteStatus.Stored)
        throw new ZLinkMeshNodeDescriptorConflictException(
          `Recovery descriptor '${meshName}' was rejected: ${result.status}.`
        );
    });
    void confirmed.catch((error) => {
      if (!(error instanceof ZLinkMeshNodeDescriptorConflictException)) return;
      this.discardRetained(outage, meshName);
    });
    for (const [execution, record] of outage.retained) {
      if (record.recover?.meshName !== meshName) continue;
      void this.recoverExecution(outage, execution, record, owner, confirmed, signal).catch(
        (error) => {
          this.lastError = errorMessage(error);
        }
      );
    }
  }

  addOwnershipLostHandler(handler: (event: ZLinkOwnershipLostEvent) => void): void {
    this.ownershipLostHandlers.add(handler);
  }

  removeOwnershipLostHandler(handler: (event: ZLinkOwnershipLostEvent) => void): void {
    this.ownershipLostHandlers.delete(handler);
  }

  setOwnerLeaseRecoveryPublication(
    handler?: (renewal: ZLinkOwnerLeaseRenewed, wasOwnerLeaseUsable: boolean) => void
  ): void {
    this.ownerLeaseRecoveryPublication = handler;
  }

  addOwnerLeaseRenewedHandler(handler: ZLinkOwnerLeaseRenewedHandler): void {
    this.ownerLeaseRenewedHandlers.add(handler);
  }

  private notifyOwnerLeaseRenewed(
    renewal: ZLinkOwnerLeaseRenewed,
    wasOwnerLeaseUsable: boolean,
    previousStoreNow?: Date
  ): void {
    this.ownerLeaseRecoveryPublication?.(renewal, wasOwnerLeaseUsable);
    for (const handler of this.ownerLeaseRenewedHandlers)
      handler(renewal, wasOwnerLeaseUsable, previousStoreNow);
  }

  removeOwnerLeaseRenewedHandler(handler: ZLinkOwnerLeaseRenewedHandler): void {
    this.ownerLeaseRenewedHandlers.delete(handler);
  }

  addOwnerLeaseRenewalFailedHandler(handler: () => void): void {
    this.ownerLeaseRenewalFailedHandlers.add(handler);
  }

  removeOwnerLeaseRenewalFailedHandler(handler: () => void): void {
    this.ownerLeaseRenewalFailedHandlers.delete(handler);
  }

  start(nodeRid: RoutingId): Promise<void>;
  start(nodeRid: RoutingId, signal: AbortSignal): Promise<void>;
  start(nodeRid: RoutingId, signal: AbortSignal, shutdownSignal: () => AbortSignal): Promise<void>;
  async start(
    nodeRid: RoutingId,
    signal?: AbortSignal,
    shutdownSignal?: () => AbortSignal
  ): Promise<void> {
    if (this.started) {
      return;
    }

    this.started = true;
    this.ownerCleanupRequired = true;
    this.ownerCleanupOperation = undefined;
    this.nodeRidValue = nodeRid;
    const startupStop =
      signal !== undefined && shutdownSignal === undefined ? new AbortController() : undefined;
    this.startupStop = startupStop;
    const claim = this.renewOwnerLeaseOnce(
      signal,
      startupStop === undefined ? shutdownSignal : () => startupStop.signal
    );
    this.heartbeatRenewal = claim;
    try {
      if (!(await claim)) signal?.throwIfAborted();
      this.scheduleHeartbeat();
    } catch (error) {
      if (error instanceof ZLinkConfigurationException && this.heartbeatRenewal === claim) {
        this.heartbeatRenewal = undefined;
      }
      this.started = false;
      this.ownerCleanupRequired = false;
      throw signal?.aborted === true ? signal.reason : error;
    } finally {
      if (this.startupStop === startupStop) this.startupStop = undefined;
    }
  }

  private wakeExecution(): void {
    const wakes = [...this.executionWakes];
    this.executionWakes.clear();
    for (const wake of wakes) wake();
  }

  async stop(signal?: AbortSignal): Promise<void> {
    const defaultDeadline = signal === undefined ? new AbortController() : undefined;
    const stopSignal = signal ?? defaultDeadline?.signal;
    const deadlineTimer =
      defaultDeadline === undefined
        ? undefined
        : this.setTimer(
            () => defaultDeadline.abort(createDeadlineExceededError('Shutdown deadline exceeded.')),
            DEFAULT_HOST_CONTROL_TIMEOUT_MS
          );
    const startupStop = this.startupStop;
    const forwardStopDeadline = () => startupStop?.abort(stopSignal?.reason);
    if (startupStop !== undefined && stopSignal !== undefined) {
      stopSignal.addEventListener('abort', forwardStopDeadline, { once: true });
      if (stopSignal.aborted) forwardStopDeadline();
    }
    this.endLeaseLifecycle();
    const cleanup =
      this.ownerCleanupOperation === undefined
        ? undefined
        : this.getOrStartOwnerCleanup(stopSignal);
    try {
      const [pending, cleanupResults] = await Promise.all([
        Promise.allSettled([...this.discardedAuthorities.values()].map((record) => record.pending)),
        cleanup === undefined ? undefined : Promise.allSettled([cleanup])
      ]);
      if (cleanupResults === undefined) {
        await this.getOrStartOwnerCleanup(stopSignal);
      } else {
        const [terminal] = cleanupResults;
        if (terminal.status === 'rejected') throw terminal.reason;
      }
      const failures = pending.flatMap((result) =>
        result.status === 'rejected' ? [result.reason] : []
      );
      if (failures.length > 0)
        throw new AggregateError(failures, 'Discarded authority cleanup failed during shutdown.');
    } finally {
      stopSignal?.removeEventListener('abort', forwardStopDeadline);
      if (deadlineTimer !== undefined) this.clearTimer(deadlineTimer);
      this.discardedAuthorities.clear();
      this.executions.clear();
      this.storeOutage = undefined;
    }
  }

  /**
   * Ends this lifecycle's owner lease use: no renewal or fresh claim starts after this point, so
   * owner cleanup releases the last token this lifecycle holds (Location runtime §11).
   */
  private endLeaseLifecycle(): void {
    this.started = false;
    this.wakeExecution();
    if (this.heartbeatTimer !== undefined) {
      this.clearTimer(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    if (this.ownerDeadlineTimer !== undefined) {
      this.clearTimer(this.ownerDeadlineTimer);
      this.ownerDeadlineTimer = undefined;
    }
    this.leaseOperationStartedAtMs = 0;
    this.ownerLeaseDeadlineMs = undefined;
    this.ownerAdmissionClosed = true;
    this.notifyOwnerAdmissionState();
  }

  cleanupOwner(signal?: AbortSignal): Promise<void> {
    return this.getOrStartOwnerCleanup(signal);
  }

  private getOrStartOwnerCleanup(signal?: AbortSignal): Promise<void> {
    const current = this.ownerCleanupOperation;
    if (current instanceof Promise) return current;
    if (current !== undefined) {
      current.join(signal);
      return current.operation;
    }

    const controller = new AbortController();
    const listeners = new Map<AbortSignal, () => void>();
    const join = (caller?: AbortSignal) => {
      if (caller === undefined || controller.signal.aborted || listeners.has(caller)) return;
      const forwardDeadline = () => {
        if (isDeadlineExceededError(caller.reason)) controller.abort(caller.reason);
      };
      if (caller.aborted) {
        forwardDeadline();
      } else {
        listeners.set(caller, forwardDeadline);
        caller.addEventListener('abort', forwardDeadline, { once: true });
      }
    };
    const settle = (terminal?: Promise<void>) => {
      for (const [caller, listener] of listeners) caller.removeEventListener('abort', listener);
      listeners.clear();
      if (this.ownerCleanupOperation === attempt) this.ownerCleanupOperation = terminal;
    };
    join(signal);
    const operation: Promise<void> = this.performOwnerCleanup(controller.signal).then(
      () => settle(operation),
      (error: unknown) => {
        // Current callers keep this terminal. A later call can retry the failed attempt.
        settle();
        throw error;
      }
    );
    const attempt = { operation, join };
    this.ownerCleanupOperation = attempt;
    return operation;
  }

  private async performOwnerCleanup(signal: AbortSignal): Promise<void> {
    this.endLeaseLifecycle();
    const pending = this.heartbeatRenewal;
    try {
      await (pending ?? Promise.resolve());
    } catch (error) {
      if (!isAbortError(error)) throw error;
    } finally {
      if (this.heartbeatRenewal === pending) this.heartbeatRenewal = undefined;
    }
    if (!this.ownerCleanupRequired) {
      return;
    }
    try {
      const owner = this.ownerToken ?? this.lastOwnerToken;
      signal.throwIfAborted();
      if (owner !== undefined) {
        await this.stores.locationStore.removeAllByOwner(owner, signal);
        signal.throwIfAborted();
        await this.stores.ownerLeaseStore.releaseOwnerLease(owner, signal);
        signal.throwIfAborted();
      }
      this.ownerToken = undefined;
      this.lastOwnerToken = undefined;
    } catch (error) {
      this.recordFailure(errorMessage(error));
      throw new ZLinkOwnerCleanupError(error);
    }
  }

  async renewOwnerLeaseOnce(
    signal?: AbortSignal,
    shutdownSignal?: () => AbortSignal
  ): Promise<boolean> {
    if (!this.started) {
      return false;
    }
    if (this.ownerToken === undefined) {
      return await this.claimFreshOwnerLease(signal, shutdownSignal);
    }

    try {
      const renewingOwner = this.ownerToken;
      const renewStartedAtMs = this.monotonicNowMs();
      this.leaseOperationStartedAtMs = renewStartedAtMs;
      const result = await withTimeout(
        (renewSignal) =>
          this.stores.ownerLeaseStore.renewOwnerLease(
            renewingOwner,
            this.options.ownerLeaseTtlMs,
            renewSignal,
            this.isolationHost
          ),
        this.options.ownerLeaseRenewTimeoutMs,
        signal
      ).catch((error: unknown) => {
        this.observeStoreOutage(error, signal);
        throw error;
      });
      const renewCompletedAtMs = this.monotonicNowMs();
      const outage = this.storeOutage;
      if (result.kind !== 'renewed' && outage !== undefined) {
        const current = await withTimeout(
          (readSignal) =>
            this.stores.ownerLeaseStore.readOwnerLease(renewingOwner.ownerId, readSignal),
          this.options.ownerLeaseRenewTimeoutMs,
          signal
        ).catch((error: unknown) => {
          this.observeStoreOutage(error, signal);
          throw error;
        });
        if (this.ownerToken !== renewingOwner || this.storeOutage !== outage) return false;
        const changedOwner =
          current.kind === 'found' &&
          (current.token.ownerId !== renewingOwner.ownerId ||
            current.token.leaseGeneration !== renewingOwner.leaseGeneration);
        if (changedOwner) {
          outage.discarded = true;
          for (const execution of [...outage.retained.keys(), ...outage.recovered.keys()])
            this.discardExecution(execution);
        }
        // Admission ends at lifetime - margin; an outage claim needs lifetime + margin
        // and an exact read confirming normal expiry (Location runtime §5.1, §10).
        if (
          changedOwner ||
          this.lastSuccessfulLease === undefined ||
          this.monotonicNowMs() <
            this.lastSuccessfulLease.admissionDeadlineMs +
              2 * this.options.ownerLeaseFencingMarginMs ||
          (current.kind === 'found' &&
            !(current.leaseExpiresAt.getTime() <= current.storeNow.getTime()))
        ) {
          this.ownerLeaseDeadlineMs = undefined;
          this.ownerAdmissionClosed = true;
          this.notifyOwnerAdmissionState();
          this.recordOwnerLeaseRenewFailure();
          this.recordFailure('Owner lease token cannot be renewed.');
          for (const handler of this.ownerLeaseRenewalFailedHandlers) handler();
          return false;
        }
      }
      if (result.kind !== 'renewed') {
        this.ownerAdmissionClosed = true;
        this.ownerLeaseDeadlineMs = undefined;
        this.notifyOwnerAdmissionState();
        this.discardReplacedExecutions();
        this.lastOwnerToken = this.ownerToken;
        this.ownerToken = undefined;
        this.ownerLeaseHealthy = false;
        this.recordFailure('Owner lease token is stale.');
        for (const handler of this.ownerLeaseRenewalFailedHandlers) handler();
        // Claim after the outage eligibility check, or immediately outside an episode.
        return await this.claimFreshOwnerLease(signal, shutdownSignal);
      }
      if (this.ownerToken !== renewingOwner) {
        this.latchStoreOutage();
        return false;
      }
      const wasOwnerLeaseUsable = this.ownerAdmissionOpen;
      this.ownerLeaseHealthy = true;
      const previousStoreNow = this.ownerLeaseRenewedAt;
      this.ownerLeaseRenewedAt = result.storeNow;
      this.setOwnerLeaseDeadline(
        renewStartedAtMs,
        renewCompletedAtMs,
        result.leaseExpiresAt,
        result.storeNow
      );
      this.recordSuccessfulLease(renewStartedAtMs, renewingOwner, true);
      this.lastError = undefined;
      this.notifyOwnerLeaseRenewed(result, wasOwnerLeaseUsable, previousStoreNow);
      return true;
    } catch (error) {
      if (signal?.aborted === true) throw error;
      this.recordOwnerLeaseRenewFailure();
      this.recordFailure(errorMessage(error));
      for (const handler of this.ownerLeaseRenewalFailedHandlers) handler();
      return false;
    }
  }

  private async claimFreshOwnerLease(
    signal?: AbortSignal,
    shutdownSignal?: () => AbortSignal
  ): Promise<boolean> {
    if (!this.isStarted) return false;
    this.leaseOperationStartedAtMs = this.monotonicNowMs();
    let claimStartedAtMs: number | undefined;
    let claim: Awaited<ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']>>;
    try {
      const conversion = this.stores.locationStore.ensureStoreFormat?.(signal);
      if (conversion !== undefined) {
        await conversion;
        signal?.throwIfAborted();
        if (!this.started) return false;
        this.leaseOperationStartedAtMs = this.monotonicNowMs();
      }
      claimStartedAtMs = this.leaseOperationStartedAtMs;
      claim = await this.claimOwnerLeaseWithConfirmation(performance.now(), signal, shutdownSignal);
    } catch (error) {
      if (signal?.aborted === true) {
        if (claimStartedAtMs === undefined) return false;
        throw error;
      }
      if (
        error instanceof ZLinkOwnerLeaseClaimError ||
        (claimStartedAtMs === undefined &&
          !(
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
          ))
      )
        throw error;
      this.recordOwnerLeaseRenewFailure();
      this.recordFailure(errorMessage(error));
      return false;
    }
    const claimCompletedAtMs = this.monotonicNowMs();
    if (claim.kind !== 'claimed') {
      const error = new ZLinkOwnerLeaseClaimError(claim.kind);
      this.recordFailure(error.message);
      throw error;
    }
    try {
      if (!this.started) {
        this.lastOwnerToken = claim.token;
        return false;
      }
      this.previousLeaseGeneration = this.lastOwnerToken?.leaseGeneration;
      // While the previous token is retained, the replacement lease can only publish.
      if (this.ownerLeaseRecoveryPublication === undefined) {
        this.lastOwnerToken = undefined;
      }
      this.ownerToken = claim.token;
      this.ownerLeaseHealthy = true;
      this.ownerLeaseRenewedAt = claim.storeNow;
      this.setOwnerLeaseDeadline(
        claimStartedAtMs,
        claimCompletedAtMs,
        claim.leaseExpiresAt,
        claim.storeNow
      );
      this.recordSuccessfulLease(claimStartedAtMs, claim.token, false);
      this.lastError = undefined;
      this.notifyOwnerLeaseRenewed(
        { kind: 'renewed', leaseExpiresAt: claim.leaseExpiresAt, storeNow: claim.storeNow },
        false
      );
      return true;
    } catch (error) {
      if (signal?.aborted === true) throw error;
      this.recordFailure(errorMessage(error));
      return false;
    }
  }

  private async claimOwnerLeaseWithConfirmation(
    timeoutStartedAtMs: number,
    signal?: AbortSignal,
    shutdownSignal?: () => AbortSignal
  ): Promise<Awaited<ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']>>> {
    signal?.throwIfAborted();
    let request: ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']> | undefined;
    try {
      const claim = await withTimeout(
        (claimSignal) =>
          (request = this.stores.ownerLeaseStore.claimOwnerLease(
            this.ownerId,
            this.options.ownerLeaseTtlMs,
            claimSignal,
            this.isolationHost
          )),
        remainingTimeoutMs(timeoutStartedAtMs, this.options.ownerLeaseRenewTimeoutMs),
        signal
      ).catch((error: unknown) => {
        if (signal?.aborted === true || error instanceof OwnerLeaseRenewTimeoutError) throw error;
        return this.confirmOwnerLease(error, timeoutStartedAtMs, signal);
      });
      signal?.throwIfAborted();
      if (claim.kind !== 'conflict') return claim;
      const confirmed = await this.confirmOwnerLease(
        new ZLinkOwnerLeaseClaimError(claim.kind),
        timeoutStartedAtMs,
        signal
      );
      signal?.throwIfAborted();
      return confirmed;
    } catch (error) {
      if (signal?.aborted === true && request !== undefined) {
        await this.cleanupCancelledStartupClaim(request, shutdownSignal?.());
      }
      throw error;
    }
  }

  private async confirmOwnerLease(
    originalError: unknown,
    timeoutStartedAtMs: number,
    signal?: AbortSignal
  ): Promise<
    Extract<Awaited<ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']>>, { kind: 'claimed' }>
  > {
    const timeoutMs = remainingTimeoutMs(timeoutStartedAtMs, this.options.ownerLeaseRenewTimeoutMs);
    if (timeoutMs <= 0) throw originalError;
    let confirmed: Awaited<ReturnType<ZLinkLocationRuntime['readClaimedOwnerLease']>>;
    try {
      confirmed = await withTimeout(
        async (readSignal) => {
          const lease = await this.readClaimedOwnerLease(readSignal);
          if (lease !== undefined)
            await this.stores.locationStore.confirmIsolation?.(
              lease.token,
              this.isolationHost,
              readSignal
            );
          return lease;
        },
        timeoutMs,
        signal
      );
    } catch (confirmationError) {
      if (signal?.aborted === true) throw confirmationError;
      this.observeStoreOutage(confirmationError);
      this.recordFailure(errorMessage(confirmationError));
      throw originalError instanceof ZLinkOwnerLeaseClaimError ? originalError : confirmationError;
    }
    if (confirmed === undefined) {
      throw originalError;
    }
    return {
      kind: 'claimed',
      token: confirmed.token,
      leaseExpiresAt: confirmed.leaseExpiresAt,
      storeNow: confirmed.storeNow
    };
  }

  private async cleanupCancelledStartupClaim(
    request: ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']>,
    stopSignal: AbortSignal | undefined
  ): Promise<void> {
    try {
      try {
        await withTimeout(() => request, undefined, stopSignal);
      } catch (error) {
        stopSignal?.throwIfAborted();
        if (!isAbortError(error)) this.recordFailure(errorMessage(error));
      }
      const confirmed = await withTimeout(
        (readSignal) => this.readClaimedOwnerLease(readSignal),
        undefined,
        stopSignal
      );
      if (confirmed !== undefined) {
        await withTimeout(
          (releaseSignal) =>
            this.stores.ownerLeaseStore.releaseOwnerLease(confirmed.token, releaseSignal),
          undefined,
          stopSignal
        );
      }
    } catch (error) {
      // #5996: when stopSignal is aborted, emit location.startup_claim_cleanup_abandoned here
      this.recordFailure(errorMessage(error));
      throw new ZLinkOwnerCleanupError(error);
    }
  }

  private async readClaimedOwnerLease(signal?: AbortSignal) {
    const lease = await this.stores.ownerLeaseStore.readOwnerLease(this.ownerId, signal);
    return lease.kind === 'found' && lease.token.ownerId === this.ownerId ? lease : undefined;
  }

  private observeStoreOutage(error: unknown, signal?: AbortSignal): void {
    if (!this.started || !isIndeterminateLocationStoreFailure(error, signal)) return;
    const lease = this.lastSuccessfulLease;
    if (lease === undefined) return;
    const cutoffMs = this.retentionCutoffMs(lease);
    const previous = this.storeOutage;
    const startedAtMs = this.monotonicNowMs();
    if (previous?.discarded === false) {
      // Renewing the token of this outage gives its objects another episode. A new token keeps the
      // original T until every object is confirmed.
      if (lease === previous.lease || !sameOwnerToken(lease.owner, previous.lease.owner)) return;
      previous.startedAtMs = startedAtMs;
      previous.lease = lease;
      // A confirmation that began before this failure must not settle the object. An open gate stays
      // open until the new T; a closed one waits for the confirmation.
      for (const [execution, record] of previous.retained)
        previous.retained.set(execution, {
          recover: record.recover,
          lease: this.outageAllowsExecution(previous, execution) ? lease : record.lease
        });
      // An object that is moving now is confirmed after it settles.
      previous.recovered.clear();
    } else {
      if (previous !== undefined && cutoffMs <= previous.cutoffMs) return;
      this.storeOutage = {
        startedAtMs,
        lease,
        cutoffMs,
        discarded: false,
        retained: new Map(),
        recovered: new Map()
      };
    }
    this.retainSteadyExecutions(this.storeOutage!);
    this.scheduleOwnerDeadlines();
  }

  /** `T` of location runtime §5.1, measured from the start of the successful renewal request. */
  private retentionCutoffMs(lease: ZLinkSuccessfulLease): number {
    return this.options.storeOutageRetention
      ? lease.startedAtMs +
          this.options.ownerLeaseTtlMs +
          2 * this.options.ownerLeaseFencingMarginMs
      : lease.admissionDeadlineMs;
  }

  private retainSteadyExecutions(outage: ZLinkStoreOutage): void {
    for (const [owner, { steadyReady, captureRecovery }] of this.executions) {
      if (outage.retained.has(owner) || !steadyReady()) continue;
      outage.retained.set(owner, {
        recover: captureRecovery?.(new WeakRef(owner)),
        lease: outage.lease
      });
    }
  }

  /**
   * An object that was moving when the outage began is not retained. Once it settled on this host,
   * the next lease of the same token confirms it like the retained ones.
   */
  private confirmSettledExecutions(outage: ZLinkStoreOutage, lease: ZLinkSuccessfulLease): void {
    for (const [owner, { steadyReady, captureRecovery }] of this.executions) {
      if (outage.retained.has(owner) || outage.recovered.has(owner) || !steadyReady()) continue;
      const recover = captureRecovery?.(new WeakRef(owner));
      if (recover !== undefined) outage.retained.set(owner, { recover, lease });
    }
  }

  private scheduleOwnerDeadlines(): void {
    if (this.ownerDeadlineTimer !== undefined) this.clearTimer(this.ownerDeadlineTimer);
    this.ownerDeadlineTimer = undefined;
    if (!this.started) return;
    const now = this.monotonicNowMs();
    if (this.ownerLeaseDeadlineMs === undefined || now >= this.ownerLeaseDeadlineMs)
      this.ownerAdmissionClosed = true;
    this.notifyOwnerAdmissionState();
    this.latchStoreOutage();
    let next = this.ownerAdmissionClosed ? undefined : this.ownerLeaseDeadlineMs;
    const outage = this.storeOutage;
    if (outage !== undefined && !outage.discarded)
      next = next === undefined ? outage.cutoffMs : Math.min(next, outage.cutoffMs);
    if (next === undefined) return;
    // Admission expiry and retention expiry share the existing one-shot reservation.
    this.ownerDeadlineTimer = this.setTimer(
      () => {
        this.ownerDeadlineTimer = undefined;
        this.scheduleOwnerDeadlines();
      },
      Math.max(0, next - now)
    );
  }

  private latchStoreOutage(): void {
    const outage = this.storeOutage;
    if (outage === undefined || outage.discarded || this.monotonicNowMs() < outage.cutoffMs) return;
    outage.discarded = true;
    for (const execution of outage.retained.keys()) this.discardSteadyExecution(execution);
    outage.retained.clear();
  }

  private recordSuccessfulLease(
    startedAtMs: number,
    owner: ZLinkLocationOwnerToken,
    renewal: boolean
  ): void {
    const previous = this.lastSuccessfulLease;
    if (previous === undefined || startedAtMs >= previous.startedAtMs) {
      this.lastSuccessfulLease = {
        startedAtMs,
        admissionDeadlineMs: this.ownerLeaseDeadlineMs!,
        owner
      };
    }
    // A completion applied at T cannot undo expiry even if its callback runs first.
    this.latchStoreOutage();
    const outage = this.storeOutage;
    if (renewal && outage?.discarded === false && sameOwnerToken(owner, outage.lease.owner)) {
      outage.cutoffMs = this.retentionCutoffMs(this.lastSuccessfulLease!);
      if (previous !== undefined) this.confirmSettledExecutions(outage, previous);
      this.scheduleOwnerDeadlines();
      this.endStoreOutage();
    }
    this.wakeExecution();
  }

  private setOwnerLeaseDeadline(
    requestStartedAtMs: number,
    requestCompletedAtMs: number,
    leaseExpiresAt: Date,
    storeNow: Date
  ): void {
    // Before the next lease the passed deadline itself keeps the objects closed. This lease replaces
    // the deadline, so the outage keeps the lease whose deadline passed.
    if (this.storeOutage !== undefined && !this.ownerLeaseUsable)
      this.storeOutage.expiredLease = this.lastSuccessfulLease;
    const roundTripMs = Math.max(0, requestCompletedAtMs - requestStartedAtMs);
    const remainingTtlMs = Math.max(0, leaseExpiresAt.getTime() - storeNow.getTime());
    // The Store's remaining TTL is measured at an unknown point during the
    // request. Subtract the full observed round trip and the fencing margin
    // so local eligibility cannot outlive the conservative pre-request bound.
    this.ownerLeaseDeadlineMs =
      requestCompletedAtMs +
      Math.max(0, remainingTtlMs - roundTripMs - this.options.ownerLeaseFencingMarginMs);
    this.ownerAdmissionClosed =
      this.lastOwnerToken !== undefined || requestCompletedAtMs >= this.ownerLeaseDeadlineMs;
    this.scheduleOwnerDeadlines();
    this.notifyOwnerAdmissionState();
  }

  async publishDraining(signal?: AbortSignal): Promise<boolean> {
    try {
      const peers = await this.stores.peerStore.listPeers({}, signal);
      for (const peer of peers) {
        if (peer.ownerId !== this.ownerId || peer.draining) continue;
        const result = await this.stores.peerStore.updatePeer(
          { ...peer, draining: true },
          ZLinkLocationWriteIntent.Renew,
          signal
        );
        if (result.status !== ZLinkLocationWriteStatus.Stored) return false;
      }
      return true;
    } catch (error) {
      this.recordFailure(errorMessage(error));
      return false;
    }
  }

  async writeMeshNode(
    descriptor: Omit<ZLinkMeshNodeDescriptor, 'ownerId' | 'leaseGeneration' | 'updatedAt'>,
    intent: ZLinkMeshNodeWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const owner = this.ownerToken;
    if (owner === undefined) {
      throw new Error('MeshNode descriptor write requires a claimed owner token.');
    }
    const stamped: ZLinkMeshNodeDescriptor = {
      ...descriptor,
      ownerId: owner.ownerId,
      leaseGeneration: owner.leaseGeneration,
      // The canonical opaque descriptor carries the time of this write.
      // It is part of the stored envelope, so it must be stamped before
      // handing the descriptor to the provider rather than only on the
      // in-process result after the write completes.
      updatedAt: new Date()
    };
    const submit = (writeIntent: ZLinkMeshNodeWriteIntent) =>
      this.guardWrite(() =>
        this.writeDescriptor(
          (writeSignal) =>
            this.stores.locationStore.updateMeshNode(stamped, writeIntent, writeSignal),
          signal
        )
      );
    const publication = submit(intent).then((result) => {
      if (
        (intent === ZLinkLocationWriteIntent.Renew ||
          intent === ZLinkInternalMeshNodeWriteIntent.FixedRidRenew) &&
        (result.status === ZLinkLocationWriteStatus.RejectedConflict ||
          result.status === ZLinkLocationWriteStatus.IgnoredStale)
      ) {
        return submit(
          intent === ZLinkInternalMeshNodeWriteIntent.FixedRidRenew
            ? ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
            : ZLinkInternalMeshNodeWriteIntent.RecoveryClaim
        );
      }
      return result;
    });
    this.recoverPublishedExecutions(stamped.meshName, owner, publication, signal);
    const result = await publication;
    this.notifyIfStale(
      result,
      ZLinkLocationKind.Peer,
      `${descriptor.meshName}\0${String(descriptor.rid)}`
    );
    return result;
  }

  async writePeer(
    peer: ZLinkPeerLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    zlinkLocationAutoConnectTypeName(peer.autoConnectType);
    zlinkLocationRoleName(peer.role);
    // Normalize on write, not just on listPeerLocations()'s read: the row
    // key is derived from this same endpoint, and a caller round-tripping a
    // row it just read (e.g. to remove it) must compute the same key the
    // row was stored under.
    const normalizedEndpoint = normalizeEndpoint(peer.endpoint);
    const stamped = { ...peer, endpoint: normalizedEndpoint, ownerId: this.ownerId };
    const result = await this.guardWrite(() =>
      this.writeDescriptor(
        (writeSignal) => this.stores.peerStore.updatePeer(stamped, intent, writeSignal),
        signal
      )
    );
    const key: ZLinkPeerLocationKey = {
      autoConnectType: peer.autoConnectType,
      meshName: peer.meshName,
      role: peer.role,
      nodeRid: peer.nodeRid,
      endpoint: normalizedEndpoint
    };
    const rowKey = ZLinkLocationKeyCodec.encodePeerKey(key);
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      this.events?.peerRowUpdated(
        { kind: ZLinkLocationKind.Peer, key },
        { ...stamped, generation: result.generation, updatedAt: result.updatedAt }
      );
    }
    this.notifyIfStale(result, ZLinkLocationKind.Peer, rowKey);
    return result;
  }

  async writeSpot(
    spot: ZLinkSpotLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const owner = this.ownerToken;
    if (owner === undefined) throw new Error('Spot location write requires a claimed owner token.');
    const stamped = { ...spot, ownerId: owner.ownerId, leaseGeneration: owner.leaseGeneration };
    const result = await this.guardWrite(() =>
      this.stores.spotStore.updateSpot(stamped, intent, signal)
    );
    const key = { meshName: spot.meshName, spotId: spot.spotId };
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      this.events?.spotRowUpdated(key, { ...stamped, updatedAt: result.updatedAt });
    }
    this.notifyIfStale(result, ZLinkLocationKind.Spot, ZLinkLocationKeyCodec.encodeSpotKey(key));
    return result;
  }

  async writeActor(
    actor: ZLinkActorLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const owner = this.ownerToken;
    if (owner === undefined)
      throw new Error('Actor location write requires a claimed owner token.');
    const stamped = {
      ...actor,
      actorType: actor.actorType,
      ownerId: owner.ownerId,
      leaseGeneration: owner.leaseGeneration
    };
    const result = await this.guardWrite(() =>
      this.stores.actorStore.updateActor(stamped, intent, signal)
    );
    const key = { meshName: stamped.meshName, actorId: stamped.actorId };
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      this.events?.actorRowUpdated(key, { ...stamped, updatedAt: result.updatedAt });
    }
    this.notifyIfStale(result, ZLinkLocationKind.Actor, ZLinkLocationKeyCodec.encodeActorKey(key));
    return result;
  }

  async writeRoute(
    route: ZLinkRouteLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const stamped = { ...route, ownerId: this.ownerId };
    const result = await this.guardWrite(() =>
      this.stores.routeStore.updateRoute(stamped, intent, signal)
    );
    const key = { routeKind: route.routeKind, routeKey: route.routeKey };
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      this.events?.routeRowUpdated(key, {
        ...stamped,
        generation: result.generation,
        updatedAt: result.updatedAt
      });
    }
    this.notifyIfStale(result, ZLinkLocationKind.Route, ZLinkLocationKeyCodec.encodeRouteKey(key));
    return result;
  }

  async removePeer(
    key: ZLinkPeerLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const result = await this.guardWrite(() =>
      this.stores.peerStore.removePeer(
        key,
        { ownerId: this.ownerId, leaseGeneration: generation },
        signal
      )
    );
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      this.events?.peerRowRemoved({ kind: ZLinkLocationKind.Peer, key });
    }
    this.notifyIfStale(result, ZLinkLocationKind.Peer, ZLinkLocationKeyCodec.encodePeerKey(key));
    return result;
  }

  async removeSpot(
    key: ZLinkSpotLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    const status = await this.guardStatusWrite(() =>
      this.stores.spotStore.removeSpot(
        key,
        { ownerId: this.ownerId, leaseGeneration: generation },
        signal
      )
    );
    if (status === ZLinkLocationWriteStatus.Stored) {
      this.events?.spotRowRemoved(key);
    }
    this.notifyIfStaleStatus(
      status,
      ZLinkLocationKind.Spot,
      ZLinkLocationKeyCodec.encodeSpotKey(key)
    );
    return status;
  }

  async removeActor(
    key: ZLinkActorLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    const status = await this.guardStatusWrite(() =>
      this.stores.actorStore.removeActor(
        key,
        { ownerId: this.ownerId, leaseGeneration: generation },
        signal
      )
    );
    if (status === ZLinkLocationWriteStatus.Stored) {
      this.events?.actorRowRemoved(key);
    }
    this.notifyIfStaleStatus(
      status,
      ZLinkLocationKind.Actor,
      ZLinkLocationKeyCodec.encodeActorKey(key)
    );
    return status;
  }

  async removeRoute(
    key: ZLinkRouteLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    const result = await this.guardWrite(() =>
      this.stores.routeStore.removeRoute(
        key,
        { ownerId: this.ownerId, leaseGeneration: generation },
        signal
      )
    );
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      this.events?.routeRowRemoved(key);
    }
    this.notifyIfStale(result, ZLinkLocationKind.Route, ZLinkLocationKeyCodec.encodeRouteKey(key));
    return result;
  }

  async getStatus(): Promise<ZLinkLocationRuntimeStatus> {
    return {
      storeHealthy: this.lastError === undefined,
      watchEnabled: false,
      pollingIntervalMs: this.options.pollingIntervalMs,
      lastRefreshAt: this.ownerLeaseRenewedAt,
      lastError: this.lastError,
      ownerLeaseHealthy: this.ownerLeaseUsable,
      ownerLeaseRenewedAt: this.ownerLeaseRenewedAt
    };
  }

  reportDiscoveryFailure(error: unknown): void {
    this.recordFailure(errorMessage(error));
  }

  async listPeerLocations(
    filter: ZLinkPeerLocationFilter,
    signal?: AbortSignal
  ): Promise<readonly ZLinkPeerLocation[]> {
    const rows = await this.stores.peerStore.listPeers(filter, signal);
    const live = await this.liveRows.filter(
      rows,
      (row, signal) => this.leaseTracker.isOwnerLive(row.ownerId, signal),
      signal
    );
    // Location Store rows may have been written before this process adopted
    // the endpoint-notation policy, or by another language/version's writer.
    // Normalize on read so every comparison downstream sees the canonical
    // form regardless of what the store actually holds.
    return live.map((row) => ({ ...row, endpoint: normalizeEndpoint(row.endpoint) }));
  }

  async listLiveMeshNodes(
    meshName: string,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    const rows = await listAllMeshNodeDescriptors(this.stores.locationStore, meshName, signal);
    const live = await this.liveRows.filter(
      rows,
      (row, signal) => this.leaseTracker.isOwnerTokenLive(row, signal),
      signal
    );
    return live.map((row) => ({ ...row, endpoint: normalizeEndpoint(row.endpoint) }));
  }

  /** Remaining exact owner lease from the same tracker that filters live descriptors. */
  remainingOwnerTokenLeaseMs(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<number> {
    return this.leaseTracker.remainingOwnerTokenLeaseMs(owner, signal);
  }

  async listMeshNodeDescriptors(
    meshName: string,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> {
    const rows = await this.stores.locationStore.listMeshNodes(
      meshName,
      this.pageRequest(page),
      signal
    );
    const live = await this.liveRows.filter(
      rows.items,
      (row, signal) => this.leaseTracker.isOwnerTokenLive(row, signal),
      signal
    );
    return {
      items: live.map((row) => ({ ...row, endpoint: normalizeEndpoint(row.endpoint) })),
      continuationToken: rows.continuationToken
    };
  }

  async listSpotLocations(
    filter: ZLinkSpotLocationFilter,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkSpotLocation>> {
    const queryStore = this.stores.spotStore as ZLinkSpotLocationStore &
      Partial<ZLinkSpotLocationQueryStore>;
    if (queryStore.listSpots === undefined) {
      throw new Error(
        'The configured Spot location store does not provide operational list queries.'
      );
    }
    const rows = await queryStore.listSpots(filter, this.pageRequest(page), signal);
    return {
      items: await this.liveRows.filter(
        rows.items,
        (row, signal) => this.leaseTracker.isOwnerTokenLive(row, signal),
        signal
      ),
      continuationToken: rows.continuationToken
    };
  }

  async listActorLocations(
    filter: ZLinkActorLocationFilter,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkActorLocation>> {
    const queryStore = this.stores.actorStore as ZLinkActorLocationStore &
      Partial<ZLinkActorLocationQueryStore>;
    if (queryStore.listActors === undefined) {
      throw new Error(
        'The configured Actor location store does not provide operational list queries.'
      );
    }
    const rows = await queryStore.listActors(filter, this.pageRequest(page), signal);
    return {
      items: await this.liveRows.filter(
        rows.items,
        (row, signal) => this.leaseTracker.isOwnerTokenLive(row, signal),
        signal
      ),
      continuationToken: rows.continuationToken
    };
  }

  async listObjectLocations(
    filter: ZLinkLocationObjectFilter,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkLocationObjectEntry>> {
    const normalizedPage = this.pageRequest(page);
    const pageSize = normalizedPage.pageSize;
    const requestedCursor = normalizedPage.continuationToken;
    let cursor =
      requestedCursor === undefined ? undefined : PublicAuthorityScanCursor.from(requestedCursor);
    const items: ZLinkLocationObjectEntry[] = [];
    const itemRows: { start: PublicAuthorityScanCursor | undefined; rows: number }[] = [];
    let encodedItemsBytes = 0;
    const prefix = filter.objectKind === 'actor' ? 'zla1:a:' : 'zla1:s:';
    for (;;) {
      const batchCursor = cursor;
      const result = await this.stores.authorityStore.listAuthorities(
        prefix,
        batchCursor,
        pageSize - items.length,
        signal
      );
      if (result.kind === 'scanExpired') {
        throw new Error('The authority query snapshot expired.');
      }
      let index = 0;
      for (; index < result.items.length && items.length < pageSize; index++) {
        const entry = result.items[index]!;
        const identity = decodeAuthorityKey(entry.key);
        const allocation = entry.snapshot.allocation;
        if (
          allocation.objectKind !== filter.objectKind ||
          (filter.stableType !== undefined && allocation.stableType !== filter.stableType) ||
          (filter.meshName !== undefined && allocation.descriptor.meshName !== filter.meshName)
        )
          continue;
        const live =
          (await this.liveRows.resolve(
            entry,
            (candidate, signal) =>
              this.leaseTracker.isOwnerTokenLive(
                {
                  ownerId: candidate.snapshot.ownerId,
                  leaseGeneration: candidate.snapshot.ownerLeaseGeneration
                },
                signal
              ),
            signal
          )) !== undefined;
        const projected = this.objectLocationEntry(identity.globalId, entry.snapshot, live);
        const entryBytes = this.encodedObjectSize(projected);
        const candidateItemsBytes = encodedItemsBytes + entryBytes;
        const continuation = result.nextCursor?.encoded;
        if (!this.encodedObjectPageFits(candidateItemsBytes, items.length + 1, continuation)) {
          if (items.length === 0)
            throw new Error('The encoded object location entry exceeds 4 MiB.');
          break;
        }
        items.push(projected);
        itemRows.push({ start: batchCursor, rows: index + 1 });
        encodedItemsBytes = candidateItemsBytes;
      }
      cursor = result.nextCursor;
      if (index < result.items.length) {
        if (index === 0) cursor = batchCursor;
        else {
          const consumed = await this.stores.authorityStore.listAuthorities(
            prefix,
            batchCursor,
            index,
            signal
          );
          if (consumed.kind === 'scanExpired')
            throw new Error('The authority query snapshot expired.');
          cursor = consumed.nextCursor;
        }
        while (!this.encodedObjectPageFits(encodedItemsBytes, items.length, cursor?.encoded)) {
          encodedItemsBytes -= this.encodedObjectSize(items.pop()!);
          const position = itemRows.pop()!;
          if (items.length === 0)
            throw new Error('The encoded object location entry exceeds 4 MiB.');
          if (position.rows === 1) {
            cursor = position.start;
            continue;
          }
          const prior = await this.stores.authorityStore.listAuthorities(
            prefix,
            position.start,
            position.rows - 1,
            signal
          );
          if (prior.kind === 'scanExpired') {
            throw new Error('The authority query snapshot expired.');
          }
          cursor = prior.nextCursor;
        }
        return { items, continuationToken: cursor?.encoded };
      }
      if (items.length >= pageSize || cursor === undefined) {
        return { items, continuationToken: cursor?.encoded };
      }
    }
  }

  private encodedObjectPageFits(
    encodedItemsBytes: number,
    itemCount: number,
    continuationToken: string | undefined
  ): boolean {
    return (
      Buffer.byteLength('{"items":[') +
        encodedItemsBytes +
        Math.max(0, itemCount - 1) +
        Buffer.byteLength(']') +
        (continuationToken === undefined
          ? 0
          : Buffer.byteLength(`,"continuationToken":${JSON.stringify(continuationToken)}`)) +
        1 <=
      4 * 1024 * 1024
    );
  }

  private encodedObjectSize(entry: ZLinkLocationObjectEntry): number {
    return Buffer.byteLength(
      `{"globalId":${JSON.stringify(entry.globalId)},"objectGeneration":${entry.objectGeneration.toString()},` +
        `"meshName":${JSON.stringify(entry.meshName)},"nodeRid":${JSON.stringify(entry.nodeRid.toString())},` +
        `"state":${JSON.stringify(entry.state)},"stableType":${JSON.stringify(entry.stableType)}}`
    );
  }

  async findActorLocation(
    actorId: import('../../contracts').ActorId,
    signal?: AbortSignal
  ): Promise<ZLinkLocationObjectEntry | undefined> {
    return await this.findObjectLocation('actor', String(actorId), signal);
  }

  async findSpotLocation(
    spotId: import('../../contracts').SpotId,
    signal?: AbortSignal
  ): Promise<ZLinkLocationObjectEntry | undefined> {
    const found = await this.stores.authorityStore.readAuthority(
      encodeAuthorityKey('user_spot', String(spotId)),
      signal
    );
    if (found.kind === 'missing' || found.allocation.objectKind === 'actor') return undefined;
    const live =
      (await this.liveRows.resolve(
        found,
        (snapshot, signal) =>
          this.leaseTracker.isOwnerTokenLive(
            { ownerId: snapshot.ownerId, leaseGeneration: snapshot.ownerLeaseGeneration },
            signal
          ),
        signal
      )) !== undefined;
    return this.objectLocationEntry(String(spotId), found, live);
  }

  private async findObjectLocation(
    kind: 'actor' | 'user_spot',
    globalId: string,
    signal?: AbortSignal
  ): Promise<ZLinkLocationObjectEntry | undefined> {
    const found = await this.stores.authorityStore.readAuthority(
      encodeAuthorityKey(kind, globalId),
      signal
    );
    if (found.kind === 'missing' || found.allocation.objectKind !== kind) return undefined;
    const live =
      (await this.liveRows.resolve(
        found,
        (snapshot, signal) =>
          this.leaseTracker.isOwnerTokenLive(
            { ownerId: snapshot.ownerId, leaseGeneration: snapshot.ownerLeaseGeneration },
            signal
          ),
        signal
      )) !== undefined;
    return this.objectLocationEntry(globalId, found, live);
  }

  private objectLocationEntry(
    globalId: string,
    snapshot: ZLinkAuthoritySnapshot,
    ownerLive: boolean
  ): ZLinkLocationObjectEntry {
    const allocation = snapshot.allocation;
    return {
      globalId,
      objectGeneration: snapshot.objectGeneration,
      meshName: allocation.descriptor.meshName,
      nodeRid: allocation.descriptor.rid,
      state: allocation.state === 'reserved' ? 'creating' : ownerLive ? 'ready' : 'unavailable',
      stableType: allocation.stableType
    };
  }

  async listRouteLocations(
    filter: ZLinkRouteLocationFilter,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkRouteLocation>> {
    const rows = await this.stores.routeStore.listRoutes(filter, this.pageRequest(page), signal);
    return {
      items: await this.liveRows.filter(
        rows.items,
        (row, signal) => this.leaseTracker.isOwnerLive(row.ownerId, signal),
        signal
      ),
      continuationToken: rows.continuationToken
    };
  }

  async listTopology(
    filter: ZLinkLocationTopologyFilter,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkLocationTopologyEntry>> {
    const entries: ZLinkLocationTopologyEntry[] = [];
    for (const meshName of this.meshNamesOf(filter.meshName)) {
      for (const descriptor of await listAllMeshNodeDescriptors(
        this.stores.locationStore,
        meshName,
        signal,
        this.options.listPageSize
      )) {
        const live = await this.leaseTracker.isOwnerTokenLive(descriptor, signal);
        const entry: ZLinkLocationTopologyEntry = {
          meshName: descriptor.meshName,
          nodeRid: descriptor.rid,
          endpoint: descriptor.endpoint,
          //  Spec 13 §365는 relocate가 unit seal을 마치면 source가 draining으로
          //  넘어간다고 정하고, §409는 draining node가 새 placement target이 되지
          //  않는다고 정한다. Host lifecycle의 `Draining`만 보면 relocate로 빠지는
          //  node가 계속 accepting으로 보인다.
          draining:
            descriptor.state === ZLinkFrameworkRuntimeState.Draining ||
            descriptor.state === ZLinkFrameworkRuntimeState.Relocating ||
            descriptor.state === ZLinkFrameworkRuntimeState.Relocated,
          state: live ? ZLinkLocationTopologyState.Ready : ZLinkLocationTopologyState.Lost,
          updatedAt: descriptor.updatedAt
        };
        if (
          (filter.nodeRid === undefined || entry.nodeRid === filter.nodeRid) &&
          (filter.state === undefined || entry.state === filter.state)
        ) {
          entries.push(entry);
        }
      }
    }
    return this.pageInMemory(entries, page);
  }

  private pageRequest(
    page: ZLinkPageRequest | undefined
  ): ZLinkPageRequest & { readonly pageSize: number } {
    return page?.pageSize === undefined
      ? { ...page, pageSize: this.options.listPageSize }
      : (page as ZLinkPageRequest & { readonly pageSize: number });
  }

  async listServiceSummaries(
    filter: ZLinkLocationServiceSummaryFilter,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkLocationServiceSummary>> {
    const summaries: ZLinkLocationServiceSummary[] = [];
    for (const meshName of this.meshNamesOf(filter.meshName)) {
      const descriptors = await listAllMeshNodeDescriptors(
        this.stores.locationStore,
        meshName,
        signal,
        this.options.listPageSize
      );
      if (descriptors.length === 0) continue;
      const live = await this.liveRows.filter(
        descriptors,
        (row, signal) => this.leaseTracker.isOwnerTokenLive(row, signal),
        signal
      );
      summaries.push({
        meshName,
        totalCount: descriptors.length,
        readyCount: live.length,
        errorCount: 0,
        stoppedCount: descriptors.length - live.length,
        lastUpdatedAt: descriptors.reduce(
          (latest, row) => (row.updatedAt > latest ? row.updatedAt : latest),
          descriptors[0].updatedAt
        )
      });
    }
    return this.pageInMemory(summaries, page);
  }

  private meshNamesOf(meshName: string | undefined): readonly string[] {
    return meshName === undefined ? this.meshNames : [meshName];
  }

  private pageInMemory<T>(
    entries: readonly T[],
    page: ZLinkPageRequest | undefined
  ): ZLinkLocationPage<T> {
    const normalized = this.pageRequest(page);
    const parsedOffset = Number.parseInt(normalized.continuationToken ?? '0', 10);
    const offset = Number.isFinite(parsedOffset) && parsedOffset >= 0 ? parsedOffset : 0;
    const pageSize = normalized.pageSize;
    const items = entries.slice(offset, offset + pageSize);
    const nextOffset = offset + items.length;
    return {
      items,
      continuationToken: nextOffset < entries.length ? String(nextOffset) : undefined
    };
  }

  private scheduleHeartbeat(): void {
    if (!this.started) {
      return;
    }
    const scheduledAt = this.leaseOperationStartedAtMs + this.options.ownerLeaseRenewIntervalMs;
    const delayMs = Math.max(0, scheduledAt - this.monotonicNowMs());
    this.heartbeatTimer = this.setTimer(() => {
      this.heartbeatTimer = undefined;
      const lateness = Math.max(0, this.monotonicNowMs() - scheduledAt) / MILLISECONDS_PER_SECOND;
      for (const scope of this.leaseScopes) {
        this.metrics?.recordOwnerLeaseRenewLateness(lateness, scope.kind, scope.name);
      }
      if (
        this.ownerLeaseDeadlineMs !== undefined &&
        this.monotonicNowMs() >= this.ownerLeaseDeadlineMs
      ) {
        this.ownerLeaseHealthy = false;
        this.recordFailure('Owner lease expired before renewal completed.');
        for (const handler of this.ownerLeaseRenewalFailedHandlers) handler();
      }
      const renewal = this.renewOwnerLeaseOnce()
        .then(
          () => undefined,
          () => undefined
        )
        .finally(() => {
          if (this.heartbeatRenewal === renewal) {
            this.heartbeatRenewal = undefined;
          }
          this.scheduleHeartbeat();
        });
      this.heartbeatRenewal = renewal;
      void renewal;
    }, delayMs);
  }

  private async guardWrite(
    write: () => Promise<ZLinkLocationWriteResult>
  ): Promise<ZLinkLocationWriteResult> {
    try {
      return await write();
    } catch (error) {
      this.recordFailure(errorMessage(error));
      throw error;
    }
  }

  private async guardStatusWrite(
    write: () => Promise<ZLinkLocationWriteStatus>
  ): Promise<ZLinkLocationWriteStatus> {
    try {
      return await write();
    } catch (error) {
      this.recordFailure(errorMessage(error));
      throw error;
    }
  }

  notifyIfStale(result: ZLinkLocationWriteResult, kind: ZLinkLocationKind, key: string): void {
    if (result.status !== ZLinkLocationWriteStatus.IgnoredStale) {
      return;
    }
    for (const handler of this.ownershipLostHandlers) {
      handler({ kind, key });
    }
  }

  private notifyIfStaleStatus(
    status: ZLinkLocationWriteStatus,
    kind: ZLinkLocationKind,
    key: string
  ): void {
    if (status !== ZLinkLocationWriteStatus.IgnoredStale) {
      return;
    }
    for (const handler of this.ownershipLostHandlers) {
      handler({ kind, key });
    }
  }

  private recordFailure(message: string): void {
    this.ownerLeaseHealthy = false;
    this.lastError = message;
  }

  private recordOwnerLeaseRenewFailure(): void {
    for (const scope of this.leaseScopes) {
      this.metrics?.recordOwnerLeaseRenewFailure(scope.kind, scope.name);
    }
  }
}

function sameOwnerToken(
  left: ZLinkLocationOwnerToken | undefined,
  right: ZLinkLocationOwnerToken
): boolean {
  return left?.ownerId === right.ownerId && left.leaseGeneration === right.leaseGeneration;
}

async function withTimeout<T>(
  action: (signal?: AbortSignal) => Promise<T>,
  timeoutMs: number | undefined,
  signal?: AbortSignal
): Promise<T> {
  const timeoutController = timeoutMs === undefined ? undefined : new AbortController();
  const operationSignal =
    signal === undefined
      ? timeoutController?.signal
      : timeoutController === undefined
        ? signal
        : AbortSignal.any([signal, timeoutController.signal]);
  let timeout: ReturnType<typeof scheduleDeadline> | undefined;
  let abort: (() => void) | undefined;
  const deadline =
    timeoutMs === undefined
      ? undefined
      : new Promise<never>((_resolve, reject) => {
          timeout = scheduleDeadline(() => {
            const error = new OwnerLeaseRenewTimeoutError(timeoutMs);
            timeoutController!.abort(error);
            reject(error);
          }, timeoutMs);
          timeout.unref();
        });
  const cancellation =
    signal === undefined
      ? undefined
      : new Promise<never>((_resolve, reject) => {
          abort = () => reject(signal.reason);
          signal.addEventListener('abort', abort, { once: true });
        });
  try {
    signal?.throwIfAborted();
    const operation = action(operationSignal);
    if (deadline === undefined) {
      return cancellation === undefined
        ? await operation
        : await Promise.race([operation, cancellation]);
    }
    return await Promise.race(
      cancellation === undefined ? [operation, deadline] : [operation, deadline, cancellation]
    );
  } finally {
    if (timeout !== undefined) timeout.cancel();
    if (abort !== undefined) signal?.removeEventListener('abort', abort);
  }
}

class OwnerLeaseRenewTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Owner lease renewal exceeded ${timeoutMs}ms.`);
    this.name = 'OwnerLeaseRenewTimeoutError';
  }
}

function remainingTimeoutMs(timeoutStartedAtMs: number, timeoutMs: number): number {
  return Math.max(0, timeoutMs - (performance.now() - timeoutStartedAtMs));
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
