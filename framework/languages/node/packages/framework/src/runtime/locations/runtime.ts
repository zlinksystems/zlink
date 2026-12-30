import { StoreProviderLifetime } from './store-provider-lifetime';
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
import { ZLinkDescriptorPublicationUnconfirmedError } from './descriptor-publication';
import { ZLinkOwnerLeaseReleaseDelayPendingError } from './owner-lease-release-delay';
import { isIndeterminateLocationStoreFailure } from './location-store-failure';
import {
  listAllMeshNodeDescriptors,
  listAllNamespaceMeshNodeDescriptors
} from './location-store-pages';
import {
  ZLinkExecutionRight,
  type ZLinkStallConfirmation,
  type ZLinkStoreNews
} from './execution-right';
import { systemElapsedClock, type ZLinkElapsedClock } from './elapsed-time';
import { ZLinkObjectRole } from '../../contracts/Locations/Rows';
import {
  ZLinkInternalMeshNodeWriteIntent,
  type ZLinkMeshNodeWriteIntent,
  type ZLinkStoreFormatResult
} from './domain-store-contract';
import { isolationTimeoutMs, ownerLeaseReleaseWaitMs } from './location-time-rules';
import { MILLISECONDS_PER_SECOND } from '../diagnostics/runtime-metrics';
import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides,
  type ZLinkResolvedLocationOptions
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
import type { ZLinkExecutionRecovery, ZLinkOwnershipLostEvent } from './lifecycle-runtime';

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
  readonly elapsedClock?: ZLinkElapsedClock;
  readonly hostsObjects?: boolean;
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
  constructor(readonly kind: 'conflict' | 'generationExhausted' | 'storeChanged') {
    super(`Owner lease claim failed with '${kind}'.`);
    this.name = 'ZLinkOwnerLeaseClaimError';
  }
}

interface DiscardedAuthority {
  settled?: Promise<void> | 'failed';
  pending?: Promise<void>;
  readonly dispose: () => void;
}

export class ZLinkLocationRuntime implements ZLinkLocationRuntimeQuery {
  private currentOwnerId: string;
  get ownerId(): string {
    return this.currentOwnerId;
  }
  private readonly options: ZLinkResolvedLocationOptions;
  private readonly stores: ZLinkLocationRuntimeStores;
  private readonly events?: ZLinkLocationEventSink;
  private readonly setTimer: (callback: () => void, delayMs: number) => unknown;
  private readonly clearTimer: (handle: unknown) => void;
  private readonly monotonicNowMs: () => number;
  private readonly elapsedClock: ZLinkElapsedClock;
  private readonly liveRows: ZLinkLiveRowFilter;
  private readonly leaseTracker: ZLinkOwnerLeaseTracker;
  private readonly executionRight: ZLinkExecutionRight;
  private observedExecutionTerm = 0;
  private storeEpoch = 0;
  private currentStoreId?: string;
  private readonly executionTerms = new WeakMap<object, number>();
  private readonly executionRegisteredAtAttempt = new WeakMap<object, number>();
  private latestStartedAttempt = 0;
  private activeRenewalAttempt = 0;
  private inFlightRenewals = 0;
  private ownerLeaseTokenTerm?: number;
  private namespaceScanInFlight = false;
  private handlingStoreReplaced = false;
  private renewalKickScheduled = false;
  private notifyingExecutionRight = false;
  private executionRightNotificationPending = false;
  private readonly stallConfirmationHandlers = new Set<() => void>();
  private readonly storeReplacedHandlers = new Set<() => void>();
  private readonly ownershipLostHandlers = new Set<(event: ZLinkOwnershipLostEvent) => void>();
  private ownerLeaseRecoveryPublication?: (
    renewal: ZLinkOwnerLeaseRenewed,
    wasOwnerLeaseUsable: boolean
  ) => void;
  private readonly ownerLeaseRenewedHandlers = new Set<ZLinkOwnerLeaseRenewedHandler>();
  private readonly ownerLeaseRenewalFailedHandlers = new Set<() => void>();
  private readonly ownerLeaseEndedHandlers = new Set<() => void>();
  private heartbeatTimer: unknown;
  private heartbeatRenewal?: Promise<unknown>;
  private startupStop?: AbortController;
  private nodeRidValue?: RoutingId;
  private started = false;
  private renewalOnly = false;

  limitToRenewal(): void {
    this.renewalOnly = true;
  }

  stopRenewal(): void {
    this.endLeaseLifecycle();
  }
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
  private isolatedKeys: ReadonlySet<string> = new Set();
  private readonly isolationHost: IsolationHost;
  private readonly discardedExecutions = new WeakSet<object>();
  private readonly discardedAuthorities = new Map<
    ZLinkExecutionRecovery | { readonly key: ZLinkAuthorityKey },
    DiscardedAuthority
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
  private lastNotifiedOwnerAdmissionOpen = false;
  private readonly ownerAdmissionChangedHandlers = new Set<(open: boolean) => void>();
  private readonly executionWakes = new Set<() => void>();
  private readonly localDiscards = new Map<string, Set<Promise<void>>>();

  beginLocalDiscard(authorityKey: ZLinkAuthorityKey | string): () => void {
    const key = String(authorityKey);
    let resolveDetach!: () => void;
    const slot = new Promise<void>((resolve) => {
      resolveDetach = resolve;
    });
    let active = this.localDiscards.get(key);
    if (active === undefined) {
      active = new Set();
      this.localDiscards.set(key, active);
    }
    active.add(slot);
    let done = false;
    return () => {
      if (done) return;
      done = true;
      const current = this.localDiscards.get(key);
      if (current !== undefined) {
        current.delete(slot);
        if (current.size === 0) this.localDiscards.delete(key);
      }
      resolveDetach();
    };
  }

  awaitLocalDiscard(
    authorityKey: ZLinkAuthorityKey | string,
    signal?: AbortSignal
  ): Promise<void> | undefined {
    const active = this.localDiscards.get(String(authorityKey));
    if (active === undefined || active.size === 0) return undefined;
    signal?.throwIfAborted();
    const pending = [...active];
    if (signal === undefined) {
      return Promise.all(pending).then(() => undefined);
    }
    return new Promise<void>((resolve, reject) => {
      const abort = () => reject(signal.reason);
      signal.addEventListener('abort', abort, { once: true });
      Promise.all(pending).then(
        () => {
          signal.removeEventListener('abort', abort);
          resolve();
        },
        (error) => {
          signal.removeEventListener('abort', abort);
          reject(error);
        }
      );
    });
  }

  localDiscardSlotCount(): number {
    return this.localDiscards.size;
  }

  captureExecutionTerm(): number | undefined {
    return this.started ? this.executionRight.state().term : undefined;
  }

  checkExecutionTerm(createdIn: number): ZLinkExecutionDecision {
    return this.started ? this.executionRight.check(createdIn) : 'lost';
  }

  async waitForExecutionTerm(createdIn: number, signal?: AbortSignal): Promise<void> {
    for (;;) {
      signal?.throwIfAborted();
      const decision = this.checkExecutionTerm(createdIn);
      if (decision === 'allowed') return;
      if (decision === 'lost') throw this.executionFailure();
      await new Promise<void>((resolve, reject) => {
        const wake = () => {
          this.executionWakes.delete(wake);
          signal?.removeEventListener('abort', abort);
          resolve();
        };
        const abort = () => {
          this.executionWakes.delete(wake);
          reject(signal?.reason);
        };
        this.executionWakes.add(wake);
        signal?.addEventListener('abort', abort, { once: true });
        if (signal?.aborted === true) abort();
        else if (this.checkExecutionTerm(createdIn) !== 'paused') wake();
      });
    }
  }

  directNews(): ZLinkStoreNews | undefined {
    return this.executionRight.directNews();
  }

  hasStoreTimeReached(storeTime: Date): boolean {
    return this.executionRight.hasStoreTimeReached(storeTime);
  }

  get isStoreReachable(): boolean {
    return this.stores.locationStore.storeReachable ?? true;
  }

  confirmation(): ZLinkStallConfirmation | undefined {
    return this.executionRight.confirmation();
  }

  peerReady(connection: string): void {
    this.executionRight.peerReady(connection);
  }

  peerClosed(connection: string): void {
    this.executionRight.peerClosed(connection);
  }

  probeAcknowledged(
    connection: string,
    confirmation: number,
    news: ZLinkStoreNews | undefined
  ): void {
    this.executionRight.probeAcknowledged(connection, confirmation, news);
  }

  onStallConfirmation(handler: () => void): () => void {
    this.stallConfirmationHandlers.add(handler);
    return () => {
      this.stallConfirmationHandlers.delete(handler);
    };
  }

  onStoreReplaced(handler: () => void): () => void {
    this.storeReplacedHandlers.add(handler);
    return () => {
      this.storeReplacedHandlers.delete(handler);
    };
  }

  descriptorPublished(owner: ZLinkLocationOwnerToken): void {
    this.executionRight.descriptorPublished(owner);
  }

  trackExecution(
    owner: object,
    steadyReady: () => boolean,
    discard: (error: unknown) => void | Promise<void>,
    captureRecovery?: (reference: WeakRef<object>) => ZLinkExecutionRecovery | undefined,
    key?: ZLinkAuthorityKey,
    createdInTerm?: number
  ): void {
    if (key !== undefined && this.isolatedKeys.has(key.value)) {
      this.discardedExecutions.add(owner);
      this.wakeExecution();
      throw this.executionFailure();
    }
    const term = createdInTerm ?? this.executionRight.state().term;
    if (this.executionRight.check(term) === 'lost') {
      this.discardedExecutions.add(owner);
      this.wakeExecution();
      throw this.executionFailure();
    }
    if (!this.discardedExecutions.has(owner) && !this.executions.has(owner)) {
      this.executionTerms.set(owner, term);
      this.executionRegisteredAtAttempt.set(owner, this.latestStartedAttempt);
      this.executions.set(owner, { steadyReady, discard, captureRecovery, key });
    }
  }

  private canApplyIsolationScan(attempt?: number, deadlineMs?: number): boolean {
    if (!this.started) return false;
    if (attempt !== undefined && attempt < this.activeRenewalAttempt) return false;
    if (deadlineMs !== undefined && this.elapsedClock.monotonicMs() >= deadlineMs) return false;
    return true;
  }

  /**
   * Returns the keys that cannot be acknowledged yet. An acknowledgment certifies completed
   * disposal, including callbacks that were already running. The lease never waits for it.
   */
  private closeIsolatedAuthorities(
    keys: ReadonlySet<string>,
    attempt?: number,
    deadlineMs?: number
  ): ReadonlySet<string> {
    if (!this.canApplyIsolationScan(attempt, deadlineMs)) {
      if (!this.started) throw this.executionFailure();
      return keys;
    }
    this.isolatedKeys = keys;
    const unfinished = new Set<string>();
    if (keys.size === 0) return unfinished;
    for (const [recovery, record] of this.discardedAuthorities)
      if (record.settled === 'failed' && keys.has(recovery.key.value)) record.dispose();
    for (const [owner, execution] of this.executions) {
      const key =
        execution.key?.value ?? execution.captureRecovery?.(new WeakRef(owner))?.key.value;
      if (key === undefined || !keys.has(key)) continue;
      // Objects registered after this renewal started stay alive and are not acknowledged.
      const registeredAt = this.executionRegisteredAtAttempt.get(owner) ?? 0;
      if (attempt !== undefined && registeredAt >= attempt) {
        unfinished.add(key);
        continue;
      }
      if (!execution.steadyReady()) {
        // Admission ends immediately. Existing work must settle before disposal can be acknowledged.
        this.discardedExecutions.add(owner);
        this.wakeExecution();
        unfinished.add(key);
        continue;
      }
      this.discardExecution(owner);
    }
    for (const [recovery, record] of this.discardedAuthorities)
      if (record.settled !== undefined && keys.has(recovery.key.value))
        unfinished.add(recovery.key.value);
    if (!this.started) throw this.executionFailure();
    return unfinished;
  }

  forgetExecution(owner: object): void {
    this.executions.delete(owner);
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
    const authority =
      recovery ?? (execution.key === undefined ? undefined : { key: execution.key });
    const finished = () => {
      record.settled = undefined;
      if (authority !== undefined && recovery === undefined)
        this.discardedAuthorities.delete(authority);
    };
    // A failed local disposal never qualifies as settled authority cleanup.
    const failed = (error: unknown) => {
      record.settled = 'failed';
      this.lastError = errorMessage(error);
    };
    const dispose = () => {
      try {
        const settled = execution.discard(this.executionFailure());
        if (settled === undefined) return finished();
        record.settled = settled;
        void settled.then(finished, failed);
      } catch (error) {
        failed(error);
      }
    };
    const record: DiscardedAuthority = { dispose };
    if (authority !== undefined) this.discardedAuthorities.set(authority, record);
    dispose();
  }

  discardSteadyExecution(owner: object): boolean {
    if (this.executions.get(owner)?.steadyReady() !== true) return false;
    this.discardExecution(owner);
    return true;
  }

  private discardAllExecutions(): void {
    for (const execution of [...this.executions.keys()]) this.discardExecution(execution);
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

  executionDecision(owner: object | undefined, wake?: () => void): ZLinkExecutionDecision {
    if (!this.started) return 'lost';
    if (owner !== undefined && this.discardedExecutions.has(owner)) return 'lost';
    let decision: ZLinkExecutionDecision;
    if (owner === undefined) {
      decision = this.executionRight.state().open ? 'allowed' : 'paused';
    } else {
      const createdIn = this.executionTerms.get(owner);
      decision =
        createdIn !== undefined
          ? this.executionRight.check(createdIn)
          : this.executionRight.state().open
            ? 'allowed'
            : 'paused';
    }
    if (decision === 'paused' && wake !== undefined) this.executionWakes.add(wake);
    return decision;
  }

  get boundExecutionUsable(): boolean {
    return this.executionDecision(undefined) === 'allowed';
  }

  [inspectRuntime]() {
    const state = this.executionRight.state();
    return {
      executionRight: state,
      confirmation: this.executionRight.confirmation(),
      storeReachable: this.isStoreReachable
    };
  }

  ownerLeaseHealthy = false;
  ownerLeaseRenewedAt?: Date;
  lastError?: string;

  get ownerLeaseUsable(): boolean {
    return (
      this.started &&
      this.ownerToken !== undefined &&
      this.ownerLeaseTokenTerm === this.executionRight.state().term
    );
  }

  get ownerAdmissionOpen(): boolean {
    return this.started && this.executionRight.state().open;
  }

  /**
   * The last state delivered to `onOwnerAdmissionChanged` listeners.
   */
  get announcedOwnerAdmissionOpen(): boolean {
    return this.lastNotifiedOwnerAdmissionOpen;
  }

  onOwnerAdmissionChanged(listener: (open: boolean) => void): () => void {
    this.ownerAdmissionChangedHandlers.add(listener);
    return () => {
      this.ownerAdmissionChangedHandlers.delete(listener);
    };
  }

  onOwnerLeaseEnded(listener: () => void): () => void {
    this.ownerLeaseEndedHandlers.add(listener);
    return () => {
      this.ownerLeaseEndedHandlers.delete(listener);
    };
  }

  private notifyOwnerLeaseEnded(): void {
    for (const listener of [...this.ownerLeaseEndedHandlers]) {
      try {
        listener();
      } catch {
        // Isolate listener failures so lease end notifications always reach all listeners.
      }
    }
  }

  private onExecutionRightChanged(): void {
    if (this.notifyingExecutionRight) {
      this.executionRightNotificationPending = true;
      return;
    }
    this.notifyingExecutionRight = true;
    try {
      do {
        this.executionRightNotificationPending = false;
        const state = this.executionRight.state();
        if (state.term !== this.observedExecutionTerm) {
          this.observedExecutionTerm = state.term;
          this.discardAllExecutions();
          this.notifyOwnerLeaseEnded();
        }
        this.scheduleOwnerDeadlines();
        this.notifyOwnerAdmissionState();
        this.wakeExecution();
        const confirmation = this.executionRight.confirmation();
        if (confirmation !== undefined) {
          for (const handler of [...this.stallConfirmationHandlers]) {
            try {
              handler();
            } catch {
              // Isolate listener failures so stall confirmation never blocks peer probes.
            }
          }
          if (confirmation.renewalNeeded && this.started && !this.renewalKickScheduled) {
            this.scheduleConfirmationRenewalKick();
          }
        }
      } while (this.hasPendingExecutionRightNotification());
    } finally {
      this.notifyingExecutionRight = false;
    }
  }

  private hasPendingExecutionRightNotification(): boolean {
    return this.executionRightNotificationPending;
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
    if (
      this.ownerToken === undefined ||
      owner.ownerId !== this.ownerToken.ownerId ||
      owner.leaseGeneration !== this.ownerToken.leaseGeneration
    )
      return;
    this.lastOwnerToken = undefined;
    this.executionRight.descriptorPublished(owner);
  }

  constructor(runtimeOptions: ZLinkLocationRuntimeOptions) {
    this.stores = runtimeOptions.stores;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...runtimeOptions.options };
    this.isolationHost = {
      releaseWaitMs: ownerLeaseReleaseWaitMs(this.options),
      close: (keys, attempt, deadlineMs) =>
        this.closeIsolatedAuthorities(keys, attempt, deadlineMs),
      canApply: (attempt, deadlineMs) => this.canApplyIsolationScan(attempt, deadlineMs)
    };
    this.currentOwnerId = runtimeOptions.ownerId ?? randomUUID().replaceAll('-', '');
    this.events = runtimeOptions.events;
    this.metrics = runtimeOptions.metrics;
    this.meshNames = [...new Set(runtimeOptions.meshNames ?? [])];
    this.leaseScopes =
      runtimeOptions.leaseScopes ?? this.meshNames.map((name) => ({ kind: 'mesh', name }));
    this.monotonicNowMs = runtimeOptions.monotonicNowMs ?? (() => performance.now());
    this.elapsedClock =
      runtimeOptions.elapsedClock ??
      (runtimeOptions.monotonicNowMs !== undefined
        ? { monotonicMs: this.monotonicNowMs, wallMs: this.monotonicNowMs }
        : systemElapsedClock);
    this.executionRight = new ZLinkExecutionRight({
      clock: this.elapsedClock,
      renewIntervalMs: this.options.ownerLeaseRenewIntervalMs,
      renewTimeoutMs: this.options.ownerLeaseRenewTimeoutMs,
      isolationTimeoutMs: isolationTimeoutMs(this.options),
      hostsObjects: runtimeOptions.hostsObjects ?? true,
      onChanged: () => this.onExecutionRightChanged()
    });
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
        monotonicNowMs: this.monotonicNowMs,
        hasStoreTimeReached: (storeTime) => this.executionRight.hasStoreTimeReached(storeTime)
      });
    this.liveRows = new ZLinkLiveRowFilter();
    this.stores.locationStore.setStoreObserver?.({
      storeIdentified: (storeIdHex) => {
        if (this.currentStoreId !== undefined && this.currentStoreId !== storeIdHex) {
          this.storeEpoch++;
        }
        this.currentStoreId = storeIdHex;
        this.executionRight.storeIdentified(storeIdHex);
      },
      storeAnswered: (storeIdHex, storeNow) =>
        this.executionRight.storeAnswered({ storeId: storeIdHex, storeNow }),
      storeReplaced: () => this.handleStoreReplaced()
    });
  }

  private handleStoreReplaced(): void {
    if (this.handlingStoreReplaced) return;
    this.handlingStoreReplaced = true;
    try {
      this.storeEpoch++;
      this.currentStoreId = undefined;
      const replacedOwnerId = this.currentOwnerId;
      this.executionRight.storeReplaced();
      this.stores.locationStore.forgetStore?.(replacedOwnerId);
      this.leaseTracker.clear();
      this.currentOwnerId = randomUUID().replaceAll('-', '');
      this.ownerToken = undefined;
      this.lastOwnerToken = undefined;
      this.ownerLeaseTokenTerm = undefined;
      this.previousLeaseGeneration = undefined;
      this.ownerLeaseHealthy = false;
      this.ownerLeaseRenewedAt = undefined;
      this.notifyOwnerLeaseEnded();
      for (const handler of [...this.storeReplacedHandlers]) {
        try {
          handler();
        } catch {
          // Isolate listener failures during Store replacement.
        }
      }
    } finally {
      this.handlingStoreReplaced = false;
    }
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
    this.ownerLeaseTokenTerm = undefined;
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
    return false;
  }

  async reclaimOwnerAuthorities(
    publication: Promise<void> = Promise.resolve(),
    signal?: AbortSignal
  ): Promise<void> {
    const owner = this.ownerToken;
    await publication;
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

    this.renewalOnly = false;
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
      if (this.heartbeatRenewal === claim) this.heartbeatRenewal = undefined;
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
    }
  }

  /**
   * Ends this lifecycle's owner lease use: no renewal or fresh claim starts after this point, so
   * owner cleanup releases the last token this lifecycle holds (Location runtime §11).
   */
  private endLeaseLifecycle(): void {
    this.started = false;
    this.ownerLeaseTokenTerm = undefined;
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
    this.inFlightRenewals++;
    try {
      if (this.ownerToken === undefined) {
        if (this.renewalOnly) return false;
        return await this.claimFreshOwnerLease(signal, shutdownSignal);
      }

      const renewingOwner = this.ownerToken;
      const attempt = this.executionRight.startAttempt();
      this.latestStartedAttempt = attempt.number;
      this.activeRenewalAttempt = attempt.number;
      this.leaseOperationStartedAtMs = attempt.startedAt.monotonicMs;
      const deadlineMs = this.elapsedClock.monotonicMs() + this.options.ownerLeaseRenewTimeoutMs;
      try {
        const result = await withTimeout(
          (renewSignal) => {
            if (renewSignal !== undefined) StoreProviderLifetime.markRenewal(renewSignal);
            return this.stores.ownerLeaseStore.renewOwnerLease(
              renewingOwner,
              this.options.ownerLeaseTtlMs,
              renewSignal,
              this.isolationHost,
              attempt.number,
              deadlineMs
            );
          },
          this.options.ownerLeaseRenewTimeoutMs,
          signal
        );
        if (result.kind === 'storeChanged') {
          this.executionRight.attemptUnresolved(attempt);
          this.handleStoreReplaced();
          return false;
        }
        if (result.kind === 'unresolved') {
          this.executionRight.attemptUnresolved(attempt);
          return false;
        }
        if (result.kind === 'stale') {
          this.executionRight.renewalRefused(attempt, renewingOwner);
          if (this.ownerToken === renewingOwner) {
            this.lastOwnerToken = renewingOwner;
            this.ownerToken = undefined;
            this.ownerLeaseTokenTerm = undefined;
          }
          this.ownerLeaseHealthy = false;
          this.recordFailure('Owner lease token is stale.');
          this.notifyOwnerLeaseEnded();
          for (const handler of this.ownerLeaseRenewalFailedHandlers) handler();
          if (this.renewalOnly) return false;
          return await this.claimFreshOwnerLease(signal, shutdownSignal);
        }
        const wasOwnerLeaseUsable = this.ownerAdmissionOpen;
        this.executionRight.leaseRenewed(attempt, renewingOwner, {
          leaseExpiresAt: result.leaseExpiresAt,
          storeNow: result.storeNow
        });
        if (this.ownerToken !== renewingOwner) {
          return false;
        }
        this.ownerLeaseHealthy = true;
        this.ownerLeaseTokenTerm = this.executionRight.state().term;
        const previousStoreNow = this.ownerLeaseRenewedAt;
        this.ownerLeaseRenewedAt = result.storeNow;
        this.lastError = undefined;
        if (this.renewalOnly) return true;
        this.scheduleOtherObjectHostsScan(signal);
        this.notifyOwnerLeaseRenewed(result, wasOwnerLeaseUsable, previousStoreNow);
        return true;
      } catch (error) {
        this.executionRight.attemptUnresolved(attempt);
        if (signal?.aborted === true) throw error;
        this.recordOwnerLeaseRenewFailure();
        this.recordFailure(errorMessage(error));
        for (const handler of this.ownerLeaseRenewalFailedHandlers) handler();
        return false;
      }
    } finally {
      this.inFlightRenewals--;
      this.maybeScheduleConfirmationRenewal();
    }
  }

  private maybeScheduleConfirmationRenewal(): void {
    if (
      this.inFlightRenewals === 0 &&
      this.started &&
      this.heartbeatRenewal === undefined &&
      !this.renewalKickScheduled &&
      this.executionRight.confirmation()?.renewalNeeded === true
    ) {
      this.scheduleConfirmationRenewalKick();
    }
  }

  private scheduleConfirmationRenewalKick(): void {
    this.renewalKickScheduled = true;
    queueMicrotask(() => {
      this.renewalKickScheduled = false;
      if (
        !this.started ||
        this.heartbeatRenewal !== undefined ||
        this.inFlightRenewals > 0 ||
        this.executionRight.confirmation()?.renewalNeeded !== true
      )
        return;
      if (this.heartbeatTimer !== undefined) {
        this.clearTimer(this.heartbeatTimer);
        this.heartbeatTimer = undefined;
      }
      this.startHeartbeatRenewal();
    });
  }

  private async claimFreshOwnerLease(
    signal?: AbortSignal,
    shutdownSignal?: () => AbortSignal
  ): Promise<boolean> {
    if (!this.isStarted) return false;
    const attempt = this.executionRight.startAttempt();
    this.latestStartedAttempt = attempt.number;
    this.leaseOperationStartedAtMs = attempt.startedAt.monotonicMs;
    const timeoutStartedAtMs = performance.now();
    let enteredClaim = false;
    let claim: Awaited<ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']>>;
    try {
      let format: ZLinkStoreFormatResult = 'ready';
      const conversion = this.stores.locationStore.ensureStoreFormat;
      if (conversion !== undefined) {
        format = await withTimeout(
          (formatSignal) => conversion.call(this.stores.locationStore, formatSignal),
          remainingTimeoutMs(timeoutStartedAtMs, this.options.ownerLeaseRenewTimeoutMs),
          signal
        );
        signal?.throwIfAborted();
        if (!this.started) {
          this.executionRight.attemptUnresolved(attempt);
          return false;
        }
      }
      if (format === 'storeChanged') {
        this.executionRight.attemptUnresolved(attempt);
        this.handleStoreReplaced();
        return false;
      }
      if (remainingTimeoutMs(timeoutStartedAtMs, this.options.ownerLeaseRenewTimeoutMs) <= 0) {
        throw new OwnerLeaseRenewTimeoutError(this.options.ownerLeaseRenewTimeoutMs);
      }
      enteredClaim = true;
      claim = await this.claimOwnerLeaseWithConfirmation(
        attempt,
        timeoutStartedAtMs,
        signal,
        shutdownSignal
      );
    } catch (error) {
      this.executionRight.attemptUnresolved(attempt);
      if (signal?.aborted === true) {
        if (!enteredClaim) return false;
        throw error;
      }
      if (
        error instanceof ZLinkOwnerLeaseClaimError ||
        (!enteredClaim &&
          !(
            error instanceof OwnerLeaseRenewTimeoutError ||
            (error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.Unavailable)
          ))
      )
        throw error;
      this.recordOwnerLeaseRenewFailure();
      this.recordFailure(errorMessage(error));
      return false;
    }
    if (claim.kind === 'storeChanged') {
      this.executionRight.attemptUnresolved(attempt);
      this.handleStoreReplaced();
      return false;
    }
    if (claim.kind !== 'claimed') {
      this.executionRight.attemptUnresolved(attempt);
      const error = new ZLinkOwnerLeaseClaimError(claim.kind);
      this.recordFailure(error.message);
      throw error;
    }
    try {
      if (!this.started) {
        this.executionRight.attemptUnresolved(attempt);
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
      this.executionRight.leaseClaimed(attempt, claim.token, {
        leaseExpiresAt: claim.leaseExpiresAt,
        storeNow: claim.storeNow
      });
      this.ownerLeaseTokenTerm = this.executionRight.state().term;
      this.lastError = undefined;
      this.scheduleOtherObjectHostsScan(signal);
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
    attempt: import('./execution-right').ZLinkLeaseAttempt,
    timeoutStartedAtMs: number,
    signal?: AbortSignal,
    shutdownSignal?: () => AbortSignal
  ): Promise<Awaited<ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']>>> {
    signal?.throwIfAborted();
    let request: ReturnType<ZLinkOwnerLeaseStore['claimOwnerLease']> | undefined;
    try {
      const remainingMs = remainingTimeoutMs(
        timeoutStartedAtMs,
        this.options.ownerLeaseRenewTimeoutMs
      );
      if (remainingMs <= 0) {
        throw new OwnerLeaseRenewTimeoutError(this.options.ownerLeaseRenewTimeoutMs);
      }
      const claimDeadlineMs = this.elapsedClock.monotonicMs() + remainingMs;
      const claim = await withTimeout(
        (claimSignal) =>
          (request = this.stores.ownerLeaseStore.claimOwnerLease(
            this.ownerId,
            this.options.ownerLeaseTtlMs,
            claimSignal,
            this.isolationHost,
            attempt.number,
            claimDeadlineMs
          )),
        remainingMs,
        signal
      ).catch((error: unknown) => {
        if (signal?.aborted === true || error instanceof OwnerLeaseRenewTimeoutError) throw error;
        return this.confirmOwnerLease(attempt, error, timeoutStartedAtMs, signal);
      });
      signal?.throwIfAborted();
      if (claim.kind !== 'conflict') return claim;
      const confirmed = await this.confirmOwnerLease(
        attempt,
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
    _attempt: import('./execution-right').ZLinkLeaseAttempt,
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
    if (lease.kind === 'found' && lease.token.ownerId === this.ownerId) return lease;
    if (this.ownerToken !== undefined && this.ownerToken.ownerId === this.ownerId) {
      this.executionRight.leaseLost(this.ownerToken);
    }
    return undefined;
  }

  private scheduleOwnerDeadlines(): void {
    if (this.ownerDeadlineTimer !== undefined) this.clearTimer(this.ownerDeadlineTimer);
    this.ownerDeadlineTimer = undefined;
    if (!this.started) return;
    const state = this.executionRight.state();
    const until = state.validUntil;
    if (until === undefined) return;
    const delayMs = Math.max(
      0,
      Math.min(
        until.monotonicMs - this.elapsedClock.monotonicMs(),
        until.wallMs - this.elapsedClock.wallMs()
      )
    );
    this.ownerDeadlineTimer = this.setTimer(() => {
      this.ownerDeadlineTimer = undefined;
      if (!this.started) return;
      this.executionRight.state();
      if (this.ownerDeadlineTimer === undefined) this.scheduleOwnerDeadlines();
    }, delayMs);
  }

  private scheduleOtherObjectHostsScan(signal?: AbortSignal): void {
    if (this.namespaceScanInFlight || !this.started) return;
    const selfOwnerId = this.currentOwnerId;
    const capturedTerm = this.executionRight.state().term;
    const capturedStoreEpoch = this.storeEpoch;
    this.namespaceScanInFlight = true;
    void (async () => {
      try {
        const found = await withTimeout(
          async (scanSignal) => {
            for (const meshName of this.meshNames) {
              const own = await listAllMeshNodeDescriptors(
                this.stores.locationStore,
                meshName,
                scanSignal,
                this.options.listPageSize
              );
              if (hasOtherObjectServer(own, selfOwnerId)) return true;
            }
            const all = await listAllNamespaceMeshNodeDescriptors(
              this.stores.locationStore,
              scanSignal,
              this.options.listPageSize
            );
            if (all === undefined) return undefined;
            return hasOtherObjectServer(all, selfOwnerId);
          },
          this.options.ownerLeaseRenewTimeoutMs,
          signal
        );
        if (
          found !== undefined &&
          this.started &&
          this.executionRight.state().term === capturedTerm &&
          this.storeEpoch === capturedStoreEpoch
        ) {
          this.executionRight.otherObjectHostsListed(found);
        }
      } catch {
        // Failed or timed-out scan keeps the previous observation (§5.1 Rule 3).
      } finally {
        this.namespaceScanInFlight = false;
      }
    })();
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
    const delayMs = Math.max(0, scheduledAt - this.elapsedClock.monotonicMs());
    this.heartbeatTimer = this.setTimer(() => {
      this.heartbeatTimer = undefined;
      if (!this.started) return;
      const lateness =
        Math.max(0, this.elapsedClock.monotonicMs() - scheduledAt) / MILLISECONDS_PER_SECOND;
      for (const scope of this.leaseScopes) {
        this.metrics?.recordOwnerLeaseRenewLateness(lateness, scope.kind, scope.name);
      }
      this.startHeartbeatRenewal();
    }, delayMs);
  }

  private startHeartbeatRenewal(): void {
    if (!this.started || this.heartbeatRenewal !== undefined) return;
    if (this.inFlightRenewals > 0) {
      this.scheduleHeartbeat();
      return;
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
        this.maybeScheduleConfirmationRenewal();
        if (!this.renewalKickScheduled) {
          this.scheduleHeartbeat();
        }
      });
    this.heartbeatRenewal = renewal;
    void renewal;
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
    if (timeoutMs !== undefined && timeoutMs <= 0) {
      throw new OwnerLeaseRenewTimeoutError(timeoutMs);
    }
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

function hasOtherObjectServer(
  descriptors: readonly ZLinkMeshNodeDescriptor[],
  selfOwnerId: string
): boolean {
  return descriptors.some(
    (descriptor) =>
      descriptor.objectRole === ZLinkObjectRole.Server && descriptor.ownerId !== selfOwnerId
  );
}
