import { scheduleDeadline } from '../execution/deadline-timer';
import { logDiagnostic, type ZLinkDiagnosticLease } from '../diagnostics/diagnostic-log';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import {
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkObjectRole,
  ZLinkPeerState,
  ZLinkTopologyReason,
  ZLinkTopologyState,
  type ZLinkMeshNodeDescriptor,
  type ZLinkObservedStatus,
  type ZLinkRouteMeshRuntime,
  type ZLinkRouteMeshStatus
} from '../../contracts';

import { ZLINK_DEFAULT_PUBLIC_WEIGHT } from '../../contracts/Configuration/RegistrationBuilderPolicy';
import { createDeadlineExceededError } from '../abort';
import type { ZLinkActivationAdmission } from '../activation-admission';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkBackendMeshNode } from '../backend';
import type { ZLinkSpotNodeOptions } from '../configuration';
import { isRelocationDebugEnabled, traceShutdownStep } from '../diagnostics';
import {
  RuntimeEventQueue,
  ZLINK_DEFAULT_TERMINAL_OBSERVATION_CAPACITY
} from '../diagnostics/runtime-observation-queue';
import { debugPendingWorkNames, isStructuralGuardEnabled } from '../execution/state-lane';
import {
  runtimeStateIsReady,
  topologyObservationIsTerminal,
  topologyRuntimeIsReady
} from '../foundation/runtime-state-projections';
import {
  MeshNodeRuntimeState,
  MeshPeerRuntimeState
} from '../foundation/service-runtime-contracts';
import {
  ServiceRelocationAuthorityError,
  ServiceRelocationPostCommitError
} from '../foundation/service-relocation-coordinator';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { ZLinkOwnerCleanupError } from '../locations/runtime';
import { StoreHandoffError } from '../locations/store-provider-lifetime';
const DEFAULT_ROUTE_MESH_DRAIN_TIMEOUT_MS = 30_000;
const MAX_ROUTE_MESH_OBSERVATION_WAIT_MS = 1000;
const PLACEMENT_OBSERVATION_INTERVAL_MS = 100;

export type ZLinkDrainForceReason =
  'deadline_exceeded' | 'drain_state_publish_failed' | 'owner_cleanup_failed' | 'teardown_failed';

type ZLinkMeshDrainResult =
  | ({ readonly kind: 'drained' } & ZLinkMeshDrainOutcome)
  | {
      readonly kind: 'forceStopped';
      readonly reason: ZLinkDrainForceReason;
      readonly error?: unknown;
    };

export interface ZLinkMeshDrainOutcome {
  readonly targetCommittedCount?: number;
}

export interface ZLinkRouteMeshRuntimeCoordinatorOptions {
  readonly diagnosticLease?: ZLinkDiagnosticLease;
  readonly meshNames: readonly string[];
  readonly meshOptions: ReadonlyMap<string, ZLinkSpotNodeOptions>;
  readonly meshNode: (meshName: string) => ZLinkBackendMeshNode | undefined;
  readonly meshNodeDescriptor?: (meshName: string) => ZLinkMeshNodeDescriptor | undefined;
  readonly localPlacementCounts?: (meshName: string) => ZLinkLocalPlacementCounts | undefined;
  readonly isLocationStoreHealthy?: () => boolean;
  readonly hostState?: () => ZLinkFrameworkRuntimeState;
  readonly admission: ZLinkRuntimeAdmissionGate;
  readonly activationAdmission?: ZLinkActivationAdmission;
  readonly publishRetiring: (meshName: string, signal: AbortSignal) => Promise<void>;
  readonly rollbackRetiring: (meshName: string, signal: AbortSignal) => Promise<void>;
  readonly publishDraining: (meshName: string, signal: AbortSignal) => Promise<void>;
  readonly publishHostDraining: (signal: AbortSignal) => Promise<void>;
  readonly drainResources: (
    meshName: string,
    signal: AbortSignal,
    stopStartingSignal?: AbortSignal
  ) => Promise<void | ZLinkMeshDrainOutcome>;
  /** Waits for the results of the requests this host already sent. */
  readonly awaitSentRequests?: (signal: AbortSignal) => Promise<void>;
  /** Drains STREAM sessions not scoped to a RouteMesh before mesh and owner teardown. */
  readonly drainUnscopedStreams?: (signal: AbortSignal, deadline: Date) => Promise<void>;
  readonly shutdownResources?: (meshName: string, signal: AbortSignal) => Promise<void>;
  readonly cleanupHostResources: (signal: AbortSignal) => Promise<void>;
  readonly forceStopResources: (
    meshName: string,
    reason: ZLinkDrainForceReason,
    signal: AbortSignal
  ) => Promise<void>;
}

export interface ZLinkLocalPlacementCounts {
  readonly activeActorCount: number;
  readonly activeSpotCount: number;
}

interface ZLinkMeshDrainState {
  state: ZLinkTopologyState;
  deadline?: Date;
  operation?: Promise<ZLinkMeshDrainResult>;
  result?: ZLinkMeshDrainResult;
  readonly waiters: Array<(result: ZLinkMeshDrainResult) => void>;
  readonly observers: Set<RuntimeEventQueue<ZLinkRouteMeshStatus>>;
  lastSnapshot?: ZLinkRouteMeshStatus;
}

export class ZLinkRouteMeshRuntimeCoordinator implements ZLinkRouteMeshRuntime {
  private readonly states = new Map<string, ZLinkMeshDrainState>();
  private placementObserver?: ReturnType<typeof setInterval>;
  private hostOperation?: Promise<ZLinkMeshDrainResult>;
  private shutdownOperation?: Promise<ZLinkMeshDrainResult>;
  private hostRetiringPrepared = false;

  constructor(private readonly options: ZLinkRouteMeshRuntimeCoordinatorOptions) {
    for (const meshName of options.meshNames) {
      options.admission.register(meshName);
      this.states.set(meshName, {
        state: ZLinkTopologyState.Starting,
        waiters: [],
        observers: new Set()
      });
    }
  }

  markServing(): void {
    for (const [meshName, state] of this.states) {
      if (state.state !== ZLinkTopologyState.Starting) continue;
      this.transition(meshName, state, ZLinkTopologyState.Ready);
    }
  }

  snapshot(meshName: string): ZLinkRouteMeshStatus {
    return this.publishCurrentStatus(meshName, this.requireState(meshName));
  }

  private projectSnapshot(
    meshName: string,
    drain: ZLinkMeshDrainState,
    previous?: ZLinkRouteMeshStatus
  ): ZLinkRouteMeshStatus | undefined {
    const node = this.options.meshNode(meshName);
    const nativeState = node?.routeMeshState();
    const descriptor = this.options.meshNodeDescriptor?.(meshName);
    const counts = this.options.localPlacementCounts?.(meshName);
    const activeActorCount = descriptor === undefined ? 0 : (counts?.activeActorCount ?? 0);
    const activeSpotCount = descriptor === undefined ? 0 : (counts?.activeSpotCount ?? 0);
    const hostState = this.options.hostState?.() ?? ZLinkFrameworkRuntimeState.Serving;
    const hostReady = runtimeStateIsReady(hostState);
    const channelOptions = this.options.meshOptions.get(meshName)?.meshChannels;
    let channelCount = 0;
    for (const name in channelOptions) {
      if (Object.hasOwn(channelOptions, name)) channelCount++;
    }
    if (previous !== undefined && previous.channels.length !== channelCount) return undefined;

    const channelNames = previous === undefined ? Object.keys(channelOptions ?? {}) : undefined;
    // Small-integer counters stay Smi; Float64Array increments allocate HeapNumbers before optimization.
    const readyMembers = channelCount === 0 ? undefined : new Array<number>(channelCount).fill(0);
    const peers: ZLinkRouteMeshStatus['peers'][number][] | undefined =
      previous === undefined ? [] : undefined;
    let readyPeerCount = 0;
    const unavailableRequiredPeer = { value: false };
    const peerCount =
      node?.visitRouteMeshPeers(previous?.peers, (index, nodeRid, nativePeer, advertised) => {
        const state = peerState(nativePeer);
        const unavailableReason = peerUnavailableReason(state);
        if (previous === undefined) {
          peers!.push({ nodeRid, state, unavailableReason });
        } else {
          const oldPeer = previous.peers[index];
          if (
            index < 0 ||
            index >= previous.peers.length ||
            oldPeer.nodeRid !== nodeRid ||
            oldPeer.state !== state ||
            oldPeer.unavailableReason !== unavailableReason
          )
            return false;
        }
        if (state === ZLinkPeerState.Ready) {
          readyPeerCount++;
          if (readyMembers !== undefined && advertised !== undefined) {
            for (let channelIndex = 0; channelIndex < channelCount; channelIndex++) {
              const name =
                previous?.channels[channelIndex]?.channelName ?? channelNames?.[channelIndex];
              for (
                let advertisedIndex = 0;
                advertisedIndex < advertised.length;
                advertisedIndex++
              ) {
                const channel = advertised[advertisedIndex]!;
                if (channel.name === name && channel.weight > 0) {
                  readyMembers[channelIndex]!++;
                  break;
                }
              }
            }
          }
        }
        if (state === ZLinkPeerState.Connecting || state === ZLinkPeerState.NotConnected) {
          unavailableRequiredPeer.value = true;
        }
        return true;
      }) ?? 0;
    if (
      previous !== undefined &&
      (previous.peers.length !== peerCount || previous.readyPeerCount !== readyPeerCount)
    )
      return undefined;

    const backendTopologyState =
      nativeState === undefined ? ZLinkTopologyState.Starting : backendState(nativeState);
    const localTopologyState =
      drain.state === ZLinkTopologyState.Ready ? backendTopologyState : drain.state;
    const hostTopologyState = topologyStateForHost(hostState, localTopologyState);
    const locationStoreHealthy = this.options.isLocationStoreHealthy?.() ?? true;
    const state =
      hostTopologyState === ZLinkTopologyState.Ready &&
      (unavailableRequiredPeer.value || !locationStoreHealthy)
        ? ZLinkTopologyState.Degraded
        : hostTopologyState;
    const terminal = topologyObservationIsTerminal(state);
    const isReady = topologyRuntimeIsReady(hostState, state === ZLinkTopologyState.Ready ? 1 : 0);
    const capacityAvailable =
      descriptor !== undefined &&
      (this.options.activationAdmission?.hasHeadroom(meshName) ?? true) &&
      (hasRemainingCapacity(descriptor.populationCapacity.actors, activeActorCount) ||
        hasRemainingCapacity(descriptor.populationCapacity.spots, activeSpotCount));
    const placementAvailable =
      descriptor?.objectRole === ZLinkObjectRole.Server &&
      descriptor.placementWeight > 0 &&
      capacityAvailable &&
      locationStoreHealthy &&
      hostReady &&
      localTopologyState === ZLinkTopologyState.Ready;
    const placementReason = placementUnavailableReason(
      placementAvailable,
      hostState,
      locationStoreHealthy
    );
    if (
      previous !== undefined &&
      (previous.state !== state ||
        previous.isReady !== isReady ||
        previous.placement.isAvailable !== placementAvailable ||
        previous.placement.activeActorCount !== activeActorCount ||
        previous.placement.activeSpotCount !== activeSpotCount ||
        previous.placement.unavailableReason !== placementReason)
    )
      return undefined;

    const channels: ZLinkRouteMeshStatus['channels'][number][] | undefined =
      previous === undefined ? [] : undefined;
    let channelIndex = 0;
    for (const channelName in channelOptions) {
      if (!Object.hasOwn(channelOptions, channelName)) continue;
      const channel = channelOptions[channelName]!;
      const localWeight =
        descriptor?.channelWeights[channelName] ?? channel.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
      const readyTargetCount =
        readyMembers![channelIndex]! +
        (node !== undefined && channel.server === true && localWeight > 0 ? 1 : 0);
      const channelReady = hostReady && readyTargetCount > 0;
      if (previous === undefined) {
        channels!.push({ channelName, isReady: channelReady, readyTargetCount });
      } else {
        const oldChannel = previous.channels[channelIndex]!;
        if (
          oldChannel.channelName !== channelName ||
          oldChannel.isReady !== channelReady ||
          oldChannel.readyTargetCount !== readyTargetCount
        )
          return undefined;
      }
      channelIndex++;
    }
    if (previous !== undefined) return previous;
    const projected: ZLinkRouteMeshStatus = {
      meshName,
      state,
      isReady,
      readyPeerCount,
      peers: peers!,
      channels: channels!,
      placement: {
        isAvailable: placementAvailable,
        activeActorCount,
        activeSpotCount,
        unavailableReason: placementReason
      },
      sequence: 0n,
      observedAt: new Date()
    };
    return terminal ? terminalSnapshot(projected, state) : projected;
  }

  observe(
    meshName: string,
    capacity = ZLINK_DEFAULT_TERMINAL_OBSERVATION_CAPACITY,
    signal?: AbortSignal
  ): AsyncIterable<ZLinkObservedStatus<ZLinkRouteMeshStatus>> {
    const state = this.requireState(meshName);
    if (!Number.isInteger(capacity) || capacity <= 0)
      throw new RangeError('Observer capacity must be positive.');
    const snapshot = this.snapshot(meshName);
    const queue = new RuntimeEventQueue<ZLinkRouteMeshStatus>(capacity, signal);
    state.observers.add(queue);
    this.startPlacementObserver();
    const unsubscribeMonitoring = this.options
      .meshNode(meshName)
      ?.onMonitoringStateChanged?.(() => {
        this.publishCurrentStatus(meshName, state);
      });
    queue.onClose(() => {
      unsubscribeMonitoring?.();
      state.observers.delete(queue);
      this.stopPlacementObserverIfIdle();
    });
    this.publishStatus(meshName, queue, snapshot);
    return queue;
  }

  isReady(meshName: string): boolean {
    return this.snapshot(meshName).isReady;
  }

  hostStateChanged(): void {
    for (const [meshName, state] of this.states) this.publishCurrentStatus(meshName, state);
  }

  stopObservers(): void {
    for (const [meshName, state] of this.states) {
      const published = state.lastSnapshot;
      if (published !== undefined && topologyObservationIsTerminal(published.state)) continue;
      const current = published ?? this.publishCurrentStatus(meshName, state);
      this.publishSnapshot(meshName, state, terminalSnapshot(current, ZLinkTopologyState.Stopped));
    }
  }

  drain(
    meshName: string,
    deadlineMs: number = DEFAULT_ROUTE_MESH_DRAIN_TIMEOUT_MS,
    signal?: AbortSignal
  ): Promise<ZLinkMeshDrainResult> {
    const state = this.requireState(meshName);
    if (this.states.size > 1) return Promise.reject(multiMeshDrainError());
    if (!Number.isFinite(deadlineMs) || deadlineMs <= 0) {
      return Promise.reject(new TypeError('Drain deadlineMs must be greater than zero.'));
    }
    state.operation ??= this.performDrain(meshName, state, deadlineMs);
    return waitForOperation(state.operation, signal);
  }

  awaitDrained(meshName: string, signal?: AbortSignal): Promise<ZLinkMeshDrainResult> {
    const state = this.requireState(meshName);
    if (this.states.size > 1) return Promise.reject(multiMeshDrainError());
    const operation =
      state.operation ??
      new Promise<ZLinkMeshDrainResult>((resolve) => state.waiters.push(resolve));
    return waitForOperation(operation, signal);
  }

  drainHost(
    deadlineMs: number = DEFAULT_ROUTE_MESH_DRAIN_TIMEOUT_MS,
    signal?: AbortSignal
  ): Promise<ZLinkMeshDrainResult> {
    if (!Number.isFinite(deadlineMs) || deadlineMs <= 0) {
      return Promise.reject(new TypeError('Drain deadlineMs must be greater than zero.'));
    }
    if (this.hostOperation === undefined) {
      const onlyState = this.states.size === 1 ? this.states.values().next().value : undefined;
      const operation = onlyState?.operation ?? this.performHostDrain(deadlineMs);
      this.hostOperation = operation;
      for (const state of this.states.values()) state.operation ??= operation;
    }
    return waitForOperation(this.hostOperation, signal);
  }

  shutdownHost(deadline: number | Date, signal: AbortSignal): Promise<ZLinkMeshDrainResult> {
    if (typeof deadline === 'number' && (!Number.isFinite(deadline) || deadline <= 0)) {
      return Promise.reject(new TypeError('Shutdown deadlineMs must be greater than zero.'));
    }
    if (this.shutdownOperation === undefined) {
      const operation = this.performHostShutdown(deadline, signal);
      this.shutdownOperation = operation;
      for (const state of this.states.values()) state.operation ??= operation;
    }
    // The deadline goes to the shutdown work. The host must observe its terminal before teardown.
    return this.shutdownOperation;
  }

  async prepareHostRetire(
    deadlineMs: number
  ): Promise<'prepared' | 'store_unavailable' | 'deadline_exceeded'> {
    if (this.hostRetiringPrepared) return 'prepared';
    const deadline = new AbortController();
    const timer = scheduleDeadline(
      () =>
        deadline.abort(
          createDeadlineExceededError('Retire descriptor publication deadline exceeded.')
        ),
      deadlineMs
    );
    const attempted: string[] = [];
    try {
      for (const meshName of this.states.keys()) {
        attempted.push(meshName);
        await this.options.publishRetiring(meshName, deadline.signal);
      }
      this.hostRetiringPrepared = true;
      return 'prepared';
    } catch {
      // A failed response can still follow a committed Store write. Restore
      // every attempted descriptor before the host reports a reversible block.
      const rollback = new AbortController();
      const rollbackTimer = setTimeout(
        () =>
          rollback.abort(
            createDeadlineExceededError('Retire descriptor rollback deadline exceeded.')
          ),
        Math.min(deadlineMs, MAX_ROUTE_MESH_OBSERVATION_WAIT_MS)
      );
      let rollbackFailed = false;
      for (const meshName of attempted.reverse()) {
        try {
          await this.options.rollbackRetiring(meshName, rollback.signal);
        } catch {
          rollbackFailed = true;
        }
      }
      clearTimeout(rollbackTimer);
      if (rollbackFailed) {
        throw new ZLinkRetiringRollbackError();
      }
      return deadline.signal.aborted ? 'deadline_exceeded' : 'store_unavailable';
    } finally {
      timer.cancel();
    }
  }

  async rollbackHostRetire(deadlineMs: number): Promise<void> {
    if (!this.hostRetiringPrepared) return;
    const entries = [...this.states.entries()];
    const rollback = new AbortController();
    const rollbackTimer = setTimeout(
      () =>
        rollback.abort(
          createDeadlineExceededError('Relocation descriptor rollback deadline exceeded.')
        ),
      Math.min(Math.max(1, deadlineMs), MAX_ROUTE_MESH_OBSERVATION_WAIT_MS)
    );
    try {
      await Promise.all(
        entries.map(([meshName]) => this.options.rollbackRetiring(meshName, rollback.signal))
      );
    } catch {
      throw new ZLinkRetiringRollbackError();
    } finally {
      clearTimeout(rollbackTimer);
      this.hostRetiringPrepared = false;
    }
  }

  clearHostRetiringPrepared(): void {
    this.hostRetiringPrepared = false;
  }

  /**
   * Relocates stateful resources without closing application transport.
   * Shutdown owns admission sealing, peer/listener teardown and owner cleanup.
   */
  async relocateHost(
    deadlineMs: number,
    stopStartingSignal?: AbortSignal
  ): Promise<ZLinkMeshDrainResult> {
    if (!Number.isFinite(deadlineMs) || deadlineMs <= 0) {
      throw new TypeError('Relocation deadlineMs must be greater than zero.');
    }
    const entries = [...this.states.entries()];
    const lease = this.options.diagnosticLease?.();
    const deadline = new AbortController();
    const stopStarting = new AbortController();
    const onStopStarting = () => stopStarting.abort(stopStartingSignal?.reason);
    if (stopStartingSignal?.aborted === true) {
      onStopStarting();
    } else {
      stopStartingSignal?.addEventListener('abort', onStopStarting, { once: true });
    }
    const timer = scheduleDeadline(
      () => deadline.abort(createDeadlineExceededError('Relocation deadline exceeded.')),
      deadlineMs
    );
    try {
      const settled = await Promise.allSettled(
        entries.map(async ([meshName]) => {
          try {
            return await this.options.drainResources(
              meshName,
              deadline.signal,
              stopStarting.signal
            );
          } catch (error) {
            // Stop starting new units in sibling meshes without aborting already-started work.
            if (!stopStarting.signal.aborted) {
              stopStarting.abort(error);
            }
            throw error;
          }
        })
      );
      const rejected = settled.filter(
        (result): result is PromiseRejectedResult => result.status === 'rejected'
      );
      const targetCommittedCount = settled.reduce((total, result) => {
        if (result.status !== 'fulfilled') return total;
        return total + Math.max(0, result.value?.targetCommittedCount ?? 0);
      }, 0);
      if (rejected.length === 0) {
        // The host still owns retirement rollback until it settles all meshes.
        return { kind: 'drained', targetCommittedCount };
      }
      const authorityError = rejected.find(
        (result) => result.reason instanceof ServiceRelocationAuthorityError
      )?.reason as ServiceRelocationAuthorityError | undefined;
      const firstError = authorityError ?? rejected[0]!.reason;
      const hasPostCommitFailure = rejected.some(
        (result) => result.reason instanceof ServiceRelocationPostCommitError
      );
      const hasOtherFailure = rejected.some(
        (result) => !(result.reason instanceof ServiceRelocationPostCommitError)
      );
      const splitCommit =
        authorityError === undefined &&
        (targetCommittedCount > 0 || (hasPostCommitFailure && hasOtherFailure));
      const error = splitCommit
        ? new ServiceRelocationAuthorityError(
            'Relocation units settled on both the source and the target.',
            { cause: firstError }
          )
        : firstError;
      const classified = drainFailureReason(error, lease);
      if (isRelocationDebugEnabled()) {
        logDiagnostic(lease, 'error', 'relocation', '[zlink.runtime.relocation.drain_failed]', {
          detail: { reason: classified },
          error
        });
      }
      const reason: ZLinkDrainForceReason = deadline.signal.aborted
        ? 'deadline_exceeded'
        : classified;
      if (
        error instanceof ServiceRelocationAuthorityError ||
        stopStartingSignal?.aborted === true
      ) {
        this.hostRetiringPrepared = false;
        return { kind: 'forceStopped', reason, error };
      }
      const rollback = new AbortController();
      const rollbackTimer = setTimeout(
        () =>
          rollback.abort(
            createDeadlineExceededError('Relocation descriptor rollback deadline exceeded.')
          ),
        Math.min(Math.max(1, deadlineMs), MAX_ROUTE_MESH_OBSERVATION_WAIT_MS)
      );
      try {
        await Promise.all(
          entries.map(([meshName]) => this.options.rollbackRetiring(meshName, rollback.signal))
        );
      } catch {
        throw new ZLinkRetiringRollbackError();
      } finally {
        clearTimeout(rollbackTimer);
        this.hostRetiringPrepared = false;
      }
      return { kind: 'forceStopped', reason, error };
    } finally {
      timer.cancel();
      stopStartingSignal?.removeEventListener('abort', onStopStarting);
    }
  }

  private async performDrain(
    meshName: string,
    state: ZLinkMeshDrainState,
    deadlineMs: number
  ): Promise<ZLinkMeshDrainResult> {
    state.deadline = new Date(Date.now() + deadlineMs);
    this.options.admission.seal(meshName);
    this.transition(meshName, state, ZLinkTopologyState.Stopping);
    const deadline = new AbortController();
    const timer = scheduleDeadline(
      () => deadline.abort(createDeadlineExceededError('Drain deadline exceeded.')),
      deadlineMs
    );
    let result: ZLinkMeshDrainResult;
    try {
      await this.options.publishDraining(meshName, deadline.signal);
      await this.options.publishHostDraining(deadline.signal);
      await this.options.admission.awaitZero(meshName, deadline.signal);
      await this.options.drainResources(meshName, deadline.signal);
      await this.options.cleanupHostResources(deadline.signal);
      result = { kind: 'drained' };
      this.transition(meshName, state, ZLinkTopologyState.Stopped);
    } catch (error) {
      const classified = drainFailureReason(error, this.options.diagnosticLease?.());
      const reason: ZLinkDrainForceReason =
        classified !== 'teardown_failed'
          ? classified
          : deadline.signal.aborted
            ? 'deadline_exceeded'
            : classified;
      await this.options
        .forceStopResources(meshName, reason, deadline.signal)
        .catch(() => undefined);
      result = { kind: 'forceStopped', reason };
      this.transition(meshName, state, ZLinkTopologyState.Failed);
    } finally {
      timer.cancel();
    }
    state.result = result;
    for (const resolve of state.waiters) resolve(result);
    state.waiters.length = 0;
    return result;
  }

  private async performHostDrain(deadlineMs: number): Promise<ZLinkMeshDrainResult> {
    const entries = [...this.states.entries()];
    if (entries.length === 0) return { kind: 'drained' };
    const deadlineAt = new Date(Date.now() + deadlineMs);
    for (const [, state] of entries) {
      state.deadline = deadlineAt;
    }
    const deadline = new AbortController();
    const timer = scheduleDeadline(
      () => deadline.abort(createDeadlineExceededError('Drain deadline exceeded.')),
      deadlineMs
    );
    let result: ZLinkMeshDrainResult;
    try {
      if (!this.hostRetiringPrepared) {
        await Promise.all(
          entries.map(([meshName]) => this.options.publishRetiring(meshName, deadline.signal))
        );
      }
      this.hostRetiringPrepared = false;
      await Promise.all(
        entries.map(([meshName]) => this.options.drainResources(meshName, deadline.signal))
      );
      for (const [meshName, state] of entries) {
        this.options.admission.seal(meshName);
        this.transition(meshName, state, ZLinkTopologyState.Stopping);
      }
      await Promise.all(
        entries.map(([meshName]) => this.options.publishDraining(meshName, deadline.signal))
      );
      await this.options.publishHostDraining(deadline.signal);
      await Promise.all(
        entries.map(([meshName]) => this.options.admission.awaitZero(meshName, deadline.signal))
      );
      await this.options.cleanupHostResources(deadline.signal);
      result = { kind: 'drained' };
      for (const [meshName, state] of entries) {
        this.transition(meshName, state, ZLinkTopologyState.Stopped);
      }
    } catch (error) {
      const classified = drainFailureReason(error, this.options.diagnosticLease?.());
      const reason: ZLinkDrainForceReason =
        classified !== 'teardown_failed'
          ? classified
          : deadline.signal.aborted
            ? 'deadline_exceeded'
            : classified;
      await Promise.all(
        entries.map(([meshName]) =>
          this.options.forceStopResources(meshName, reason, deadline.signal).catch(() => undefined)
        )
      );
      result = { kind: 'forceStopped', reason };
      for (const [meshName, state] of entries) {
        this.transition(meshName, state, ZLinkTopologyState.Failed);
      }
    } finally {
      timer.cancel();
    }
    for (const [, state] of entries) {
      state.result = result;
      for (const resolve of state.waiters) resolve(result);
      state.waiters.length = 0;
    }
    return result;
  }

  private async performHostShutdown(
    cleanupDeadline: Date | number,
    signal: AbortSignal
  ): Promise<ZLinkMeshDrainResult> {
    const deadlineAt =
      cleanupDeadline instanceof Date ? cleanupDeadline : new Date(Date.now() + cleanupDeadline);
    const entries = [...this.states.entries()];
    for (const [, state] of entries) {
      state.deadline = deadlineAt;
    }
    let result: ZLinkMeshDrainResult;
    try {
      for (const [meshName, state] of entries) {
        this.options.admission.seal(meshName, ZLinkFrameworkInternalErrorKind.RuntimeShutdown);
        this.transition(meshName, state, ZLinkTopologyState.Stopping);
      }
      await Promise.all(
        entries.map(([meshName]) =>
          traceShutdownStep(
            'host.publish_mesh_draining',
            () => this.options.publishDraining(meshName, signal),
            meshName
          )
        )
      );
      await traceShutdownStep('host.publish_host_draining', () =>
        this.options.publishHostDraining(signal)
      );
      await Promise.all(
        entries.map(([meshName]) =>
          traceShutdownStep(
            'accepted_work.await_zero',
            () => this.options.admission.awaitZero(meshName, signal),
            meshName
          )
        )
      );
      await traceShutdownStep('accepted_work.await_membership', () =>
        this.options.admission.awaitMembershipDrain(signal)
      );
      // Host relocation flow §14 step 3: requests this host already sent and unscoped
      // STREAM sessions finish before the resources that carry their replies close.
      await Promise.all([
        traceShutdownStep('host.await_sent_requests', () =>
          this.options.awaitSentRequests?.(signal)
        ),
        traceShutdownStep('host.unscoped_stream_drain', () =>
          this.options.drainUnscopedStreams?.(signal, deadlineAt)
        )
      ]);
      await Promise.all(
        entries.map(([meshName]) =>
          traceShutdownStep(
            'host.mesh_shutdown',
            () => this.options.shutdownResources?.(meshName, signal),
            meshName
          )
        )
      );
      await traceShutdownStep('host.cleanup_resources', () =>
        this.options.cleanupHostResources(signal)
      );
      result = { kind: 'drained' };
      for (const [meshName, state] of entries) {
        this.transition(meshName, state, ZLinkTopologyState.Stopped);
      }
    } catch (error) {
      const classified = drainFailureReason(error, this.options.diagnosticLease?.());
      const reason: ZLinkDrainForceReason =
        classified !== 'teardown_failed'
          ? classified
          : signal.aborted
            ? 'deadline_exceeded'
            : classified;
      await Promise.all(
        entries.map(([meshName]) =>
          traceShutdownStep(
            'host.force_stop_resources',
            () => this.options.forceStopResources(meshName, reason, signal),
            meshName
          ).catch(() => undefined)
        )
      );
      result = { kind: 'forceStopped', reason, error };
      for (const [meshName, state] of entries) {
        this.transition(meshName, state, ZLinkTopologyState.Failed);
      }
    }
    for (const [, state] of entries) {
      state.result = result;
      for (const resolve of state.waiters) resolve(result);
      state.waiters.length = 0;
    }
    return result;
  }

  private transition(meshName: string, state: ZLinkMeshDrainState, next: ZLinkTopologyState): void {
    if (state.state === next) return;
    state.state = next;
    this.publishCurrentStatus(meshName, state);
  }

  private publishCurrentStatus(meshName: string, state: ZLinkMeshDrainState): ZLinkRouteMeshStatus {
    const published = state.lastSnapshot;
    if (published !== undefined && topologyObservationIsTerminal(published.state)) return published;
    const desired = topologyObservationIsTerminal(state.state)
      ? state.state
      : topologyStateForHost(
          this.options.hostState?.() ?? ZLinkFrameworkRuntimeState.Serving,
          state.state
        );
    if (published !== undefined && topologyObservationIsTerminal(desired)) {
      return this.publishSnapshot(meshName, state, terminalSnapshot(published, desired));
    }
    const current =
      this.projectSnapshot(meshName, state, published) ?? this.projectSnapshot(meshName, state)!;
    return current === published ? published : this.publishSnapshot(meshName, state, current);
  }

  private publishSnapshot(
    meshName: string,
    state: ZLinkMeshDrainState,
    current: ZLinkRouteMeshStatus
  ): ZLinkRouteMeshStatus {
    const published = state.lastSnapshot;
    const observedAt = Date.now();
    current.peers.forEach(Object.freeze);
    current.channels.forEach(Object.freeze);
    const next = Object.freeze({
      ...current,
      peers: Object.freeze(current.peers),
      channels: Object.freeze(current.channels),
      placement: Object.freeze(current.placement),
      sequence: (published?.sequence ?? 0n) + 1n,
      // Runtime monitoring 6: a returned status stays read-only. Object.freeze does not stop
      // Date setters (setTime and the rest), so the published time is kept as a number and
      // every read gets its own Date; a caller changing that copy cannot change the status.
      get observedAt() {
        return new Date(observedAt);
      }
    });
    state.lastSnapshot = next;
    for (const observer of [...state.observers]) this.publishStatus(meshName, observer, next);
    return next;
  }

  private publishStatus(
    meshName: string,
    observer: RuntimeEventQueue<ZLinkRouteMeshStatus>,
    status: ZLinkRouteMeshStatus
  ): void {
    if (topologyObservationIsTerminal(status.state)) {
      observer.seal(status, meshName);
    } else {
      observer.push(status, meshName);
    }
  }

  private startPlacementObserver(): void {
    if (this.placementObserver !== undefined) return;
    this.placementObserver = setInterval(
      () => this.observePlacementChanges(),
      PLACEMENT_OBSERVATION_INTERVAL_MS
    );
    this.placementObserver.unref();
  }

  private stopPlacementObserverIfIdle(): void {
    for (const state of this.states.values()) {
      if (state.observers.size > 0) return;
    }
    if (this.placementObserver !== undefined) clearInterval(this.placementObserver);
    this.placementObserver = undefined;
  }

  private observePlacementChanges(): void {
    for (const [meshName, state] of this.states) {
      this.publishCurrentStatus(meshName, state);
    }
  }

  private requireState(meshName: string): ZLinkMeshDrainState {
    const state = this.states.get(meshName);
    if (state !== undefined) return state;
    throw routeNotFound(meshName);
  }
}

function terminalSnapshot(
  current: ZLinkRouteMeshStatus,
  state: ZLinkTopologyState
): ZLinkRouteMeshStatus {
  return {
    ...current,
    state,
    isReady: false,
    channels: current.channels.map((channel) => ({ ...channel, isReady: false })),
    placement: {
      ...current.placement,
      isAvailable: false,
      unavailableReason: ZLinkTopologyReason.RuntimeNotReady
    }
  };
}

function placementUnavailableReason(
  available: boolean,
  hostState: ZLinkFrameworkRuntimeState,
  locationStoreHealthy: boolean
): ZLinkTopologyReason | undefined {
  if (available) return undefined;
  switch (hostState) {
    case ZLinkFrameworkRuntimeState.Relocating:
    case ZLinkFrameworkRuntimeState.Relocated:
    case ZLinkFrameworkRuntimeState.Draining:
      return ZLinkTopologyReason.Draining;
    case ZLinkFrameworkRuntimeState.Serving:
      return !locationStoreHealthy
        ? ZLinkTopologyReason.LocationUnavailable
        : ZLinkTopologyReason.CapacityExceeded;
    default:
      return ZLinkTopologyReason.RuntimeNotReady;
  }
}

function topologyStateForHost(
  state: ZLinkFrameworkRuntimeState,
  fallback: ZLinkTopologyState
): ZLinkTopologyState {
  switch (state) {
    case ZLinkFrameworkRuntimeState.Serving:
      return fallback;
    case ZLinkFrameworkRuntimeState.Preparing:
      return ZLinkTopologyState.Starting;
    case ZLinkFrameworkRuntimeState.Relocating:
    case ZLinkFrameworkRuntimeState.Relocated:
    case ZLinkFrameworkRuntimeState.Draining:
      return ZLinkTopologyState.Stopping;
    case ZLinkFrameworkRuntimeState.Stopped:
      return ZLinkTopologyState.Stopped;
    case ZLinkFrameworkRuntimeState.Error:
      return ZLinkTopologyState.Failed;
  }
}

function hasRemainingCapacity(
  capacity: {
    readonly limit: number;
    readonly reserved?: number;
  },
  active: number
): boolean {
  return capacity.limit === 0 || active + (capacity.reserved ?? 0) < capacity.limit;
}

export class ZLinkDrainingStatePublishError extends Error {
  constructor(cause: unknown) {
    super('Failed to publish draining peer rows.', { cause });
    this.name = 'ZLinkDrainingStatePublishError';
  }
}

export class ZLinkRetiringRollbackError extends Error {
  constructor() {
    super('Retiring descriptor publication could not be rolled back to Serving.');
    this.name = 'ZLinkRetiringRollbackError';
  }
}

function routeNotFound(meshName: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RouteNotConnected,
    `RouteMesh '${meshName}' is not registered or no longer available.`
  );
}

function multiMeshDrainError(): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RequestRejected,
    'RouteMesh drain is unavailable when one framework host owns multiple RouteMesh instances.'
  );
}

function backendState(state: MeshNodeRuntimeState): ZLinkTopologyState {
  switch (state) {
    case MeshNodeRuntimeState.Preparing:
      return ZLinkTopologyState.Starting;
    case MeshNodeRuntimeState.Serving:
      return ZLinkTopologyState.Ready;
    case MeshNodeRuntimeState.Retiring:
    case MeshNodeRuntimeState.Draining:
      return ZLinkTopologyState.Stopping;
    case MeshNodeRuntimeState.Stopped:
      return ZLinkTopologyState.Stopped;
    default:
      return ZLinkTopologyState.Failed;
  }
}

function peerState(state: number): ZLinkPeerState {
  switch (state) {
    case MeshPeerRuntimeState.Serving:
      return ZLinkPeerState.Ready;
    case MeshPeerRuntimeState.Draining:
      return ZLinkPeerState.Draining;
    case MeshPeerRuntimeState.NotRequired:
      return ZLinkPeerState.NotRequired;
    case MeshPeerRuntimeState.Connecting:
    case MeshPeerRuntimeState.Preparing:
      return ZLinkPeerState.Connecting;
    default:
      return ZLinkPeerState.NotConnected;
  }
}

function peerUnavailableReason(state: ZLinkPeerState): ZLinkTopologyReason | undefined {
  switch (state) {
    case ZLinkPeerState.Ready:
    case ZLinkPeerState.NotRequired:
      return undefined;
    case ZLinkPeerState.Draining:
      return ZLinkTopologyReason.Draining;
    default:
      return ZLinkTopologyReason.NoReadyPeer;
  }
}

function drainFailureReason(
  error: unknown,
  lease: ZLinkTelemetryLease | undefined
): ZLinkDrainForceReason {
  if (isStructuralGuardEnabled()) {
    const pending = debugPendingWorkNames();
    if (pending.length > 0) {
      logDiagnostic(lease, 'error', 'shutdown', '[zlink.runtime.drain.pending]', {
        detail: { pending }
      });
    }
  }
  if (error instanceof ZLinkDrainingStatePublishError) return 'drain_state_publish_failed';
  const failures: unknown[] = error instanceof AggregateError ? error.errors : [error];
  if (
    failures.some(
      (failure) =>
        failure instanceof StoreHandoffError ||
        (failure instanceof ZLinkOwnerCleanupError && failure.cause instanceof StoreHandoffError)
    )
  ) {
    return 'teardown_failed';
  }
  if (failures.some((failure) => failure instanceof ZLinkOwnerCleanupError)) {
    return 'owner_cleanup_failed';
  }
  return 'teardown_failed';
}

function waitForOperation<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return operation;
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener('abort', abort, { once: true });
    operation.then(
      (result) => {
        signal.removeEventListener('abort', abort);
        resolve(result);
      },
      (error) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      }
    );
  });
}
