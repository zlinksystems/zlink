import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type { RoutingId, Type, ZLinkActor, ZLinkSpot } from '../../contracts';
import {
  ZLinkSpotCloseReason,
  ZLinkSpotRelocationCoordinationMode,
  ZLinkSpotRelocationReadyOutcome,
  ZLinkUserSpotExecutionMode
} from '../../contracts';
import type { ZLinkFrameworkException, ZLinkSpotRelocationReadyCall } from '../../contracts';
import { createAbortError } from '../abort';
import type { ZLinkBackendSpot } from '../backend/contracts';
import type { ZLinkSpotActorHandlerRegistryRuntime } from '../actors';
import type { DefaultZLinkSpotHandlerRegistry } from './spot-handler-registry';
import { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
import { ZLinkSpotSerialExecutor, type ZLinkActorPacketTurnDispatch } from './spot-serial-executor';
import type { ZLinkSpotTimerRegistry } from './spot-timer';
import type { ZLinkSpotActorJoinDispatch } from './spot-actor-join-dispatch';
import type { ZLinkSpotActorPacketDispatch } from './spot-actor-packet-dispatch';
import { ZLinkExecutionBarrier, type ZLinkExecutionBarrierSeal } from '../execution';
import type { ZLinkTimerRelocationState } from './spot-timer';

export type ZLinkSpotActivationDomain =
  | {
      readonly kind: 'user';
      readonly objectGeneration?: bigint;
      readonly executionMode: ZLinkUserSpotExecutionMode;
      readonly relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode;
    }
  | {
      readonly kind: 'instance';
      readonly objectGeneration: bigint;
    };

export interface ZLinkSpotActivationOptions {
  readonly meshName: string;
  readonly spotId: RoutingId;
  readonly domain: ZLinkSpotActivationDomain;
  readonly spotType: Type<ZLinkSpot>;
  readonly spot: ZLinkSpot;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly serialExecutor?: ZLinkSpotSerialExecutor;
  readonly timers: ZLinkSpotTimerRegistry;
  readonly actorHandlers: ZLinkSpotActorHandlerRegistryRuntime;
  readonly handlers: DefaultZLinkSpotHandlerRegistry;
  readonly externalActorCount?: () => number;
  readonly nativeSpot?: ZLinkBackendSpot;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly executionBarrier?: ZLinkExecutionBarrier;
  readonly createdInTerm?: number;
  actorDispatch?: ZLinkSpotActorJoinDispatch;
}

export interface ZLinkSpotRelocationCapture {
  readonly seal: ZLinkExecutionBarrierSeal;
  readonly timers: readonly ZLinkTimerRelocationState[];
}

export function invalidRelocationReadyOperation(message: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.InvalidOperation,
    message
  );
}

export function createUnavailableRelocationReadyCall(
  message: string
): ZLinkSpotRelocationReadyCall {
  return {
    defer() {
      throw invalidRelocationReadyOperation(message);
    }
  };
}

export class ZLinkSpotActivation {
  readonly meshName: string;
  readonly spotId: RoutingId;
  readonly domain: ZLinkSpotActivationDomain;
  readonly spotType: Type<ZLinkSpot>;
  readonly spot: ZLinkSpot;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly serialExecutor: ZLinkSpotSerialExecutor;
  readonly timers: ZLinkSpotTimerRegistry;
  readonly actorHandlers: ZLinkSpotActorHandlerRegistryRuntime;
  readonly handlers: DefaultZLinkSpotHandlerRegistry;
  readonly nativeSpot?: ZLinkBackendSpot;
  readonly executionBarrier: ZLinkExecutionBarrier;
  readonly createdInTerm?: number;
  actorDispatch?: ZLinkSpotActorJoinDispatch;
  actorPacketDispatch?: ZLinkSpotActorPacketDispatch;

  private readonly joinedActors = new Map<string, ZLinkActor>();
  private readonly departedActorIds = new Set<string>();
  private joiningActorId?: string;
  private readonly externalActorCount: () => number;
  private closeRequested = false;
  private closed = false;
  private idleEvictionRequested = false;
  private relocationReadyWaiter?: {
    readonly resolve: () => void;
    readonly reject: (error: unknown) => void;
    readonly signal?: AbortSignal;
    readonly abort?: () => void;
    consumed: boolean;
  };
  private relocationBoundaryConsumed = false;
  private relocationReadyDeferredSegment?: object;

  constructor(options: ZLinkSpotActivationOptions) {
    this.meshName = options.meshName;
    this.spotId = options.spotId;
    this.domain = options.domain;
    if (this.domain.kind === 'instance' && this.domain.objectGeneration <= 0n) {
      throw new RangeError('Instance Spot object generation must be positive.');
    }
    this.spotType = options.spotType;
    this.spot = options.spot;
    this.serial = options.serial;
    this.serialExecutor =
      options.serialExecutor ??
      new ZLinkSpotSerialExecutor(this.serial, this.executionMode, options.spotId);
    this.executionBarrier =
      options.executionBarrier ??
      new ZLinkExecutionBarrier(this.executionMode === ZLinkUserSpotExecutionMode.SpotWide);
    this.serialExecutor.setExecutionBarrier(this.executionBarrier);
    if (typeof options.timers.setExecutionBarrier === 'function') {
      options.timers.setExecutionBarrier(this.executionBarrier);
    }
    this.timers = options.timers;
    this.actorHandlers = options.actorHandlers;
    this.handlers = options.handlers;
    this.externalActorCount = options.externalActorCount ?? (() => 0);
    this.nativeSpot = options.nativeSpot;
    this.createdInTerm = options.createdInTerm;
    this.actorDispatch = options.actorDispatch;
  }

  get objectGeneration(): bigint | undefined {
    return this.domain.objectGeneration;
  }

  get executionMode(): ZLinkUserSpotExecutionMode {
    return this.domain.kind === 'user'
      ? this.domain.executionMode
      : ZLinkUserSpotExecutionMode.SpotWide;
  }

  get relocationCoordinationMode(): ZLinkSpotRelocationCoordinationMode {
    return this.domain.kind === 'user'
      ? this.domain.relocationCoordinationMode
      : ZLinkSpotRelocationCoordinationMode.FrameworkManaged;
  }

  relocationReadyCall(): ZLinkSpotRelocationReadyCall {
    return {
      defer: () => {
        if (
          this.domain.kind !== 'user' ||
          this.executionMode !== ZLinkUserSpotExecutionMode.SpotWide ||
          this.relocationCoordinationMode !==
            ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
        ) {
          throw invalidRelocationReadyOperation(
            'relocationReady().defer() requires a SpotWide User Spot with ApplicationSignaled relocation readiness.'
          );
        }
        const segment = this.serial.currentSegment;
        if (segment === undefined) {
          throw invalidRelocationReadyOperation(
            'relocationReady().defer() requires the current Spot handler turn.'
          );
        }
        if (this.relocationReadyDeferredSegment === segment || this.relocationBoundaryConsumed) {
          throw invalidRelocationReadyOperation(
            'relocationReady().defer() was already called for this boundary.'
          );
        }
        this.relocationReadyDeferredSegment = segment;
        this.serial.currentTurn?.blockFrameworkOperations();
        const waiter = this.relocationReadyWaiter;
        if (waiter !== undefined && !waiter.consumed) {
          waiter.consumed = true;
          this.relocationBoundaryConsumed = true;
          if (waiter.abort !== undefined) waiter.signal?.removeEventListener('abort', waiter.abort);
          waiter.resolve();
          return;
        }
        const seal = this.executionBarrier.seal();
        void this.serial
          .postBarrierTurn(async () => {
            try {
              await this.notifyRelocationReadyCompleted(ZLinkSpotRelocationReadyOutcome.Continued);
            } finally {
              this.relocationReadyDeferredSegment = undefined;
              this.executionBarrier.abort(seal);
            }
          })
          .catch(() => undefined);
      }
    };
  }

  ensureContextOperationAllowed(): void {
    try {
      this.serial.currentTurn?.ensureFrameworkOperationAllowed();
    } catch (error) {
      throw invalidRelocationReadyOperation(error instanceof Error ? error.message : String(error));
    }
  }

  async waitForRelocationBoundary(signal?: AbortSignal): Promise<boolean> {
    if (
      this.relocationCoordinationMode !== ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
    ) {
      return false;
    }
    if (this.relocationReadyWaiter !== undefined) {
      throw new Error(`Spot '${String(this.spotId)}' already has a relocation readiness waiter.`);
    }
    await new Promise<void>((resolve, reject) => {
      const waiter: {
        resolve: () => void;
        reject: (error: unknown) => void;
        signal?: AbortSignal;
        abort?: () => void;
        consumed: boolean;
      } = { resolve, reject, signal, consumed: false };
      if (signal !== undefined) {
        waiter.abort = () => {
          if (this.relocationReadyWaiter === waiter) this.relocationReadyWaiter = undefined;
          reject(createAbortError());
        };
        if (signal.aborted) {
          waiter.abort();
          return;
        }
        signal.addEventListener('abort', waiter.abort, { once: true });
      }
      this.relocationReadyWaiter = waiter;
    });
    this.relocationReadyWaiter = undefined;
    return true;
  }

  async completeConsumedRelocationBoundary(
    outcome: ZLinkSpotRelocationReadyOutcome
  ): Promise<void> {
    if (!this.relocationBoundaryConsumed) return;
    this.relocationBoundaryConsumed = false;
    this.relocationReadyDeferredSegment = undefined;
    await this.serial.postBarrierTurn(() => this.notifyRelocationReadyCompleted(outcome));
  }

  async notifyRelocatedBoundary(): Promise<void> {
    await this.serial.postBarrierTurn(() =>
      this.notifyRelocationReadyCompleted(ZLinkSpotRelocationReadyOutcome.Relocated)
    );
  }

  executeActor<T>(
    actorId: string,
    operation: (serial: ZLinkSpotSerialTurnExecutor) => Promise<T> | T,
    workOptions?: import('../execution/serial-execution-queue').ZLinkSerialWorkOptions,
    capture?: (serial: ZLinkSpotSerialTurnExecutor) => Promise<T> | T,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation
  ): Promise<T> {
    return this.serialExecutor.executeActor(actorId, operation, workOptions, capture, preparation);
  }

  /** @internal Restores a non-executing durable prefix into one Actor FIFO. */
  admitActorPacketPrefix(
    actorId: string,
    records: readonly import('../actors/actor-handoff').ZLinkActorHandoffPrefixRecord[],
    dispatch: ZLinkActorPacketTurnDispatch
  ): import('../actors/actor-handoff').ZLinkActorHandoffPrefixAdmission {
    return this.serialExecutor.admitActorPacketPrefix(actorId, records, dispatch);
  }

  sealExecution(kind: ZLinkExecutionBarrierSeal['kind'] = 'relocation'): ZLinkExecutionBarrierSeal {
    return this.executionBarrier.seal(kind);
  }

  waitForExecutionQuiescence(seal: ZLinkExecutionBarrierSeal, signal?: AbortSignal): Promise<void> {
    return this.executionBarrier.waitForQuiescence(seal, signal);
  }

  abortExecutionSeal(seal: ZLinkExecutionBarrierSeal): boolean {
    return this.executionBarrier.abort(seal);
  }

  commitExecutionSeal(seal: ZLinkExecutionBarrierSeal): boolean {
    return this.executionBarrier.commit(seal);
  }

  async captureRelocation(signal?: AbortSignal): Promise<ZLinkSpotRelocationCapture> {
    const seal = this.sealExecution();
    try {
      await this.waitForExecutionQuiescence(seal, signal);
      return {
        seal,
        timers: await this.timers.captureRelocation()
      };
    } catch (error) {
      this.abortExecutionSeal(seal);
      throw error;
    }
  }

  abortRelocation(capture: ZLinkSpotRelocationCapture): boolean {
    if (!this.executionBarrier.isCurrent(capture.seal)) return false;
    this.timers.abortRelocation();
    return this.abortExecutionSeal(capture.seal);
  }

  async commitRelocation(capture: ZLinkSpotRelocationCapture): Promise<boolean> {
    if (!this.commitExecutionSeal(capture.seal)) return false;
    await this.timers.commitRelocation();
    return true;
  }

  /** The Spot's authority left this node; only members and message forwarding remain here. */
  get isRelocated(): boolean {
    return this.executionBarrier.isRelocated;
  }

  get hasMembers(): boolean {
    return this.joinedActors.size > 0;
  }

  memberActorIds(): IterableIterator<string> {
    return this.joinedActors.keys();
  }

  get departedActors(): ReadonlySet<string> {
    return this.departedActorIds;
  }

  resolveJoinedActor(actorId: string): ZLinkActor | undefined {
    return this.joinedActors.get(actorId);
  }

  hasDepartedActor(actorId: string): boolean {
    return this.departedActorIds.has(actorId);
  }

  commitActorJoin(actor: ZLinkActor): () => void {
    const previousActor = this.joinedActors.get(actor.context.actorId);
    const wasDeparted = this.departedActorIds.has(actor.context.actorId);
    this.departedActorIds.delete(actor.context.actorId);
    this.joinedActors.set(actor.context.actorId, actor);
    return () => {
      if (previousActor === undefined) {
        this.joinedActors.delete(actor.context.actorId);
      } else {
        this.joinedActors.set(actor.context.actorId, previousActor);
      }
      if (wasDeparted) {
        this.departedActorIds.add(actor.context.actorId);
      } else {
        this.departedActorIds.delete(actor.context.actorId);
      }
    };
  }

  discardLocalMembers(discard: (actor: ZLinkActor) => boolean): void {
    for (const actor of [...this.joinedActors.values()]) discard(actor);
  }

  beginActorTransfer(actorId: string): void {
    this.departedActorIds.add(actorId);
  }

  cancelActorTransfer(actorId: string): void {
    if (this.joinedActors.has(actorId)) {
      this.departedActorIds.delete(actorId);
    }
  }

  commitActorDeparture(actorId: string): void {
    this.departedActorIds.add(actorId);
    this.joinedActors.delete(actorId);
  }

  async runJoinedActor<T>(actorId: string, operation: () => Promise<T>): Promise<T> {
    const previous = this.joiningActorId;
    this.joiningActorId = actorId;
    try {
      return await operation();
    } finally {
      this.joiningActorId = previous;
    }
  }

  isJoiningActor(actorId: string): boolean {
    return this.joiningActorId === actorId;
  }

  canClose(reason = ZLinkSpotCloseReason.ExplicitClose): boolean {
    // Host shutdown closes scopes while membership remains valid (§14).
    if (reason === ZLinkSpotCloseReason.HostShutdown) return true;
    const forceClose = this.closeRequested && !this.idleEvictionRequested;
    return this.joinedActors.size === 0 && (forceClose || this.externalActorCount() === 0);
  }

  requestClose(): void {
    this.closeRequested = true;
  }

  markClosed(): void {
    this.closed = true;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  beginIdleEviction(): boolean {
    if (this.idleEvictionRequested || this.closeRequested) return false;
    if (!this.isIdleFor(performance.now(), 0)) return false;
    this.idleEvictionRequested = true;
    this.closeRequested = true;
    return true;
  }

  abortIdleEviction(): void {
    if (!this.idleEvictionRequested) return;
    this.idleEvictionRequested = false;
    this.closeRequested = false;
  }

  get isIdleEvicting(): boolean {
    return this.idleEvictionRequested;
  }

  isIdleFor(nowMs: number, timeoutMs: number): boolean {
    return (
      !this.idleEvictionRequested &&
      !this.closeRequested &&
      !this.serial.isExecuting &&
      !this.serial.hasPendingWork &&
      !this.serial.workers.hasRunning &&
      !this.timers.hasActiveTimers &&
      nowMs - this.serial.lastActivityAt >= timeoutMs
    );
  }

  canIdleEvictOnLifecycle(nowMs: number, timeoutMs: number): boolean {
    return (
      !this.serial.hasPendingApplicationWork &&
      !this.serial.workers.hasRunning &&
      !this.timers.hasActiveTimers &&
      nowMs - this.serial.lastActivityAt >= timeoutMs
    );
  }

  private async notifyRelocationReadyCompleted(
    outcome: ZLinkSpotRelocationReadyOutcome
  ): Promise<void> {
    await this.spot.onRelocationReadyCompleted?.({ outcome });
  }
}
