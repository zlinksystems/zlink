import type { ZLinkExecutionPolicy } from '../admission';
import { AsyncLocalStorage } from 'node:async_hooks';
import { FrameworkContextField } from '../framework-context';
import { startOutsideStateLane } from './state-lane';
import { isAbortError } from '../abort';
import { RuntimeDisposal } from '../disposal';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';

export { ZLinkStateLane } from './state-lane';

export interface ZLinkRuntimeTaskFailure {
  readonly taskName: string;
  readonly error: unknown;
}

interface ZLinkSpotSerialTurnContext {
  readonly executor: ZLinkSpotSerialTurnExecutorLike;
  readonly turn: ZLinkSpotSerialTurn;
}

interface ZLinkSpotSerialTurnExecutorLike {
  readonly sourceSpotId?: unknown;
  isActiveTurn(turn: ZLinkSpotSerialTurn): boolean;
  post<T>(operation: () => Promise<T> | T): Promise<T>;
}

const spotSerialTurnStorage = new FrameworkContextField<ZLinkSpotSerialTurnContext>();

export type ZLinkExecutionArea = 'application' | 'infrastructure';

const executionAreaStorage = new FrameworkContextField<ZLinkExecutionArea>();

// Capture once through the execution owners, independently of module load scope.
export const detachedMeshDispatchScope = startOutsideStateLane(() =>
  executionAreaStorage.exit(() => runOutsideZLinkSpotSerialTurn(() => AsyncLocalStorage.snapshot()))
);

export function runZLinkExecutionArea<T>(area: ZLinkExecutionArea, operation: () => T): T {
  return executionAreaStorage.run(area, operation);
}

export function currentZLinkExecutionArea(): ZLinkExecutionArea | undefined {
  return executionAreaStorage.getStore();
}

export function requireZLinkInfrastructureExecutionArea(): void {
  if (currentZLinkExecutionArea() !== 'infrastructure') {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.InvalidOperation,
      'Infrastructure-only work requires the infrastructure execution area.'
    );
  }
}

export class ZLinkSpotSerialTurn {
  previousRunning?: ZLinkSpotSerialTurn;
  nextRunning?: ZLinkSpotSerialTurn;
  started = 0;
  private suspendedResolve: (() => void) | undefined;
  private suspendedPromise: Promise<void> | undefined;
  private suspendSignaled = false;
  private yieldUsed = false;
  private owner: Promise<unknown> | undefined;
  private frameworkOperationsBlocked = false;

  constructor(
    private readonly postResume: (
      turn: ZLinkSpotSerialTurn,
      resume: () => void,
      reject: (reason: unknown) => void
    ) => boolean,
    private executionClaim: ZLinkExecutionBarrierClaim | undefined,
    readonly yieldAllowed: boolean,
    readonly work?: { readonly lane: 'application' | 'lifecycle'; readonly lifecycleOwner?: object }
  ) {}

  get isSuspended(): boolean {
    return this.suspendSignaled;
  }

  /** False when a seal that does not drain yielded turns won before this resume. */
  resumeExecutionClaim(): boolean {
    return this.executionClaim?.resume() ?? true;
  }

  ensureExecutionAllowed(): void {
    this.executionClaim?.start?.();
  }

  executionAllowed(): boolean | undefined {
    const claim = this.executionClaim;
    const decision = claim?.executionPolicy?.executionDecision(claim.executionOwner);
    if (decision === 'lost') throw claim!.executionPolicy!.executionFailure();
    return decision === undefined ? undefined : decision === 'allowed';
  }

  get boundExecutionClaim(): ZLinkExecutionBarrierClaim | undefined {
    return this.executionClaim;
  }

  get executionPolicy(): ZLinkExecutionPolicy | undefined {
    return this.executionClaim?.executionPolicy;
  }

  get executionOwner(): object | undefined {
    return this.executionClaim?.executionOwner;
  }

  release(): void {
    this.releaseBoundExecutionClaim();
  }

  releaseBoundExecutionClaim(): void {
    this.executionClaim?.release();
    this.executionClaim = undefined;
  }

  get suspended(): Promise<void> {
    if (this.suspendSignaled) {
      return Promise.resolve();
    }
    this.suspendedPromise ??= new Promise((resolve) => {
      this.suspendedResolve = resolve;
    });
    return this.suspendedPromise;
  }

  bindOwner(owner: Promise<unknown>): void {
    this.owner = owner;
  }

  /**
   * Settles when the whole turn ends by any path, including yielded continuations. The owner
   * is bound when the turn's first synchronous segment returns, so it is read after that.
   */
  get completion(): Promise<void> {
    return Promise.resolve()
      .then(() => this.owner)
      .then(
        () => undefined,
        () => undefined
      );
  }

  blockFrameworkOperations(): void {
    this.frameworkOperationsBlocked = true;
  }

  ensureFrameworkOperationAllowed(): void {
    if (this.frameworkOperationsBlocked) {
      throw new Error(
        'A Spot handler cannot start another Framework operation after relocationReady().defer().'
      );
    }
  }

  resetSuspension(): void {
    this.yieldUsed = false;
    this.suspendSignaled = false;
    this.suspendedResolve = undefined;
    this.suspendedPromise = undefined;
  }

  admitYield(): void {
    const current = spotSerialTurnStorage.getStore();
    if (
      current?.turn !== this ||
      !this.yieldAllowed ||
      !current.executor.isActiveTurn(this) ||
      this.yieldUsed
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        'Yield requires the current SpotWide application turn and may be used only once per turn.'
      );
    }
    this.yieldUsed = true;
  }

  async yieldPromise<T>(pending: Promise<T>): Promise<T> {
    this.admitYield();
    return await this.yieldFrameworkPromise(pending);
  }

  /** Suspends a turn only for a Framework-owned lifecycle boundary. */
  async yieldFrameworkPromise<T>(pending: Promise<T>): Promise<T> {
    this.signalSuspended();
    try {
      return await pending;
    } finally {
      await this.awaitResumePermit();
    }
  }

  async resumeOwnerUntilNextYield(): Promise<void> {
    const owner = this.owner;
    if (owner === undefined) {
      return;
    }
    await Promise.race([
      owner.then(
        () => undefined,
        () => undefined
      ),
      this.suspended
    ]);
  }

  private signalSuspended(): void {
    if (this.suspendSignaled) {
      return;
    }
    this.suspendSignaled = true;
    this.executionClaim?.suspend();
    this.suspendedResolve?.();
  }

  private awaitResumePermit(): Promise<void> {
    return new Promise((resolve, reject) => {
      if (!this.postResume(this, resolve, reject)) {
        reject(new Error('ZLink Spot serial executor is closed.'));
      }
    });
  }
}

export function runZLinkSpotSerialTurn<T>(
  executor: ZLinkSpotSerialTurnExecutorLike,
  turn: ZLinkSpotSerialTurn,
  operation: () => Promise<T> | T
): Promise<T> {
  return runZLinkExecutionArea('application', () =>
    spotSerialTurnStorage.run({ executor, turn }, async () => operation())
  );
}

/** Starts work that owns a separate execution gate. */
export function runOutsideZLinkSpotSerialTurn<T>(operation: () => T): T {
  return spotSerialTurnStorage.exit(operation);
}

/** Preserves the lifecycle caller's active Spot turn for re-entry checks. */
export function bindLifecycleCallerSpotTurn<T>(operation: () => T): () => T {
  const caller = spotSerialTurnStorage.getStore();
  if (caller === undefined) return operation;
  return () =>
    caller.executor.isActiveTurn(caller.turn)
      ? spotSerialTurnStorage.run(caller, operation)
      : operation();
}

export function captureZLinkSpotSerialTurn(
  executor?: ZLinkSpotSerialTurnExecutorLike
): ZLinkSpotSerialTurn | undefined {
  const current = spotSerialTurnStorage.getStore();
  if (current === undefined) {
    return undefined;
  }
  if (executor !== undefined && current.executor !== executor) {
    return undefined;
  }
  return current.turn;
}

/** Returns the physical Spot owner only while its captured turn owns the gate. */
export function currentZLinkSpotSerialSourceId(): unknown {
  const current = spotSerialTurnStorage.getStore();
  if (current === undefined || !current.executor.isActiveTurn(current.turn)) {
    return undefined;
  }
  return current.executor.sourceSpotId;
}

export function requireZLinkYieldTurn(capturedTurn?: ZLinkSpotSerialTurn): ZLinkSpotSerialTurn {
  const turn = capturedTurn ?? captureZLinkSpotSerialTurn();
  if (turn === undefined) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.InvalidOperation,
      'Yield requires a current SpotWide application turn.'
    );
  }
  turn.admitYield();
  return turn;
}

export interface ZLinkCapturedExecutionTurn {
  yieldPromise<T>(operation: () => Promise<T>): Promise<T>;
  post(callback: () => void): void;
}

export function captureZLinkExecutionTurn(): ZLinkCapturedExecutionTurn | undefined {
  const current = spotSerialTurnStorage.getStore();
  if (current === undefined) {
    return undefined;
  }
  return {
    yieldPromise: <T>(operation: () => Promise<T>) => {
      const turn = requireZLinkYieldTurn(current.turn);
      let pending: Promise<T>;
      try {
        pending = operation();
      } catch (error) {
        pending = Promise.reject(error);
      }
      return turn.yieldFrameworkPromise(pending);
    },
    post: (callback: () => void) => {
      void current.executor.post(callback);
    }
  };
}

export function isCurrentZLinkSpotSerialTurn(executor: ZLinkSpotSerialTurnExecutorLike): boolean {
  const current = spotSerialTurnStorage.getStore();
  return (
    current !== undefined && current.executor === executor && executor.isActiveTurn(current.turn)
  );
}

export interface ZLinkExecutionBarrierSeal {
  readonly generation: bigint;
  readonly kind: 'close' | 'relocation' | 'activation';
}

function createExecutionBarrierAdmissionException(
  seal: ZLinkExecutionBarrierSeal,
  message: string
) {
  return createInternalFrameworkException(
    seal.kind === 'close'
      ? ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
      : ZLinkFrameworkInternalErrorKind.SpotMoving,
    message
  );
}

export interface ZLinkExecutionBarrierClaim {
  release(): void;
  /** The turn yielded; it no longer runs until resume() admits it again. */
  suspend(): void;
  resume(): boolean;
  start?(): void;
  readonly isSuspended?: boolean;
  readonly executionPolicy?: ZLinkExecutionPolicy;
  readonly executionOwner?: object;
}

function requireClaimExecution(this: ZLinkExecutionBarrierClaim): void {
  const decision = this.executionPolicy?.executionDecision(this.executionOwner);
  if (decision === 'lost') throw this.executionPolicy!.executionFailure();
  if (decision === 'paused')
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
      'Object execution was rejected because Location owner admission is closed.'
    );
}

interface ZLinkExecutionBarrierWaiter {
  readonly member: boolean;
  readonly resolve: (claim: ZLinkExecutionBarrierClaim) => void;
  readonly reject: (reason: unknown) => void;
}

/**
 * Seals application-lane admission and waits for every active Promise turn to
 * finish. A seal generation prevents a stale abort from reopening a newer
 * lifecycle barrier.
 */
export class ZLinkExecutionBarrier {
  private generation = 0n;
  private activeClaims = 0;
  /** Active claims that belong to member Actors of a Spot that relocates without them. */
  private activeMemberClaims = 0;
  private suspendedClaims = 0;
  /** Claims whose turn has started and yielded at least once, until released. */
  private yieldedTurnClaims = 0;
  private currentSeal: ZLinkExecutionBarrierSeal | undefined;
  private readonly admissionWaiters: ZLinkExecutionBarrierWaiter[] = [];
  private readonly quiescenceWaiters = new Set<() => void>();
  private committedSeal?: ZLinkExecutionBarrierSeal;
  private captureExecutionPolicy?: () => ZLinkExecutionPolicy | undefined;
  private captureExecutionOwner?: () => object | undefined;

  /**
   * @param relocatesMembers False for a PerActor Spot: a relocation seal moves the Spot queue only
   * and its member Actors keep running until each one relocates (host relocation §10.2).
   */
  constructor(private readonly relocatesMembers = true) {}

  setExecutionPolicy(
    capture: () => ZLinkExecutionPolicy | undefined,
    captureOwner?: () => object | undefined
  ): void {
    this.captureExecutionPolicy = capture;
    this.captureExecutionOwner = captureOwner;
  }

  allowsExecution(): boolean | undefined {
    const policy = this.captureExecutionPolicy?.();
    const decision = policy?.executionDecision(this.captureExecutionOwner?.());
    if (decision === 'lost') throw policy!.executionFailure();
    return decision === undefined ? undefined : decision === 'allowed';
  }

  waitForExecution(): Promise<void> | undefined {
    const policy = this.captureExecutionPolicy?.();
    const owner = this.captureExecutionOwner?.();
    const decision = policy?.executionDecision(owner);
    if (decision === 'lost') throw policy!.executionFailure();
    if (decision !== 'paused') return;
    return new Promise<void>((resolve, reject) => {
      const wake = (): void => {
        const current = policy!.executionDecision(owner, wake);
        if (current === 'lost') reject(policy!.executionFailure());
        else if (current !== 'paused') resolve();
      };
      wake();
    });
  }

  discard(): void {
    if (this.committedSeal !== undefined) return;
    const seal = this.currentSeal ?? this.seal('close');
    this.commit(seal);
  }

  get isSealed(): boolean {
    return this.currentSeal !== undefined || this.committedSeal !== undefined;
  }

  get isCloseSealed(): boolean {
    return (this.currentSeal ?? this.committedSeal)?.kind === 'close';
  }

  /** True after the Spot's authority left this node. */
  get isRelocated(): boolean {
    return this.committedSeal?.kind === 'relocation';
  }

  enter(member = false): ZLinkExecutionBarrierClaim | Promise<ZLinkExecutionBarrierClaim> {
    const seal = this.committedSeal ?? this.currentSeal;
    if (seal === undefined || !this.holds(seal, member)) return this.createClaim(member);
    if (this.committedSeal !== undefined) {
      throw createExecutionBarrierAdmissionException(
        this.committedSeal,
        'ZLink execution barrier is committed.'
      );
    }
    return new Promise<ZLinkExecutionBarrierClaim>((resolve, reject) => {
      this.admissionWaiters.push({ member, resolve, reject });
    });
  }

  private holds(seal: ZLinkExecutionBarrierSeal, member: boolean): boolean {
    return !member || seal.kind !== 'relocation' || this.relocatesMembers;
  }

  seal(kind: ZLinkExecutionBarrierSeal['kind'] = 'relocation'): ZLinkExecutionBarrierSeal {
    if (this.committedSeal !== undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        'ZLink execution barrier is committed.'
      );
    }
    if (this.currentSeal !== undefined) {
      throw new Error('ZLink execution barrier is already sealed.');
    }
    const seal = Object.freeze({ generation: ++this.generation, kind });
    this.currentSeal = seal;
    return seal;
  }

  async waitForQuiescence(seal: ZLinkExecutionBarrierSeal, signal?: AbortSignal): Promise<void> {
    this.requireCurrent(seal);
    if (this.isQuiescent(seal)) return;
    if (signal?.aborted === true) throw signal.reason;
    await new Promise<void>((resolve, reject) => {
      const complete = () => {
        if (!this.isQuiescent(seal)) return;
        this.quiescenceWaiters.delete(complete);
        signal?.removeEventListener('abort', abort);
        resolve();
      };
      const abort = () => {
        this.quiescenceWaiters.delete(complete);
        reject(signal?.reason);
      };
      this.quiescenceWaiters.add(complete);
      signal?.addEventListener('abort', abort, { once: true });
    });
    this.requireCurrent(seal);
  }

  /**
   * Spot messaging §7 step 1: a Close that keeps admission open still lets every
   * already-started (yielded) turn finish in its generation before cleanup.
   */
  async waitForStartedTurns(signal?: AbortSignal): Promise<void> {
    if (this.yieldedTurnClaims === 0) return;
    if (signal?.aborted === true) throw signal.reason;
    await new Promise<void>((resolve, reject) => {
      const complete = () => {
        if (this.yieldedTurnClaims !== 0) return;
        this.quiescenceWaiters.delete(complete);
        signal?.removeEventListener('abort', abort);
        resolve();
      };
      const abort = () => {
        this.quiescenceWaiters.delete(complete);
        reject(signal?.reason);
      };
      this.quiescenceWaiters.add(complete);
      signal?.addEventListener('abort', abort, { once: true });
    });
  }

  abort(seal: ZLinkExecutionBarrierSeal): boolean {
    if (!this.isCurrent(seal)) return false;
    this.currentSeal = undefined;
    for (const waiter of this.admissionWaiters) waiter.resolve(this.createClaim(waiter.member));
    this.admissionWaiters.length = 0;
    return true;
  }

  commit(seal: ZLinkExecutionBarrierSeal): boolean {
    if (!this.isCurrent(seal)) return false;
    this.currentSeal = undefined;
    this.committedSeal = seal;
    const error = createExecutionBarrierAdmissionException(
      seal,
      'ZLink execution barrier is committed.'
    );
    for (const waiter of this.admissionWaiters) waiter.reject(error);
    this.admissionWaiters.length = 0;
    return true;
  }

  isCurrent(seal: ZLinkExecutionBarrierSeal): boolean {
    return this.currentSeal?.generation === seal.generation;
  }

  private isQuiescent(seal: ZLinkExecutionBarrierSeal): boolean {
    const held = this.activeClaims - (this.holds(seal, true) ? 0 : this.activeMemberClaims);
    return held === 0 && (seal.kind !== 'close' || this.suspendedClaims === 0);
  }

  private notifyQuiescence(): void {
    for (const waiter of [...this.quiescenceWaiters]) waiter();
  }

  private countActive(member: boolean, delta: 1 | -1): void {
    this.activeClaims += delta;
    if (member) this.activeMemberClaims += delta;
  }

  private createClaim(member: boolean): ZLinkExecutionBarrierClaim {
    const allowed = this.captureExecutionPolicy?.();
    const executionOwner = this.captureExecutionOwner?.();
    this.countActive(member, 1);
    let state: 'active' | 'suspended' | 'released' = 'active';
    let yielded = false;
    const release = () => {
      if (state === 'released') return;
      if (state === 'active') this.countActive(member, -1);
      else this.suspendedClaims--;
      if (yielded) this.yieldedTurnClaims--;
      state = 'released';
      this.notifyQuiescence();
    };
    const claim: ZLinkExecutionBarrierClaim = {
      release,
      get isSuspended() {
        return state === 'suspended';
      },
      executionPolicy: allowed,
      executionOwner,
      start: requireClaimExecution,
      suspend: () => {
        if (state !== 'active') return;
        state = 'suspended';
        if (!yielded) {
          yielded = true;
          this.yieldedTurnClaims++;
        }
        this.countActive(member, -1);
        this.suspendedClaims++;
        this.notifyQuiescence();
      },
      resume: () => {
        if (state !== 'suspended') return state === 'active';
        try {
          const seal = this.committedSeal ?? this.currentSeal;
          if (
            seal !== undefined &&
            this.holds(seal, member) &&
            (this.committedSeal !== undefined || seal.kind !== 'close')
          ) {
            release();
            return false;
          }
        } catch (error) {
          release();
          throw error;
        }
        state = 'active';
        this.suspendedClaims--;
        this.countActive(member, 1);
        return true;
      }
    };
    return claim;
  }

  private requireCurrent(seal: ZLinkExecutionBarrierSeal): void {
    if (!this.isCurrent(seal)) {
      throw new Error(`ZLink execution barrier generation '${seal.generation}' is stale.`);
    }
  }
}

export type ZLinkRuntimeTaskFailureHandler = (failure: ZLinkRuntimeTaskFailure) => void;
export type ZLinkRuntimeTaskCallback = (signal: AbortSignal) => Promise<void> | void;

export class ZLinkRuntimeTaskErrorSink {
  private readonly handlers = new Set<ZLinkRuntimeTaskFailureHandler>();

  onRuntimeTaskException(handler: ZLinkRuntimeTaskFailureHandler): () => void {
    this.handlers.add(handler);
    return () => {
      this.handlers.delete(handler);
    };
  }

  reportHandlerException(error: unknown): void {
    this.reportRuntimeTaskException('handler', error);
  }

  reportRuntimeTaskException(taskName: string, error: unknown): void {
    for (const handler of this.handlers) {
      try {
        handler({ taskName, error });
      } catch {
        // Error sinks must not create a second unhandled failure path.
      }
    }
  }
}

export class ZLinkRuntimeTaskRunner {
  constructor(
    readonly errorSink: ZLinkRuntimeTaskErrorSink,
    private readonly shutdownSignal: AbortSignal
  ) {}

  runDetached(taskName: string, callback: ZLinkRuntimeTaskCallback): void {
    void this.run(taskName, callback);
  }

  run(taskName: string, callback: ZLinkRuntimeTaskCallback): Promise<void> {
    return Promise.resolve()
      .then(() => callback(this.shutdownSignal))
      .catch((error) => {
        if (isCancellationError(error, this.shutdownSignal)) {
          return;
        }
        this.errorSink.reportRuntimeTaskException(taskName, error);
      });
  }

  reportErrorSinkFailure(_taskName: string, _error: unknown): void {
    // Mirrors the dotnet no-op: a broken error sink must not fail the runtime.
  }
}

export class ZLinkFrameworkExecutionState {
  private readonly disposal = new RuntimeDisposal();
  readonly abortController = new AbortController();
  readonly errorSink = new ZLinkRuntimeTaskErrorSink();
  readonly taskRunner = new ZLinkRuntimeTaskRunner(this.errorSink, this.abortController.signal);
  readonly listenerTasks: Promise<void>[] = [];

  constructor(readonly context: { dispose(): Promise<void> }) {}

  dispose(): Promise<void> {
    return this.disposal.run(async () => {
      this.abortController.abort();
      await this.waitForListenerTasks();
      await this.context.dispose();
    });
  }

  private async waitForListenerTasks(): Promise<void> {
    if (this.listenerTasks.length === 0) {
      return;
    }
    for (const result of await Promise.allSettled(this.listenerTasks)) {
      if (
        result.status === 'rejected' &&
        !isCancellationError(result.reason, this.abortController.signal)
      ) {
        this.errorSink.reportRuntimeTaskException('listener', result.reason);
      }
    }
  }
}

function isCancellationError(error: unknown, signal?: AbortSignal): boolean {
  if (isAbortError(error)) {
    return true;
  }
  return signal?.aborted === true && error === signal.reason;
}
