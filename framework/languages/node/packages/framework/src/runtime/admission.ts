import { AsyncLocalStorage } from 'node:async_hooks';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from './framework-errors-internal';
import { isPromiseLike } from './abort';
import { ReceiveKind, type ReceiveRecord } from './foundation/service-runtime-contracts';
export type ZLinkExecutionDecision = 'allowed' | 'paused' | 'lost';

const membershipTrackingContext = new AsyncLocalStorage<
  Map<ZLinkRuntimeAdmissionGate, { active: boolean }>
>();

export interface ZLinkExecutionPolicy {
  executionDecision(
    owner: object | undefined,
    wake?: () => void
  ): ZLinkExecutionDecision | undefined;
  executionFailure(): Error;
}

const BACKING_ARRAY_COMPACTION_MIN_HEAD = 1024;

/** Runs host admission inside the domain's request completion boundary. */
export type ZLinkMeshDispatchAdmission = <TReceiver = void, TContext = void>(
  dispatch: (this: TReceiver, context: TContext) => void | Promise<void>,
  onRejected?: (this: TReceiver, error: unknown, context: TContext) => void | Promise<void>,
  receiver?: TReceiver,
  context?: TContext
) => void | Promise<void>;

/** 소비한 배열 prefix가 정리 조건에 도달했는지 판정합니다. */
export function shouldCompactBackingArray(head: number, length: number): boolean {
  return head >= BACKING_ARRAY_COMPACTION_MIN_HEAD && head * 2 >= length;
}

export class ZLinkRuntimeAdmissionGate {
  private runtimeRefusal?: () => ZLinkFrameworkInternalErrorKind | undefined;

  /** The host lifecycle owns the refusal kind; the gate only samples it. */
  setRuntimeRefusal(provider: () => ZLinkFrameworkInternalErrorKind | undefined): void {
    this.runtimeRefusal = provider;
  }

  /** Samples host lifecycle once at public call admission, before any deferred work. */
  requireCall(): void {
    const refusal = this.runtimeRefusal?.();
    if (refusal === undefined) return;
    throw createInternalFrameworkException(
      refusal,
      refusal === ZLinkFrameworkInternalErrorKind.InvalidOperation
        ? 'Public call requires a started Framework runtime.'
        : 'Public call was rejected because the Framework runtime stopped.'
    );
  }

  private readonly meshes = new Map<string, ZLinkMeshAdmissionState>();
  private membershipOpen = true;
  private membershipRefusalKind: ZLinkFrameworkInternalErrorKind =
    ZLinkFrameworkInternalErrorKind.SpotMoving;
  private inFlightMembership = 0;
  private membershipWaiters: Array<{
    readonly resolve: () => void;
    readonly reject: (error: unknown) => void;
  }> = [];

  /** Closes admission for new create, Join, and LeaveActor operations (host relocation §7). */
  closeMembershipAdmission(
    reason: ZLinkFrameworkInternalErrorKind = ZLinkFrameworkInternalErrorKind.SpotMoving
  ): void {
    this.membershipOpen = false;
    this.membershipRefusalKind = reason;
  }

  /** Reopens membership admission if relocation stays in Serving (host relocation §7). */
  openMembershipAdmission(): void {
    this.membershipOpen = true;
  }

  get isMembershipAdmissionOpen(): boolean {
    return this.membershipOpen;
  }

  get hasActiveMembershipOperations(): boolean {
    return this.inFlightMembership > 0;
  }

  get isInMembershipOperation(): boolean {
    return membershipTrackingContext.getStore()?.get(this)?.active === true;
  }

  requireMembershipAdmission(operation: string): void {
    if (this.membershipOpen) return;
    throw createInternalFrameworkException(
      this.membershipRefusalKind,
      `${operation} was rejected because membership admission is closed.`
    );
  }

  /** Claims an accepted create, Join, or LeaveActor slot; nested calls share the outer claim. */
  claimMembershipOperation(operation: string): () => void {
    const active = membershipTrackingContext.getStore();
    if (active?.get(this)?.active === true) return () => {};
    this.requireMembershipAdmission(operation);
    return this.countMembershipOperation();
  }

  private countMembershipOperation(): () => void {
    this.inFlightMembership += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.inFlightMembership -= 1;
      if (this.inFlightMembership === 0 && this.membershipWaiters.length > 0) {
        const waiters = this.membershipWaiters;
        this.membershipWaiters = [];
        for (const waiter of waiters) waiter.resolve();
      }
    };
  }

  private get hasCurrentMembershipClaim(): boolean {
    return membershipTrackingContext.getStore()?.get(this)?.active === true;
  }

  async runMembershipOperation<T>(
    operation: string,
    work: () => Promise<T> | T,
    lifetime: 'shared' | 'independent' = 'shared'
  ): Promise<T> {
    // A local creation target can outlive the accepted caller that submitted it.
    const inherited = this.hasCurrentMembershipClaim;
    if (inherited && lifetime === 'shared') return await work();
    const active = membershipTrackingContext.getStore();
    const release = inherited
      ? this.countMembershipOperation()
      : this.claimMembershipOperation(operation);
    const token = { active: true };
    const next = new Map<ZLinkRuntimeAdmissionGate, { active: boolean }>(active);
    next.set(this, token);
    try {
      return await membershipTrackingContext.run(next, work);
    } finally {
      token.active = false;
      next.delete(this);
      release();
    }
  }

  async runMembershipOperationIfOpen<T>(
    operation: string,
    work: () => Promise<T> | T
  ): Promise<
    | { readonly admitted: true; readonly value: T }
    | { readonly admitted: false; readonly refusalKind: ZLinkFrameworkInternalErrorKind }
  > {
    if (this.hasCurrentMembershipClaim) {
      return { admitted: true, value: await work() };
    }
    if (!this.membershipOpen) {
      return { admitted: false, refusalKind: this.membershipRefusalKind };
    }
    const active = membershipTrackingContext.getStore();
    const release = this.claimMembershipOperation(operation);
    const token = { active: true };
    const next = new Map<ZLinkRuntimeAdmissionGate, { active: boolean }>(active);
    next.set(this, token);
    try {
      return { admitted: true, value: await membershipTrackingContext.run(next, work) };
    } finally {
      token.active = false;
      next.delete(this);
      release();
    }
  }

  /** Waits for already-accepted create, Join, and LeaveActor operations to finish. */
  awaitMembershipDrain(signal?: AbortSignal): Promise<void> {
    if (this.inFlightMembership === 0) return Promise.resolve();
    if (signal?.aborted === true) return Promise.reject(signal.reason);
    return new Promise<void>((resolve, reject) => {
      const waiter = {
        resolve: () => {
          signal?.removeEventListener('abort', onAbort);
          resolve();
        },
        reject: (error: unknown) => {
          signal?.removeEventListener('abort', onAbort);
          reject(error);
        }
      };
      const onAbort = () => {
        const index = this.membershipWaiters.indexOf(waiter);
        if (index >= 0) this.membershipWaiters.splice(index, 1);
        waiter.reject(signal!.reason);
      };
      this.membershipWaiters.push(waiter);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  /**
   * Location runtime §5: the host's single new-work decision (local admission deadline and host
   * execution combination). A host without a Location Store has no such block.
   */
  constructor(readonly ownerAdmissionOpen: () => boolean = () => true) {}

  private executionRuntime?: () =>
    | {
        readonly boundExecutionUsable: boolean;
        readonly lastReopenedAtMs?: number;
        readonly lastReopenedMonotonicMs?: number;
        captureExecutionTerm?(): number | undefined;
        checkExecutionTerm?(createdIn: number): ZLinkExecutionDecision;
        waitForExecutionTerm?(createdIn: number, signal?: AbortSignal): Promise<void>;
        executionAllowed(owner: object | undefined): boolean;
        executionDecision(owner: object | undefined, wake?: () => void): ZLinkExecutionDecision;
        executionFailure(): Error;
      }
    | undefined;

  setExecutionRuntime(provider: NonNullable<ZLinkRuntimeAdmissionGate['executionRuntime']>): void {
    this.executionRuntime = provider;
  }

  captureExecutionTerm(): number | undefined {
    return this.executionRuntime?.()?.captureExecutionTerm?.();
  }

  checkExecutionTerm(createdIn: number | undefined): ZLinkExecutionDecision | undefined {
    if (createdIn === undefined) return undefined;
    return this.executionRuntime?.()?.checkExecutionTerm?.(createdIn);
  }

  waitForExecutionTerm(createdIn: number | undefined, signal?: AbortSignal): Promise<void> {
    if (createdIn === undefined) return Promise.resolve();
    return (
      this.executionRuntime?.()?.waitForExecutionTerm?.(createdIn, signal) ?? Promise.resolve()
    );
  }

  executionAllowed(owner: object | undefined): boolean | undefined {
    return this.executionRuntime?.()?.executionAllowed(owner);
  }

  get lastReopenedMonotonicMs(): number | undefined {
    return this.executionRuntime?.()?.lastReopenedMonotonicMs;
  }

  get lastReopenedAtMs(): number | undefined {
    return this.executionRuntime?.()?.lastReopenedAtMs;
  }

  executionDecision(
    owner: object | undefined,
    wake?: () => void
  ): ZLinkExecutionDecision | undefined {
    const runtime = this.executionRuntime?.();
    return runtime?.executionDecision(owner, wake);
  }

  executionFailure(): Error {
    return this.executionRuntime!()!.executionFailure();
  }

  get acceptsNewWork(): boolean {
    if (!this.ownerAdmissionOpen()) return false;
    for (const state of this.meshes.values()) {
      if (state.sealed) return false;
    }
    return true;
  }

  register(meshName: string): void {
    if (!this.meshes.has(meshName)) {
      this.meshes.set(meshName, {
        sealed: false,
        sealedReason: ZLinkFrameworkInternalErrorKind.RequestRejected,
        active: 0,
        waiters: [],
        waiterHead: 0,
        waiterCount: 0
      });
    }
  }

  accepts(meshName: string, kind?: ReceiveRecord['kind']): boolean {
    return this.isOpen(this.requireState(meshName), kind);
  }

  isSealed(meshName: string): boolean {
    return this.requireState(meshName).sealed;
  }

  pending(meshName: string): number {
    return this.requireState(meshName).active;
  }

  seal(
    meshName: string,
    reason: ZLinkFrameworkInternalErrorKind = ZLinkFrameworkInternalErrorKind.RequestRejected
  ): void {
    const state = this.requireState(meshName);
    state.sealed = true;
    state.sealedReason = reason;
  }

  close(): void {
    this.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.RuntimeShutdown);
    for (const state of this.meshes.values()) {
      state.sealed = true;
      state.sealedReason = ZLinkFrameworkInternalErrorKind.RuntimeShutdown;
    }
  }

  claim(
    meshName: string,
    operation: string,
    kind?: ReceiveRecord['kind'],
    queued = false
  ): ZLinkApplicationWorkClaim {
    const state = this.enter(meshName, operation, kind, queued);
    let closed = false;
    return {
      close: () => {
        if (closed) return;
        closed = true;
        exitAdmission(state);
      }
    };
  }

  /**
   * Runs one admitted unit of work. Work that completes synchronously leaves
   * admission in the same turn; asynchronous work leaves it from the single
   * continuation on its result.
   */
  run<T, TReceiver = void, TContext = void>(
    meshName: string,
    operation: string,
    work: (this: TReceiver, context: TContext) => T | Promise<T>,
    kind?: ReceiveRecord['kind'],
    onRejected?: (this: TReceiver, error: unknown, context: TContext) => T | Promise<T>,
    receiver?: TReceiver,
    context?: TContext,
    queued = false
  ): T | Promise<T> {
    let state: ZLinkMeshAdmissionState;
    let result: T | Promise<T>;
    try {
      state = this.enter(meshName, operation, kind, queued);
    } catch (error) {
      // The domain owns admission rejection completion, just as it owns handler failure.
      return onRejected === undefined
        ? Promise.reject(error)
        : onRejected.call(receiver as TReceiver, error, context as TContext);
    }
    try {
      result = work.call(receiver as TReceiver, context as TContext);
    } catch (error) {
      exitAdmission(state);
      return Promise.reject(error);
    }
    if (!isPromiseLike(result)) {
      exitAdmission(state);
      return result;
    }
    return Promise.resolve(result).then(
      (value) => {
        exitAdmission(state);
        return value;
      },
      (error: unknown) => {
        exitAdmission(state);
        throw error;
      }
    );
  }

  private isOpen(state: ZLinkMeshAdmissionState, kind?: ReceiveRecord['kind']): boolean {
    return (
      !state.sealed &&
      (kind === ReceiveKind.NodeSend ||
        kind === ReceiveKind.NodeRequest ||
        kind === ReceiveKind.ChannelSend ||
        kind === ReceiveKind.ChannelRequest ||
        (kind === ReceiveKind.ActorSend ||
        kind === ReceiveKind.ActorRequest ||
        kind === ReceiveKind.SpotSend ||
        kind === ReceiveKind.SpotRequest ||
        kind === ReceiveKind.SpotMulticast
          ? (this.executionRuntime?.()?.boundExecutionUsable ?? this.ownerAdmissionOpen())
          : this.ownerAdmissionOpen()))
    );
  }

  private enter(
    meshName: string,
    operation: string,
    kind?: ReceiveRecord['kind'],
    queued = false
  ): ZLinkMeshAdmissionState {
    const state = this.requireState(meshName);
    if (queued ? !state.sealed : this.isOpen(state, kind)) {
      state.active += 1;
      return state;
    }
    throw createInternalFrameworkException(
      this.meshRefusalReason(state),
      `${operation} was rejected because framework admission is closed.`
    );
  }

  awaitZero(meshName: string, signal?: AbortSignal): Promise<void> {
    const state = this.requireState(meshName);
    if (state.active === 0) return Promise.resolve();
    if (signal?.aborted === true) return Promise.reject(signal.reason);
    return new Promise<void>((resolve, reject) => {
      const complete = () => {
        signal?.removeEventListener('abort', abort);
        resolve();
      };
      const abort = () => {
        const index = state.waiters.indexOf(complete, state.waiterHead);
        if (index >= 0) {
          state.waiters[index] = undefined;
          state.waiterCount -= 1;
          advanceWaiterHead(state);
          compactWaiters(state);
        }
        reject(signal?.reason);
      };
      state.waiters.push(complete);
      state.waiterCount += 1;
      signal?.addEventListener('abort', abort, { once: true });
    });
  }

  requireRequest(operation: string, meshName?: string): void {
    this.requireCall();
    if (meshName === undefined) {
      if (this.acceptsNewWork) return;
    } else if (this.accepts(meshName)) {
      return;
    }
    throw createInternalFrameworkException(
      this.refusalReason(meshName),
      `${operation} was rejected because framework admission is closed.`
    );
  }

  requireActorCreate(actorId: string, meshName?: string): void {
    this.requireObjectCreate(`Actor '${actorId}' create`, meshName);
  }

  /** Checks runtime lifecycle, mesh seal, and execution right for an already-accepted actor create. */
  requireAcceptedActorCreate(actorId: string, meshName?: string): void {
    this.requireObjectCreate(`Actor '${actorId}' create`, meshName, true);
  }

  requireSpotCreate(operation: string, meshName?: string): void {
    this.requireObjectCreate(operation, meshName);
  }

  private requireObjectCreate(
    operation: string,
    meshName?: string,
    allowClosedMembership = false
  ): void {
    // Call misuse (such as calling before start) takes precedence over create admission closure.
    this.requireCall();
    // Public creates never inherit an outer accepted operation's membership claim.
    // Relocation/shutdown membership closure takes precedence over paused execution right.
    if (!allowClosedMembership && !this.membershipOpen) {
      this.requireMembershipAdmission(operation);
    }
    if (meshName === undefined) {
      if (this.acceptsNewWork) return;
    } else if (this.meshes.has(meshName)) {
      if (this.accepts(meshName)) return;
    } else if (this.ownerAdmissionOpen()) {
      return;
    }
    const reason =
      meshName !== undefined && this.meshes.has(meshName)
        ? this.refusalReason(meshName)
        : this.firstSealedReason();
    throw createInternalFrameworkException(
      reason === ZLinkFrameworkInternalErrorKind.RuntimeShutdown
        ? ZLinkFrameworkInternalErrorKind.RuntimeShutdown
        : reason === ZLinkFrameworkInternalErrorKind.SpotMoving
          ? ZLinkFrameworkInternalErrorKind.SpotMoving
          : ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable,
      `${operation} request was rejected because framework admission is closed.`
    );
  }

  private meshRefusalReason(state: ZLinkMeshAdmissionState): ZLinkFrameworkInternalErrorKind {
    return state.sealed ? state.sealedReason : ZLinkFrameworkInternalErrorKind.RuntimeShutdown;
  }

  private refusalReason(meshName?: string): ZLinkFrameworkInternalErrorKind {
    return meshName === undefined
      ? this.firstSealedReason()
      : this.meshRefusalReason(this.requireState(meshName));
  }

  private requireState(meshName: string): ZLinkMeshAdmissionState {
    const state = this.meshes.get(meshName);
    if (state !== undefined) return state;
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RouteNotConnected,
      `RouteMesh '${meshName}' is not registered.`
    );
  }

  private firstSealedReason(
    fallback = ZLinkFrameworkInternalErrorKind.RuntimeShutdown
  ): ZLinkFrameworkInternalErrorKind {
    for (const state of this.meshes.values()) {
      if (state.sealed) return state.sealedReason;
    }
    return fallback;
  }
}

export interface ZLinkApplicationWorkClaim {
  close(): void;
}

interface ZLinkMeshAdmissionState {
  sealed: boolean;
  sealedReason: ZLinkFrameworkInternalErrorKind;
  active: number;
  readonly waiters: Array<(() => void) | undefined>;
  waiterHead: number;
  waiterCount: number;
}

function exitAdmission(state: ZLinkMeshAdmissionState): void {
  state.active -= 1;
  if (state.active === 0) {
    let resolve: (() => void) | undefined;
    while ((resolve = takeWaiter(state)) !== undefined) resolve();
  }
}

function takeWaiter(state: ZLinkMeshAdmissionState): (() => void) | undefined {
  advanceWaiterHead(state);
  const waiter = state.waiters[state.waiterHead];
  if (waiter === undefined) return undefined;
  state.waiters[state.waiterHead] = undefined;
  state.waiterHead += 1;
  state.waiterCount -= 1;
  compactWaiters(state);
  return waiter;
}

function advanceWaiterHead(state: ZLinkMeshAdmissionState): void {
  while (state.waiterHead < state.waiters.length && state.waiters[state.waiterHead] === undefined) {
    state.waiterHead += 1;
  }
}

function compactWaiters(state: ZLinkMeshAdmissionState): void {
  if (state.waiterCount === 0) {
    state.waiters.length = 0;
    state.waiterHead = 0;
  } else if (shouldCompactBackingArray(state.waiterHead, state.waiters.length)) {
    state.waiters.splice(0, state.waiterHead);
    state.waiterHead = 0;
  }
}
