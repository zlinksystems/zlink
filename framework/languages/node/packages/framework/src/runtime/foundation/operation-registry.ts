import type { Type } from '../../contracts/Common/CoreTypes';
import { UINT64_MAX } from '@zlink-systems/stream-wire';
import { createAbortError, NORMAL_COMPLETION } from '../abort';
import { ZLinkSentRequests } from './sent-requests';
import type { ZLinkOutboundCall } from '../diagnostics/encode-failure';
export interface OperationClock {
  now(): number;
}

export class OperationTimeoutError extends Error {
  constructor(readonly operationId: bigint) {
    super(`Operation ${operationId} timed out.`);
    this.name = 'OperationTimeoutError';
  }
}

export class OperationCancelledError extends Error {
  constructor(
    readonly operationId: bigint,
    message = 'Operation was cancelled.'
  ) {
    super(message);
    this.name = 'OperationCancelledError';
  }
}

// Snapshot fields on the existing pending entry, populated only for Node direct debug.
export interface NodeRequestProgress {
  nodeRequestStartedMs?: number;
  routeSelectedMs?: number;
  routeGeneration?: bigint;
  peerAdmittedMs?: number;
  bindingSubmittedMs?: number;
  bindingAdmittedMs?: number;
  replyReceivedMs?: number;
  localDispatchMs?: number;
}

export interface OperationHandle<T> extends NodeRequestProgress, ZLinkOutboundCall {
  readonly id: bigint;
  readonly deadlineMs: number | undefined;
  readonly signal: AbortSignal;
  readonly promise?: Promise<T>;
  /** Takes back a request that waits for room; one that was sent is left alone. */
  withdraw?: () => boolean;
  complete(value: T): boolean;
  fail(reason: unknown): boolean;
  takeFailure(reason: unknown): boolean;
  resolveCaller(value: T): boolean;
  rejectCaller(reason: unknown): boolean;
  isPending(): boolean;
  hasObserver(): boolean;
  setFailureDispatcher(dispatcher: (reason: unknown) => void): void;
  clearFailureDispatcher(dispatcher: (reason: unknown) => void): void;
  setObserver(observer: OperationObserver<T, unknown>, context?: unknown): void;
  deferCompletion(): void;
  reply(value: T): boolean;
  replyFailure(reason: unknown): boolean;
  setSignal(signal: AbortSignal | undefined): void;
  mapCaller(onValue: (value: unknown) => unknown, onFailure: (error: unknown) => unknown): boolean;
  /** Counts this request as sent until its result. A request that already ended is not counted. */
  markSent(): void;
}

export interface PendingOperation<T> extends OperationHandle<T> {
  readonly promise: Promise<T>;
  replyType?: Type<unknown>;
}

/**
 * Receives an operation's terminal at the place it is taken from the
 * registry. One long-lived observer serves every observed operation, so an
 * observed registration creates no Promise or per-operation callback.
 */
export interface OperationObserver<T, Context> {
  operationCompleted(id: bigint, value: T, context: Context | undefined): void;
  operationFailed(id: bigint, reason: unknown, context: Context | undefined): void;
}

class RegistryOperation<T, Context> implements OperationHandle<T>, OperationObserver<T, Context> {
  deadlinePrev: Entry<T, Context> | undefined = undefined;
  deadlineNext: Entry<T, Context> | undefined = undefined;
  deadlineSlot = -1;
  declare replyType?: Type<unknown>;
  declare nodeRequestStartedMs?: number;
  declare routeSelectedMs?: number;
  declare routeGeneration?: bigint;
  declare peerAdmittedMs?: number;
  declare bindingSubmittedMs?: number;
  declare bindingAdmittedMs?: number;
  declare replyReceivedMs?: number;
  declare localDispatchMs?: number;
  declare withdraw?: () => boolean;
  declare payloadEncodeFailed?: boolean;
  promise?: Promise<T>;
  resolve?: (value: T | PromiseLike<T>) => void;
  reject?: (reason: unknown) => void;
  observer?: OperationObserver<T, Context>;
  failureDispatcher?: (reason: unknown) => void;
  private stop?: AbortController;
  sent = false;
  private callerValue?: (value: unknown) => unknown;
  private callerFailure?: (error: unknown) => unknown;
  constructor(
    private readonly registry: OperationRegistry<T, Context>,
    readonly id: bigint,
    readonly deadlineMs: number | undefined,
    public context: Context | undefined
  ) {}
  complete(value: T): boolean {
    if (this.promise !== undefined) this.observer = undefined;
    return this.registry.completeEntry(this, value);
  }
  reply(value: T): boolean {
    if (!this.isPending()) return false;
    if (this.promise === undefined || this.observer === undefined)
      return this.registry.completeEntry(this, value);
    const observer = this.observer;
    this.observer = this;
    observer.operationCompleted(this.id, value, this.context);
    return true;
  }

  replyFailure(reason: unknown): boolean {
    if (!this.isPending()) return false;
    if (this.promise === undefined || this.observer === undefined) return this.fail(reason);
    const observer = this.observer;
    this.observer = this;
    observer.operationFailed(this.id, reason, this.context);
    return true;
  }
  get signal(): AbortSignal {
    if (this.stop === undefined && !this.isPending()) return AbortSignal.abort(createAbortError());
    return (this.stop ??= new AbortController()).signal;
  }
  setSignal(signal: AbortSignal | undefined): void {
    if (signal?.aborted === true) this.fail(signal.reason ?? createAbortError());
    else signal?.addEventListener('abort', this, { once: true, signal: this.signal });
  }
  handleEvent(event: Event): void {
    this.fail((event.target as AbortSignal).reason ?? createAbortError());
  }
  endAdmission(): void {
    // Spec 01 §9: the caller has its result only after its request can no longer be sent.
    this.withdraw?.();
    this.stop?.abort(NORMAL_COMPLETION);
  }
  mapCaller(onValue: (value: unknown) => unknown, onFailure: (error: unknown) => unknown): boolean {
    if (this.resolve === undefined || this.reject === undefined) return false;
    const value = this.callerValue;
    const failure = this.callerFailure;
    this.callerValue =
      value === undefined
        ? onValue
        : (reply) => {
            let mapped;
            try {
              mapped = value(reply);
            } catch (error) {
              throw onFailure(error);
            }
            return onValue(mapped);
          };
    this.callerFailure =
      failure === undefined
        ? onFailure
        : (error) => {
            let mapped = error;
            try {
              mapped = failure(error);
            } catch (reason) {
              mapped = reason;
            }
            return onFailure(mapped);
          };
    return true;
  }

  fail(reason: unknown): boolean {
    return this.registry.fail(this.id, reason);
  }
  takeFailure(reason: unknown): boolean {
    return this.registry.takeFailureEntry(this, reason);
  }
  isPending(): boolean {
    return (
      (this.resolve !== undefined || this.observer !== undefined) && this.registry.hasEntry(this.id)
    );
  }
  markSent(): void {
    if (!this.isPending()) return;
    this.sent = true;
    this.registry.sentRequests.begin();
  }
  setFailureDispatcher(dispatcher: (reason: unknown) => void): void {
    if (!this.registry.setFailureDispatcher(this.id, dispatcher) && this.promise !== undefined)
      void this.promise.then(undefined, dispatcher);
  }
  clearFailureDispatcher(dispatcher: (reason: unknown) => void): void {
    this.registry.clearFailureDispatcher(this.id, dispatcher);
  }
  hasObserver(): boolean {
    return this.observer !== undefined;
  }
  setObserver(observer: OperationObserver<T, Context>, context?: Context): void {
    if (context !== undefined) this.context = context;
    this.observer = observer;
  }
  deferCompletion(): void {
    this.observer = this;
  }
  operationCompleted(): void {}
  operationFailed(): void {}
  resolveCaller(value: T): boolean {
    const resolve = this.resolve,
      reject = this.reject,
      map = this.callerValue;
    this.resolve = undefined;
    this.reject = undefined;
    this.callerValue = undefined;
    this.callerFailure = undefined;
    if (resolve === undefined) return false;
    try {
      resolve(map === undefined ? value : (map(value) as T));
    } catch (error) {
      reject?.(error);
    }
    return true;
  }
  rejectCaller(reason: unknown): boolean {
    const reject = this.reject,
      map = this.callerFailure;
    this.resolve = undefined;
    this.reject = undefined;
    this.callerValue = undefined;
    this.callerFailure = undefined;
    if (reject === undefined) return false;
    let failure = reason;
    try {
      if (map !== undefined) failure = map(reason);
    } catch (error) {
      failure = error;
    }
    reject(failure);
    return true;
  }
}
type Entry<T, Context> = RegistryOperation<T, Context>;

const DEADLINE_ROTATION_MS = 256;
const DEADLINE_SLOT_MASK = DEADLINE_ROTATION_MS - 1;
const DEADLINE_BUDGET_CHECK_MASK = 1023;
const MAX_SAFE_SWEEP_TICK = Number.MAX_SAFE_INTEGER - DEADLINE_ROTATION_MS;

const systemClock: OperationClock = {
  now: () => performance.now()
};

/** Owns request completion so reply, timeout, cancellation, and shutdown race safely. */
export class OperationRegistry<T, Context = unknown> {
  readonly sentRequests = new ZLinkSentRequests();
  private readonly entries = new Map<bigint, Entry<T, Context>>();
  private nextId = 1n;
  private nextRotationMs: number;
  private reservedVisitMs = Infinity;
  private nextSweepTick: number;
  // Resumable visit cursor for turnDeadlineMs budget enforcement (spec 01 §10.1).
  private sweepActive = false;
  private sweepPhase: 'expire' | 'nextVisit' = 'expire';
  private sweepTick = 0;
  private sweepEndTick = 0;
  private sweepNowMs = 0;
  private sweepNextRotationMs = 0;
  private sweepEarliestUpcoming = Infinity;
  private sweepCursor: Entry<T, Context> | undefined = undefined;
  private sweepInspected = 0;
  /** @internal Number of ring entries inspected during the most recent `expire()` call. */
  lastExpireInspectedEntries = 0;
  // Spec 01 §10.1 default index: 256 x 1 ms slot ring with intrusive doubly-linked lists.
  // The entries table alone grants the terminal; slots hold visit references only.
  private readonly slotHeads: Array<Entry<T, Context> | undefined> = new Array(
    DEADLINE_ROTATION_MS
  ).fill(undefined);
  private readonly slotTails: Array<Entry<T, Context> | undefined> = new Array(
    DEADLINE_ROTATION_MS
  ).fill(undefined);
  private readonly slotMask = new Int32Array(DEADLINE_ROTATION_MS >>> 5);
  private closed = false;

  constructor(
    private readonly clock: OperationClock = systemClock,
    private readonly onPendingChanged?: () => void,
    private readonly terminalError: (reason: unknown) => unknown = (reason) => reason
  ) {
    const nowMs = this.clock.now();
    this.nextRotationMs = nowMs + DEADLINE_ROTATION_MS;
    this.nextSweepTick = Math.floor(nowMs) + 1;
  }

  register(
    timeoutMs: number,
    timeoutOwner: 'registry' | 'sender' = 'registry',
    context?: Context,
    absoluteDeadlineMs?: number
  ): PendingOperation<T> {
    if (this.closed) throw new Error('Operation registry is closed.');
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw new RangeError('timeoutMs must be a non-negative finite number.');
    }
    const id = this.allocateId();
    const deadlineMs =
      timeoutOwner === 'registry'
        ? (absoluteDeadlineMs ?? this.clock.now() + timeoutMs)
        : undefined;
    const entry = new RegistryOperation(this, id, deadlineMs, context);
    entry.promise = new Promise<T>((resolve, reject) => {
      entry.resolve = resolve;
      entry.reject = reject;
    });
    this.registerPending(entry);
    return entry as PendingOperation<T>;
  }

  handle(id: bigint): OperationHandle<T> {
    const entry = this.entries.get(id);
    if (entry === undefined) throw new Error(`Operation ${id} has no active registry entry.`);
    return entry;
  }

  /** Registers an operation whose terminal goes to `observer` instead of a Promise. */
  registerObserved(
    timeoutMs: number,
    observer: OperationObserver<T, Context>,
    context?: Context
  ): bigint {
    if (this.closed) throw new Error('Operation registry is closed.');
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw new RangeError('timeoutMs must be a non-negative finite number.');
    }
    const id = this.allocateId();
    const deadlineMs = this.clock.now() + timeoutMs;
    const entry = new RegistryOperation(this, id, deadlineMs, context);
    entry.observer = observer;
    this.registerPending(entry);
    return id;
  }

  /** Reserves an ID in the same sequence as registered requests. */
  allocateId(): bigint {
    if (this.nextId > UINT64_MAX) throw new RangeError('Operation registry ID space is exhausted.');
    return this.nextId++;
  }

  deadline(id: bigint): number | undefined {
    return this.entries.get(id)?.deadlineMs;
  }

  setFailureDispatcher(id: bigint, dispatcher: (reason: unknown) => void): boolean {
    const entry = this.pendingEntry(id);
    if (entry === undefined) return false;
    entry.failureDispatcher = dispatcher;
    return true;
  }

  clearFailureDispatcher(id: bigint, dispatcher: (reason: unknown) => void): void {
    const entry = this.pendingEntry(id);
    if (entry?.failureDispatcher === dispatcher) entry.failureDispatcher = undefined;
  }

  takeFailure(id: bigint, reason: unknown): boolean {
    const entry = this.take(id);
    if (entry === undefined) return false;
    return this.finishTakeFailure(entry, reason);
  }

  /** @internal */
  takeFailureEntry(entry: Entry<T, Context>, reason: unknown): boolean {
    if (!this.takeEntry(entry)) return false;
    return this.finishTakeFailure(entry, reason);
  }

  private finishTakeFailure(entry: Entry<T, Context>, reason: unknown): boolean {
    entry.failureDispatcher = undefined;
    entry.observer = undefined;
    entry.context = undefined;
    entry.rejectCaller(this.terminalError(reason));
    return true;
  }

  /** @internal */
  hasEntry(id: bigint): boolean {
    return this.entries.has(id);
  }

  /** The time the next expiry pass has work, as a lower bound (spec 08 §4.2). */
  nextDeadlineMs(): number {
    if (this.entries.size === 0) return Number.POSITIVE_INFINITY;
    if (this.sweepActive) {
      const cursorDeadline = this.sweepCursor?.deadlineMs;
      const fallbackNow =
        this.sweepNowMs > MAX_SAFE_SWEEP_TICK ? this.clock.now() : this.sweepNowMs;
      const resumeAt =
        cursorDeadline !== undefined && cursorDeadline < fallbackNow ? cursorDeadline : fallbackNow;
      return this.reservedVisitMs < resumeAt ? this.reservedVisitMs : resumeAt;
    }
    return this.reservedVisitMs < this.nextRotationMs ? this.reservedVisitMs : this.nextRotationMs;
  }

  private registerPending(entry: Entry<T, Context>): void {
    this.entries.set(entry.id, entry);
    const firstPending = this.entries.size === 1;
    const earlier = this.scheduleDeadline(entry);
    if (earlier || firstPending) this.onPendingChanged?.();
  }

  complete(id: bigint, value: T): boolean {
    const entry = this.take(id);
    if (entry === undefined) return false;
    return this.finishComplete(entry, value);
  }

  /** @internal */
  completeEntry(entry: Entry<T, Context>, value: T): boolean {
    if (!this.takeEntry(entry)) return false;
    return this.finishComplete(entry, value);
  }

  private finishComplete(entry: Entry<T, Context>, value: T): boolean {
    entry.failureDispatcher = undefined;
    const observer = entry.observer;
    entry.observer = undefined;
    if (observer !== undefined) observer.operationCompleted(entry.id, value, entry.context);
    else entry.resolveCaller(value);
    entry.context = undefined;
    return true;
  }

  reply(id: bigint, value: T): boolean {
    return this.pendingEntry(id)?.reply(value) ?? false;
  }

  fail(id: bigint, reason: unknown): boolean {
    const entry = this.take(id);
    if (entry === undefined) return false;
    return this.finishFail(entry, reason);
  }

  /** @internal */
  failEntry(entry: Entry<T, Context>, reason: unknown): boolean {
    if (!this.takeEntry(entry)) return false;
    return this.finishFail(entry, reason);
  }

  private finishFail(entry: Entry<T, Context>, reason: unknown): boolean {
    reason = this.terminalError(reason);
    const dispatch = entry.failureDispatcher;
    entry.failureDispatcher = undefined;
    dispatch?.(reason);
    const observer = entry.observer;
    entry.observer = undefined;
    observer?.operationFailed(entry.id, reason, entry.context);
    entry.context = undefined;
    entry.rejectCaller(reason);
    return true;
  }

  cancel(id: bigint, message?: string): boolean {
    return this.fail(id, new OperationCancelledError(id, message));
  }

  /** Removes a pending entry without notifying its observer or caller (pre-submit failure). */
  discard(id: bigint): void {
    const entry = this.take(id);
    if (entry === undefined) return;
    entry.failureDispatcher = undefined;
    entry.observer = undefined;
    entry.context = undefined;
  }

  isPending(id: bigint): boolean {
    return this.pendingEntry(id) !== undefined;
  }

  setContext(id: bigint, context: Context): void {
    const entry = this.pendingEntry(id);
    if (entry !== undefined) entry.context = context;
  }

  context(id: bigint): Context | undefined {
    return this.entries.get(id)?.context;
  }

  clear(reason: unknown): void {
    this.failAll(reason);
    this.entries.clear();
    this.resetDeadlines();
  }

  close(reason = 'Operation registry closed.'): void {
    if (this.closed) return;
    this.closed = true;
    for (const id of this.entries.keys()) this.cancel(id, reason);
    this.entries.clear();
    this.resetDeadlines();
  }

  failAll(reason: unknown): void {
    for (const entry of this.entries.values()) this.failEntry(entry, reason);
  }

  get size(): number {
    return this.entries.size;
  }

  expire(nowMs: number, turnDeadlineMs: number): number {
    let expired = 0;
    this.sweepInspected = 0;
    if (this.entries.size === 0) {
      this.sweepActive = false;
      this.sweepCursor = undefined;
      this.reservedVisitMs = Infinity;
    } else if (Number.isNaN(nowMs) || nowMs < -MAX_SAFE_SWEEP_TICK) {
      this.lastExpireInspectedEntries = 0;
      return 0;
    } else {
      const nowTick = Math.floor(nowMs);
      if (!this.sweepActive) {
        this.beginSweep(nowMs, nowTick);
      } else if (this.sweepPhase === 'expire') {
        if (nowMs > this.sweepNowMs) {
          this.sweepNowMs = nowMs;
          this.sweepNextRotationMs =
            nowMs > MAX_SAFE_SWEEP_TICK ? Infinity : nowMs + DEADLINE_ROTATION_MS;
          if (nowTick > MAX_SAFE_SWEEP_TICK) {
            this.sweepTick = 0;
            this.sweepEndTick = DEADLINE_ROTATION_MS - 1;
            this.sweepCursor = undefined;
          } else if (nowTick > this.sweepEndTick) {
            this.sweepEndTick = nowTick;
            if (this.sweepEndTick - this.sweepTick >= DEADLINE_ROTATION_MS) {
              this.sweepTick = this.sweepEndTick - DEADLINE_ROTATION_MS + 1;
              this.sweepCursor = undefined;
            }
          }
        }
      } else if (
        nowMs > this.sweepNowMs &&
        (nowTick > MAX_SAFE_SWEEP_TICK || nowTick >= this.nextSweepTick)
      ) {
        this.beginSweep(nowMs, nowTick);
      }

      if (this.sweepPhase === 'expire') {
        expired = this.runExpirePhase(turnDeadlineMs);
      }
      if (this.sweepActive && this.sweepPhase === 'nextVisit') {
        this.runNextVisitPhase(turnDeadlineMs);
      }
    }
    this.lastExpireInspectedEntries = this.sweepInspected;
    return expired;
  }

  private runExpirePhase(turnDeadlineMs: number): number {
    let expired = 0;
    while (this.sweepTick <= this.sweepEndTick) {
      if (this.sweepCursor === undefined) {
        const nextTick = this.findNextOccupiedTick(this.sweepTick, this.sweepEndTick);
        if (nextTick < 0) {
          this.sweepTick = this.sweepEndTick + 1;
          break;
        }
        this.sweepTick = nextTick;
        this.sweepCursor = this.slotHeads[nextTick & DEADLINE_SLOT_MASK];
      }
      while (this.sweepCursor !== undefined) {
        const entry = this.sweepCursor;
        const deadline = entry.deadlineMs!;
        if (deadline <= this.sweepNowMs) {
          if (!(this.clock.now() < turnDeadlineMs)) return expired;
          this.sweepCursor = entry.deadlineNext;
          this.sweepInspected++;
          if (this.fail(entry.id, new OperationTimeoutError(entry.id))) expired++;
          if (!this.sweepActive || this.entries.size === 0) return expired;
        } else {
          if (this.sweepInspected > 0 && (this.sweepInspected & DEADLINE_BUDGET_CHECK_MASK) === 0) {
            if (!(this.clock.now() < turnDeadlineMs)) return expired;
          }
          this.sweepCursor = entry.deadlineNext;
          this.sweepInspected++;
          if (deadline < this.sweepNextRotationMs && deadline < this.sweepEarliestUpcoming) {
            this.sweepEarliestUpcoming = deadline;
          }
        }
      }
      this.sweepTick++;
    }

    let nextBaseTick = this.sweepEndTick;
    if (this.sweepNowMs > MAX_SAFE_SWEEP_TICK) {
      const clockNowMs = this.clock.now();
      nextBaseTick = Math.floor(clockNowMs);
      this.sweepNextRotationMs = clockNowMs + DEADLINE_ROTATION_MS;
      if (this.sweepEarliestUpcoming >= this.sweepNextRotationMs) {
        this.sweepEarliestUpcoming = Infinity;
      }
    }
    this.nextSweepTick = Math.min(nextBaseTick + 1, Math.floor(this.sweepEarliestUpcoming));
    this.nextRotationMs = this.sweepNextRotationMs;

    if (this.entries.size === 0) {
      this.sweepActive = false;
      this.reservedVisitMs = Infinity;
      return expired;
    }

    if (this.sweepEarliestUpcoming < nextBaseTick + 1) {
      this.reservedVisitMs = this.sweepEarliestUpcoming;
      this.sweepActive = false;
      return expired;
    }

    this.sweepPhase = 'nextVisit';
    this.sweepTick = nextBaseTick + 1;
    this.sweepEndTick = nextBaseTick + DEADLINE_ROTATION_MS - 1;
    this.sweepCursor = undefined;
    return expired;
  }

  private runNextVisitPhase(turnDeadlineMs: number): void {
    // Scan chronologically from nowTick + 1 and stop at the first slot with an in-rotation deadline.
    while (this.sweepTick <= this.sweepEndTick) {
      if (this.sweepCursor === undefined) {
        if (this.sweepEarliestUpcoming < this.sweepTick) break;
        const nextTick = this.findNextOccupiedTick(this.sweepTick, this.sweepEndTick);
        if (nextTick < 0 || this.sweepEarliestUpcoming < nextTick) break;
        this.sweepTick = nextTick;
        this.sweepCursor = this.slotHeads[nextTick & DEADLINE_SLOT_MASK];
      }
      while (this.sweepCursor !== undefined) {
        if (this.sweepInspected > 0 && (this.sweepInspected & DEADLINE_BUDGET_CHECK_MASK) === 0) {
          if (!(this.clock.now() < turnDeadlineMs)) return;
        }
        const entry = this.sweepCursor;
        this.sweepCursor = entry.deadlineNext;
        this.sweepInspected++;
        const deadline = entry.deadlineMs!;
        if (deadline < this.sweepNextRotationMs && deadline < this.sweepEarliestUpcoming) {
          this.sweepEarliestUpcoming = deadline;
        }
      }
      this.sweepTick++;
      if (this.sweepEarliestUpcoming < this.sweepTick) break;
    }

    this.reservedVisitMs = this.sweepEarliestUpcoming;
    this.sweepActive = false;
  }

  private beginSweep(nowMs: number, nowTick: number): void {
    let startTick: number;
    let endTick: number;
    if (nowTick > MAX_SAFE_SWEEP_TICK) {
      startTick = 0;
      endTick = DEADLINE_ROTATION_MS - 1;
    } else {
      startTick = this.nextSweepTick;
      if (nowTick - startTick >= DEADLINE_ROTATION_MS) {
        startTick = nowTick - DEADLINE_ROTATION_MS + 1;
      }
      endTick = nowTick;
    }
    this.reservedVisitMs = Infinity;
    this.sweepActive = true;
    this.sweepPhase = 'expire';
    this.sweepTick = startTick;
    this.sweepEndTick = endTick;
    this.sweepNowMs = nowMs;
    this.sweepNextRotationMs =
      nowMs > MAX_SAFE_SWEEP_TICK ? Infinity : nowMs + DEADLINE_ROTATION_MS;
    this.sweepEarliestUpcoming = Infinity;
    this.sweepCursor = undefined;
  }

  private findNextOccupiedTick(fromTick: number, endTick: number): number {
    let tick = fromTick;
    while (tick <= endTick) {
      const slot = tick & DEADLINE_SLOT_MASK;
      const word = slot >>> 5;
      const bit = slot & 31;
      const masked = this.slotMask[word]! & (~0 << bit);
      if (masked !== 0) {
        const lsb = masked & -masked;
        const foundBit = 31 - Math.clz32(lsb);
        const candidate = tick + (foundBit - bit);
        return candidate <= endTick ? candidate : -1;
      }
      tick += 32 - bit;
    }
    return -1;
  }

  private take(id: bigint): Entry<T, Context> | undefined {
    const entry = this.pendingEntry(id);
    if (entry === undefined) return undefined;
    return this.takeEntry(entry) ? entry : undefined;
  }

  private takeEntry(entry: Entry<T, Context>): boolean {
    if (entry.resolve === undefined && entry.observer === undefined) return false;
    if (!this.entries.delete(entry.id)) return false;
    this.removeDeadline(entry);
    if (this.entries.size === 0) {
      this.reservedVisitMs = Infinity;
      this.sweepActive = false;
      this.sweepCursor = undefined;
    }
    entry.endAdmission();
    if (entry.sent) this.sentRequests.end();
    if (this.entries.size === 0) this.onPendingChanged?.();
    return true;
  }

  private scheduleDeadline(entry: Entry<T, Context>): boolean {
    const deadline = entry.deadlineMs;
    if (deadline === undefined || Number.isNaN(deadline) || deadline === Number.POSITIVE_INFINITY) {
      return false;
    }
    const entryTick = Math.floor(deadline);
    const slot = entryTick & DEADLINE_SLOT_MASK;
    entry.deadlineSlot = slot;
    const head = this.slotHeads[slot];
    if (head === undefined) {
      this.slotHeads[slot] = entry;
      this.slotTails[slot] = entry;
      this.slotMask[slot >>> 5]! |= 1 << (slot & 31);
    } else if (deadline < this.nextRotationMs) {
      // Place in-rotation deadlines at the slot head so due entries run ahead of distant ones.
      entry.deadlineNext = head;
      head.deadlinePrev = entry;
      this.slotHeads[slot] = entry;
    } else {
      const tail = this.slotTails[slot]!;
      tail.deadlineNext = entry;
      entry.deadlinePrev = tail;
      this.slotTails[slot] = entry;
    }
    if (entryTick < this.nextSweepTick) {
      this.nextSweepTick = entryTick;
    }
    if (
      this.sweepActive &&
      deadline < this.sweepNextRotationMs &&
      deadline < this.sweepEarliestUpcoming
    ) {
      this.sweepEarliestUpcoming = deadline;
    }
    if (deadline < this.nextRotationMs && deadline < this.reservedVisitMs) {
      this.reservedVisitMs = deadline;
      return true;
    }
    return false;
  }

  private removeDeadline(entry: Entry<T, Context>): void {
    const slot = entry.deadlineSlot;
    if (slot < 0) return;
    entry.deadlineSlot = -1;
    const prev = entry.deadlinePrev;
    const next = entry.deadlineNext;
    if (this.sweepCursor === entry) {
      this.sweepCursor = next;
    }
    entry.deadlinePrev = undefined;
    entry.deadlineNext = undefined;
    if (prev !== undefined) prev.deadlineNext = next;
    else this.slotHeads[slot] = next;
    if (next !== undefined) next.deadlinePrev = prev;
    else this.slotTails[slot] = prev;
    if (prev === undefined && next === undefined) {
      this.slotMask[slot >>> 5]! &= ~(1 << (slot & 31));
    }
  }

  private resetDeadlines(): void {
    for (let word = 0; word < this.slotMask.length; word++) {
      let bits = this.slotMask[word]!;
      if (bits === 0) continue;
      this.slotMask[word] = 0;
      const base = word << 5;
      while (bits !== 0) {
        const lsb = bits & -bits;
        const slot = base + 31 - Math.clz32(lsb);
        bits ^= lsb;
        let entry = this.slotHeads[slot];
        this.slotHeads[slot] = undefined;
        this.slotTails[slot] = undefined;
        while (entry !== undefined) {
          const next = entry.deadlineNext;
          entry.deadlinePrev = undefined;
          entry.deadlineNext = undefined;
          entry.deadlineSlot = -1;
          entry = next;
        }
      }
    }
    this.reservedVisitMs = Infinity;
    this.sweepActive = false;
    this.sweepCursor = undefined;
  }

  private pendingEntry(id: bigint): Entry<T, Context> | undefined {
    const entry = this.entries.get(id);
    return entry !== undefined && (entry.resolve !== undefined || entry.observer !== undefined)
      ? entry
      : undefined;
  }
}
