// SPDX-License-Identifier: Elastic-2.0

import { isPromiseLike } from '../abort';
import type { ApplicationJobQueuePermit } from '../host/application-job-queue';
import {
  enterApplicationJobPermitScope,
  leaveApplicationJobPermitScope,
  releaseApplicationJobPermitTurn
} from '../application-jobs/application-job-queue-scope';

export type ChannelDispatchErrorReporter = (error: unknown) => void;

/**
 * One fresh dispatch record placed into `ChannelDispatchQueue`.
 * Never reused across messages so asynchronous handlers keep their own
 * payload, context, and reply token untouched.
 */
export interface ChannelDispatchItem {
  started?: number;
  previousRunning?: ChannelDispatchItem;
  nextRunning?: ChannelDispatchItem;
  readonly permit: ApplicationJobQueuePermit;
  readonly usePermitScope?: boolean;
  readonly reportError?: ChannelDispatchErrorReporter;
  run(): boolean | void | Promise<boolean | void>;
  finish(consumed: boolean): void;
}

const CHANNEL_DISPATCH_TIME_BUDGET_MS = 10;
const INITIAL_RING_CAPACITY = 128;
const COMPLETED_IDLE: Promise<void> = Promise.resolve();

/**
 * Gate-free FIFO dispatch queue for Channel/Subscriber/Route receive loops.
 *
 * Uses an O(1) circular ring buffer for queued items (each item itself is a
 * fresh small object — never reused across messages), drains synchronously
 * without allocating Promises for sync handlers, yields via `setImmediate`
 * after the 10ms owner time budget, and lets async handlers run concurrently
 * while tracking active count for `waitForIdle()`.
 */
export class ChannelDispatchQueue {
  private ring: Array<ChannelDispatchItem | undefined> = new Array(INITIAL_RING_CAPACITY);
  private head = 0;
  private tail = 0;
  private queuedCount = 0;
  private activeAsyncCount = 0;
  private running?: ChannelDispatchItem;

  visitRunning(visit: (started: number) => void): void {
    for (let item = this.running; item !== undefined; item = item.nextRunning) visit(item.started!);
  }
  private scheduled = false;
  private draining = false;
  private yieldToMacrotask = false;
  private idleWaiters: Array<() => void> = [];

  enqueue(item: ChannelDispatchItem): void {
    if (this.queuedCount === this.ring.length) {
      this.grow();
    }
    this.ring[this.tail] = item;
    this.tail = (this.tail + 1) & (this.ring.length - 1);
    this.queuedCount += 1;
    if (!this.scheduled && !this.draining) {
      this.scheduleDrain(false);
    }
  }

  waitForIdle(): Promise<void> {
    if (this.queuedCount === 0 && this.activeAsyncCount === 0) {
      return COMPLETED_IDLE;
    }
    return new Promise<void>((resolve) => {
      this.idleWaiters.push(resolve);
    });
  }

  close(): Promise<void> {
    return this.waitForIdle();
  }

  private grow(): void {
    const oldRing = this.ring;
    const next = new Array<ChannelDispatchItem | undefined>(oldRing.length * 2);
    for (let index = 0; index < this.queuedCount; index += 1) {
      next[index] = oldRing[(this.head + index) & (oldRing.length - 1)];
    }
    this.ring = next;
    this.head = 0;
    this.tail = this.queuedCount;
  }

  private scheduleDrain(macrotask: boolean): void {
    this.scheduled = true;
    if (macrotask) {
      setImmediate(this.drain);
    } else {
      queueMicrotask(this.drain);
    }
  }

  private readonly drain = (): void => {
    this.scheduled = false;
    this.draining = true;
    this.yieldToMacrotask = false;
    const startedMs = performance.now();
    let nowMs = startedMs;
    try {
      while (this.queuedCount > 0) {
        const item = this.ring[this.head]!;
        this.ring[this.head] = undefined;
        this.head = (this.head + 1) & (this.ring.length - 1);
        this.queuedCount -= 1;

        this.executeItem(item, nowMs);

        if (this.queuedCount > 0) {
          nowMs = performance.now();
          if (nowMs - startedMs >= CHANNEL_DISPATCH_TIME_BUDGET_MS) {
            this.yieldToMacrotask = true;
            break;
          }
        }
      }
    } finally {
      this.draining = false;
      if (this.queuedCount > 0) {
        this.scheduleDrain(this.yieldToMacrotask);
      } else {
        this.resolveIdleIfEmpty();
      }
    }
  };

  private executeItem(item: ChannelDispatchItem, startedMs: number): void {
    let result: boolean | void | Promise<boolean | void>;
    if (item.usePermitScope === false) {
      try {
        result = item.run();
      } catch (error) {
        this.completeItem(item, false, error);
        return;
      }
    } else {
      const previousPermit = enterApplicationJobPermitScope(item.permit);
      try {
        result = item.run();
      } catch (error) {
        leaveApplicationJobPermitScope(previousPermit);
        this.completeItem(item, false, error);
        return;
      }
      leaveApplicationJobPermitScope(previousPermit);
    }
    if (!isPromiseLike(result)) {
      this.completeItem(item, result === true, undefined);
      return;
    }
    item.started = startedMs;
    this.activeAsyncCount += 1;
    item.nextRunning = this.running;
    if (this.running !== undefined) this.running.previousRunning = item;
    this.running = item;
    const queue = this;
    const entry = item;
    result.then(
      (value) => {
        queue.finishAsync(entry);
        queue.completeItem(entry, value === true, undefined);
        queue.resolveIdleIfEmpty();
      },
      (error: unknown) => {
        queue.finishAsync(entry);
        queue.completeItem(entry, false, error);
        queue.resolveIdleIfEmpty();
      }
    );
  }

  private finishAsync(item: ChannelDispatchItem): void {
    this.activeAsyncCount -= 1;
    if (item.previousRunning !== undefined) item.previousRunning.nextRunning = item.nextRunning;
    else this.running = item.nextRunning;
    if (item.nextRunning !== undefined) item.nextRunning.previousRunning = item.previousRunning;
    item.previousRunning = item.nextRunning = undefined;
  }

  private completeItem(item: ChannelDispatchItem, consumed: boolean, error: unknown): void {
    let failure = error;
    try {
      item.finish(consumed);
    } catch (finishError) {
      failure ??= finishError;
    }
    try {
      releaseApplicationJobPermitTurn(item.permit);
    } catch (releaseError) {
      failure ??= releaseError;
    }
    try {
      item.permit.releaseStorage();
    } catch (storageError) {
      failure ??= storageError;
    }
    if (failure !== undefined) {
      reportDispatchFailure(item.reportError, failure);
    }
  }

  private resolveIdleIfEmpty(): void {
    if (this.queuedCount !== 0 || this.activeAsyncCount !== 0 || this.idleWaiters.length === 0) {
      return;
    }
    const waiters = this.idleWaiters;
    this.idleWaiters = [];
    for (let index = 0; index < waiters.length; index += 1) {
      waiters[index]!();
    }
  }
}

export function reportDispatchFailure(
  reportError: ChannelDispatchErrorReporter | undefined,
  error: unknown
): void {
  try {
    reportError?.(error);
  } catch {
    // Error reporting must not create an unhandled rejection.
  }
}
