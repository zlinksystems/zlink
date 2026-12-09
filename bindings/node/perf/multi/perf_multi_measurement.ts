// SPDX-License-Identifier: MPL-2.0

'use strict';

const { SubmitResult } = require('@zlink-systems/zlink');
const { currentEpochNs, summarizeMetrics } = require('../common/perf_metrics');

const NS_PER_MS = 1_000_000n;
const MAX_PACED_WAIT_MS = 50;
const CATCH_UP_WINDOW_NS = 500_000_000n;
// PERF_MULTI_TEST_POLICY.md §5.1: multi receive drain watchdog and burst size.
const MULTI_DRAIN_LIMIT_SECONDS = 60;
const MULTI_DRAIN_LIMIT_NS = BigInt(MULTI_DRAIN_LIMIT_SECONDS) * 1_000_000_000n;
const MAX_BURST_PER_SENDER = 64;
const SETTLE_NS = 500_000_000n;
const PHASE_WARMUP = 0;
const PHASE_ACTIVE = 1;
const PHASE_LATENCY = 3;

class CatchUpTracker {
  targetRate: number;
  window: null | { nowNs: bigint; inFlight: number; scheduled: number; received: number[] };
  minReceived: number;
  inFlight: number;
  caughtUp: boolean;

  constructor(targetRate) {
    this.targetRate = targetRate;
    this.window = null;
    this.minReceived = 0;
    this.inFlight = 0;
    this.caughtUp = false;
  }

  observe(nowNs, received, scheduled) {
    if (this.caughtUp || this.targetRate <= 0 || received.length === 0) {
      return this.caughtUp;
    }
    this.minReceived = Math.min(...received);
    this.inFlight = Math.max(0, scheduled - this.minReceived);
    if (this.window && this.inFlight <= this.window.inFlight) {
      if (nowNs - this.window.nowNs < CATCH_UP_WINDOW_NS) return false;
      const minDelta = Math.min(...received.map((count, index) => count - this.window.received[index]));
      if (minDelta + 1 >= scheduled - this.window.scheduled) {
        this.caughtUp = true;
        return true;
      }
    }
    this.window = { nowNs, inFlight: this.inFlight, scheduled, received: received.slice() };
    return false;
  }
}

function targetRate(activeReceived, activeSeconds) {
  return activeSeconds > 0 ? activeReceived / activeSeconds * 0.8 : 0;
}

class SharedSchedule {
  readonly epochNs: bigint;
  readonly rate: number;
  acceptedCount: number;
  private nextSendNs: bigint;

  constructor(epochNs, rate) {
    this.epochNs = BigInt(epochNs);
    this.rate = Number(rate);
    this.acceptedCount = 0;
    this.nextSendNs = this.epochNs;
  }

  nextNs() {
    return this.nextSendNs;
  }

  due(nowNs: bigint) {
    return this.rate > 0 && nowNs >= this.nextSendNs;
  }

  waitMs(nowNs: bigint, endNs: bigint) {
    const untilNs = this.nextSendNs < endNs ? this.nextSendNs : endNs;
    return untilNs <= nowNs ? 0
      : Math.min(MAX_PACED_WAIT_MS, Number((untilNs - nowNs) / NS_PER_MS));
  }

  accepted() {
    this.acceptedCount += 1;
    if (this.rate > 0) {
      this.nextSendNs = this.epochNs
        + BigInt(Math.floor(this.acceptedCount * 1_000_000_000 / this.rate));
    }
  }
}

// The binding owns the retained record and its WRITABLE retry. Keep that
// sender's buffer unavailable until admission settles, and let the other
// senders use the shared schedule in the meantime.
class PacedSenders {
  private schedule: SharedSchedule;
  private stopNs: bigint;
  private sampleStartNs: bigint;
  private pending: Set<number>;
  private senderCount: number;
  private nextSender = 0;
  private burst = 0;
  private failure: Error | null = null;
  private nowNs: () => bigint;

  constructor(schedule, stopNs, senderCount, nowNs = currentEpochNs) {
    this.schedule = schedule;
    this.stopNs = stopNs;
    this.sampleStartNs = schedule.epochNs + SETTLE_NS;
    this.senderCount = senderCount;
    this.pending = new Set();
    this.nowNs = nowNs;
  }

  get blockedCount() {
    return this.pending.size;
  }

  checkFailure() {
    if (this.failure) throw this.failure;
  }

  private advanceSender() {
    this.nextSender = (this.nextSender + 1) % this.senderCount;
    this.burst = 0;
  }

  submitDue(submit) {
    this.checkFailure();
    let submitted = false;
    for (let visited = 0; visited < this.senderCount;) {
      const now = this.nowNs();
      if (now >= this.stopNs || !this.schedule.due(now)) break;
      const index = this.nextSender;
      if (this.pending.has(index)) {
        this.advanceSender();
        visited += 1;
        continue;
      }

      const phase = now < this.sampleStartNs ? PHASE_WARMUP : PHASE_LATENCY;
      const submission = submit(index, phase, now);
      if (submission.result === SubmitResult.Ok) {
        this.schedule.accepted();
        submitted = true;
        if (++this.burst === MAX_BURST_PER_SENDER) {
          this.advanceSender();
          visited += 1;
        }
      } else if (submission.result === SubmitResult.Backpressured) {
        this.pending.add(index);
        submission.admitted.then(
          () => {
            this.schedule.accepted();
            this.pending.delete(index);
          },
          (error) => {
            this.failure ??= error;
            this.pending.delete(index);
          }
        );
        this.advanceSender();
        visited += 1;
      } else {
        throw new Error(`paced send rejected: ${submission.result}`);
      }
    }
    return submitted;
  }
}

function pacedLatencySeconds(activeSeconds, configured = process.env.PERF_MULTI_LATENCY_DURATION_SECONDS) {
  return Math.max(1, Number(configured) || activeSeconds);
}

function summarizePacedMetrics(pattern, options, result, activeReceived, drained) {
  const { transport, msgSize, duration } = options;
  const lines = summarizeMetrics(
    pattern, transport, msgSize, drained ? result.latenciesNs : [], duration, 'current',
    activeReceived, drained ? result.latencyMeanNs : 0, 'multi'
  );
  return drained ? lines : lines.map((line) => line.includes(',latency')
    ? line.replace(/[^,]+$/, 'invalid:paced_drain_timeout')
    : line);
}

function isLatencySamplePhase(phase) {
  return phase === PHASE_LATENCY;
}

function latencySampleNs(header, receivedAtNs: bigint, startNs: bigint, endNs: bigint) {
  if (!header || !isLatencySamplePhase(header.phase)) return null;
  const sentNs: bigint = header.sentTsNs;
  return sentNs >= startNs && sentNs < endNs && receivedAtNs >= sentNs
    ? receivedAtNs - sentNs
    : null;
}

function scheduledCount(rate, epochNs, nowNs) {
  return nowNs > epochNs ? Math.trunc(rate * Number(nowNs - epochNs) / 1e9) : 0;
}

module.exports = {
  CatchUpTracker,
  MAX_BURST_PER_SENDER,
  MAX_PACED_WAIT_MS,
  PacedSenders,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  MULTI_DRAIN_LIMIT_SECONDS,
  MULTI_DRAIN_LIMIT_NS,
  SETTLE_NS,
  SharedSchedule,
  isLatencySamplePhase,
  latencySampleNs,
  pacedLatencySeconds,
  scheduledCount,
  summarizePacedMetrics,
  targetRate
};
