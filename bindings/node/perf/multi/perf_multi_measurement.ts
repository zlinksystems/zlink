// SPDX-License-Identifier: MPL-2.0

'use strict';

const { SubmitResult } = require('@zlink-systems/zlink');
const { currentEpochNs, summarizeMetrics } = require('../common/perf_metrics');

const NS_PER_MS = 1_000_000n;
const MAX_PACED_WAIT_MS = 50;
const CATCH_UP_WINDOW_NS = 500_000_000n;
// PERF_MULTI_TEST_POLICY.md §5.1: multi receive drain watchdog and burst size.
const MULTI_DRAIN_LIMIT_NS = 60_000_000_000n;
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
  lateCount = 0;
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

  accepted(nowNs: bigint) {
    if (nowNs - this.nextSendNs > NS_PER_MS) this.lateCount += 1;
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
class SenderRotation {
  private schedule: SharedSchedule | null;
  acceptedCount = 0;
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
    this.sampleStartNs = schedule ? schedule.epochNs + SETTLE_NS : 0n;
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

  waitMs(submitted: boolean) {
    // Service completions and replies immediately after making send progress.
    if (submitted) return 0;
    const now = this.nowNs();
    if (!this.schedule || (this.blockedCount === this.senderCount && this.schedule.due(now))) {
      // A due send cannot make progress until the poller reports completion.
      return pollTimeoutUntil(this.stopNs, MAX_PACED_WAIT_MS, now);
    }
    return this.schedule.waitMs(now, this.stopNs);
  }

  private accepted() {
    const now = this.nowNs();
    if (now < this.stopNs) this.acceptedCount += 1;
    this.schedule?.accepted(now);
  }

  private advanceSender() {
    this.nextSender = (this.nextSender + 1) % this.senderCount;
    this.burst = 0;
  }

  submitDue(submit, maxBurstPerSender = MAX_BURST_PER_SENDER, maxSendersPerTurn = this.senderCount) {
    this.checkFailure();
    let submitted = false;
    for (let visited = 0; visited < maxSendersPerTurn;) {
      const now = this.nowNs();
      if (now >= this.stopNs || (this.schedule && !this.schedule.due(now))) break;
      const index = this.nextSender;
      if (this.pending.has(index)) {
        this.advanceSender();
        visited += 1;
        continue;
      }

      const phase = !this.schedule ? PHASE_ACTIVE
        : now < this.sampleStartNs ? PHASE_WARMUP : PHASE_LATENCY;
      const submission = submit(index, phase, now);
      if (submission.result === SubmitResult.Ok) {
        this.accepted();
        submitted = true;
        if (++this.burst === maxBurstPerSender) {
          this.advanceSender();
          visited += 1;
        }
      } else if (submission.result === SubmitResult.Backpressured) {
        this.pending.add(index);
        submission.admitted.then(
          () => {
            this.accepted();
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

function pollTimeoutUntil(deadlineNs: bigint, maxWaitMs: number, nowNs = currentEpochNs()) {
  const remainingNs = deadlineNs - nowNs;
  return remainingNs <= 0n ? 0 : Math.min(maxWaitMs, Math.max(1, Number(remainingNs / NS_PER_MS)));
}

function printDiagnostic({
  pattern, options, activeSends, activeReceived, schedule, pacedReceived, latencySeconds,
  catchUpSeconds = -1, requestTimeouts = undefined
}) {
  const activeSeconds = options.duration;
  console.log(
    `BENCH_DIAG,${pattern},${options.msgSize}`
    + `,active_sender_rate,${(activeSends / activeSeconds).toPrecision(12)}`
    + `,target_sender_rate,${schedule.rate.toPrecision(12)}`
    + `,latency_sends,${schedule.acceptedCount},late_sends_gt_1ms,${schedule.lateCount}`
    + `,received_rate,${(activeReceived / activeSeconds).toPrecision(12)}`
    + `,paced_received_rate,${(pacedReceived / latencySeconds).toPrecision(12)}`
    + `,caught_up,${catchUpSeconds >= 0 ? 'yes' : 'no'},catch_up_seconds,${catchUpSeconds}`
    + (requestTimeouts === undefined ? '' : `,request_timeouts,${requestTimeouts}`)
  );
}

function sendDrainTimeoutMs() {
  const value = Number(process.env.PERF_MULTI_SEND_DRAIN_TIMEOUT_MS);
  return Number.isSafeInteger(value) && value > 0 ? value : 5000;
}

function pacedLatencySeconds(activeSeconds, configured = process.env.PERF_MULTI_LATENCY_DURATION_SECONDS) {
  return Math.max(1, Number(configured) || activeSeconds);
}

function summarizePacedMetrics(pattern, options, result, activeReceived, drained,
  invalidReason = drained ? null : 'paced_drain_timeout') {
  if (!drained && pattern !== 'PUBSUB') {
    throw new Error(`${pattern} paced drain timed out`);
  }
  const { transport, msgSize, duration } = options;
  const lines = summarizeMetrics(
    pattern, transport, msgSize, invalidReason === null ? result.latenciesNs : [], duration, 'current',
    activeReceived, invalidReason === null ? result.latencyMeanNs : 0, 'multi'
  );
  return invalidReason === null ? lines : lines.map((line) => line.includes(',latency')
    ? line.replace(/[^,]+$/, `invalid:${invalidReason}`)
    : line);
}

function latencySampleNs(header, receivedAtNs: bigint, startNs = 1n, endNs = null) {
  if (!header || header.phase !== PHASE_LATENCY) return null;
  const sentNs: bigint = header.sentTsNs;
  return sentNs >= startNs && (endNs === null || sentNs < endNs) && receivedAtNs >= sentNs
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
  SenderRotation,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  MULTI_DRAIN_LIMIT_NS,
  SETTLE_NS,
  SharedSchedule,
  latencySampleNs,
  pacedLatencySeconds,
  pollTimeoutUntil,
  printDiagnostic,
  scheduledCount,
  sendDrainTimeoutMs,
  summarizePacedMetrics,
  targetRate
};
