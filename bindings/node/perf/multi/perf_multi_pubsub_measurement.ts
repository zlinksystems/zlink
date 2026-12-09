// SPDX-License-Identifier: MPL-2.0

'use strict';

const CATCH_UP_WINDOW_NS = 500_000_000n;
// PERF_MULTI_TEST_POLICY.md §5.1: multi receive drain watchdog and burst size.
const MULTI_DRAIN_LIMIT_SECONDS = 60;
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
  epochNs: bigint;
  rate: number;
  acceptedCount: number;

  constructor(epochNs, rate) {
    this.epochNs = BigInt(epochNs);
    this.rate = Number(rate);
    this.acceptedCount = 0;
  }

  nextNs() {
    return this.epochNs + (this.rate > 0
      ? BigInt(Math.floor(this.acceptedCount * 1_000_000_000 / this.rate))
      : 0n);
  }

  due(nowNs) {
    return this.rate > 0 && BigInt(nowNs) >= this.nextNs();
  }

  accepted() {
    this.acceptedCount += 1;
  }
}

function isLatencySamplePhase(phase) {
  return phase === PHASE_LATENCY;
}

function latencySampleNs(header, receivedAtNs, epochNs, durationNs) {
  if (!header || !isLatencySamplePhase(header.phase)) return null;
  const sentNs = BigInt(header.sentTsNs);
  const observedNs = BigInt(receivedAtNs);
  const startNs = BigInt(epochNs) + SETTLE_NS;
  const endNs = startNs + BigInt(durationNs);
  return sentNs >= startNs && sentNs < endNs && observedNs >= sentNs
    ? observedNs - sentNs
    : null;
}

function scheduledCount(rate, epochNs, nowNs) {
  return nowNs > epochNs ? Math.trunc(rate * Number(nowNs - epochNs) / 1e9) : 0;
}

module.exports = {
  CatchUpTracker,
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  MULTI_DRAIN_LIMIT_SECONDS,
  SETTLE_NS,
  SharedSchedule,
  isLatencySamplePhase,
  latencySampleNs,
  scheduledCount,
  targetRate
};
