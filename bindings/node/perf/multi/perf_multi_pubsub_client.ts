// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createRunId,
  decodeMetricHeader,
  summarizeMetrics
} = require('../common/perf_metrics');
const {
  CatchUpTracker,
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  PUBSUB_DRAIN_LIMIT_SECONDS,
  scheduledCount,
  targetRate
} = require('./perf_multi_pubsub_measurement');
const { configureTlsClient } = require('../common/perf_tls');
const { parseMultiArgs } = require('./perf_multi_common');
const {
  POLLIN,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  pollEvents,
  pollEventHas,
  measurementPayload,
  waitForConnectionReady
} = require('./perf_multi_runtime');
const DRAIN_LIMIT_NS = BigInt(PUBSUB_DRAIN_LIMIT_SECONDS) * 1_000_000_000n;
const monotonicNs = () => process.hrtime.bigint();

function yieldToEventLoop() {
  return new Promise((resolve) => setImmediate(resolve));
}

function isPhaseMarker(header, phase) {
  return header.phase === phase && header.seq === 0n && header.sentTsNs === 0n;
}

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'client', 'PUBSUB');
  const subs = [];
  const receivedBySub = [];
  let rl = null;
  let poller = null;
  let pollBuffer = null;
  let activeDoneAtNs = 0n;
  let latencyDoneAtNs = 0n;
  const commandQueue = [];
  const commandWaiters = [];
  let inputClosed = false;

  try {
    for (let i = 0; i < options.clients; i += 1) {
      const sub = zlink.createSubSocket(ctx);
      applySocketPolicy(sub);
      configureTlsClient(sub, options.transport);
      sub.setSubscription('');
      await waitForConnectionReady(sub, () => sub.connect(options.endpoint));
      subs.push(sub);
      receivedBySub.push(new zlink.TopicMessage());
    }
    ctx.recalculateAutoHwm();
    for (const sub of subs) {
      emitMultiSocketHwmDetail(sub, 'endpoint', options.transport, options.msgSize);
    }
    // The C harness prepares its poll items before the active window starts.
    // Keep the same boundary here so setting up 100 subscriptions is never
    // charged to the receive measurement.
    poller = zlink.createPoller();
    pollBuffer = zlink.createPollEvents(Math.max(1, subs.length));
    for (let i = 0; i < subs.length; i += 1) {
      poller.add(subs[i], pollEvents(POLLIN), i);
    }

    console.log(`CLIENT_READY,${options.msgSize}`);
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    rl.on('line', (line) => {
      if (line === 'STOP' || line === 'QUIT') {
        rl.close();
        return;
      }
      const nowNs = monotonicNs();
      if (line === `PHASE_DONE,${options.msgSize},${PHASE_ACTIVE}`) {
        activeDoneAtNs = nowNs;
        return;
      }
      if (line === `PHASE_DONE,${options.msgSize},${PHASE_LATENCY}`) {
        latencyDoneAtNs = nowNs;
        return;
      }
      const resolve = commandWaiters.shift();
      if (resolve) resolve(line);
      else commandQueue.push(line);
    });
    rl.on('close', () => {
      inputClosed = true;
      while (commandWaiters.length > 0) commandWaiters.shift()(null);
    });
    const nextCommand = () => inputClosed ? Promise.resolve(null)
      : commandQueue.length > 0 ? Promise.resolve(commandQueue.shift())
        : new Promise((resolve) => commandWaiters.push(resolve));
    while (true) {
      const line = await nextCommand();
      if (line === null || inputClosed) return;
      if (line === `START,${options.msgSize}`) {
        const activeStartNs = monotonicNs();
        const activeStopNs = activeStartNs + BigInt(Math.floor(options.duration * 1_000_000_000));
        const runId = createRunId(1);
        const activeCounts = new Array(subs.length).fill(0);
        const stopped = new Set();
        let lastPayloadNs = activeStartNs;
        const drainDeadlineNs = activeStopNs + DRAIN_LIMIT_NS;
        while (true) {
          // Synchronous socket polls need an event-loop turn for stdin control.
          await yieldToEventLoop();
          if (inputClosed) return;
          const nowNs = monotonicNs();
          if (activeDoneAtNs !== 0n && activeDoneAtNs < drainDeadlineNs
              && (stopped.size === subs.length
                || (nowNs >= activeStopNs
                  && (lastPayloadNs > activeDoneAtNs ? lastPayloadNs : activeDoneAtNs)
                    + 50_000_000n <= (nowNs < drainDeadlineNs ? nowNs : drainDeadlineNs)))) break;
          if (nowNs >= drainDeadlineNs) {
            if (activeDoneAtNs === 0n) {
              throw new Error('PUBSUB active producer completion signal missing');
            }
            throw new Error('PUBSUB active drain timed out');
          }
          const remainingNs = nowNs < activeStopNs ? activeStopNs - nowNs : drainDeadlineNs - nowNs;
          const waitMs = Number((remainingNs + 999_999n) / 1_000_000n);
          const readyCount = poller.wait(pollBuffer, Math.min(10, Math.max(1, waitMs)));
          for (let offset = 0; offset < readyCount; offset += 1) {
            const index = pollBuffer.slot(offset);
            if (!Number.isInteger(index) || index < 0 || index >= subs.length
                || !pollEventHas({ revents: pollBuffer.revents(offset) }, POLLIN)) continue;
            for (let receivedCount = 0; receivedCount < MAX_BURST_PER_SENDER; receivedCount += 1) {
              const received = receivedBySub[index];
              if (!subs[index].subscribe(received, zlink.RecvFlags.DontWait)) break;
              const parts = received.parts;
              const payload = measurementPayload(parts);
              if (!payload) throw new Error('invalid multipart PUBSUB payload');
              const data = payload.data();
              const receivedAtNs = monotonicNs();
              const header = decodeMetricHeader(data);
              if (receivedAtNs >= drainDeadlineNs) break;
              if (!header || header.runId !== runId || header.msgSize !== options.msgSize) continue;
              lastPayloadNs = receivedAtNs;
              if (isPhaseMarker(header, PHASE_ACTIVE)) {
                stopped.add(index);
                continue;
              }
              if (header.phase !== PHASE_ACTIVE) {
                throw new Error(`unexpected PUBSUB phase during active drain: ${header.phase}`);
              }
              if (receivedAtNs < activeStopNs) {
                activeCounts[index] += 1;
              }
            }
          }
        }
        const activeReceived = Math.min(...activeCounts);
        if (activeReceived <= 0) throw new Error('PUBSUB active receiver count is zero');
        console.log(`PHASE_DRAINED,${options.msgSize},${activeReceived}`);

        const latencySeconds = Math.max(1,
          Number(process.env.PERF_MULTI_LATENCY_DURATION_SECONDS) || options.duration);
        const target = targetRate(activeReceived, options.duration);
        const tracker = new CatchUpTracker(target);
        const pacedCounts = new Array(subs.length).fill(0);
        const latencyCounts = new Array(subs.length).fill(0);
        const latency = createMetricCollector({ suite: 'multi', runId, msgSize: options.msgSize });
        const latencyDurationNs = BigInt(Math.floor(latencySeconds * 1e9));
        const pacedStartNs = monotonicNs();
        const phaseDeadlineNs = pacedStartNs + 2n * latencyDurationNs;
        let pacedEpochNs = 0n;
        const pacedDrainDeadlineNs = phaseDeadlineNs + DRAIN_LIMIT_NS;
        let catchUpNs = 0n;
        const pacedStopped = new Set();
        let invalidReason = null;
        lastPayloadNs = pacedStartNs;
        while (true) {
          await yieldToEventLoop();
          if (inputClosed) return;
          const nowNs = monotonicNs();
          if (latencyDoneAtNs !== 0n && latencyDoneAtNs < pacedDrainDeadlineNs
              && (pacedStopped.size === subs.length
                || (lastPayloadNs > latencyDoneAtNs ? lastPayloadNs : latencyDoneAtNs)
                  + 50_000_000n <= (nowNs < pacedDrainDeadlineNs ? nowNs : pacedDrainDeadlineNs))) break;
          if (nowNs >= pacedDrainDeadlineNs) {
            invalidReason = 'paced_drain_timeout';
            break;
          }
          const waitNs = nowNs < phaseDeadlineNs ? phaseDeadlineNs - nowNs : pacedDrainDeadlineNs - nowNs;
          const readyCount = poller.wait(pollBuffer,
            Math.min(10, Math.max(1, Number((waitNs + 999_999n) / 1_000_000n))));
          for (let offset = 0; offset < readyCount; offset += 1) {
            const index = pollBuffer.slot(offset);
            if (!Number.isInteger(index) || index < 0 || index >= subs.length
                || !pollEventHas({ revents: pollBuffer.revents(offset) }, POLLIN)) continue;
            for (let receivedCount = 0; receivedCount < MAX_BURST_PER_SENDER; receivedCount += 1) {
              const received = receivedBySub[index];
              if (!subs[index].subscribe(received, zlink.RecvFlags.DontWait)) break;
              const parts = received.parts;
              const payload = measurementPayload(parts);
              if (!payload) throw new Error('invalid multipart PUBSUB payload');
              const data = payload.data();
              const receivedAtNs = monotonicNs();
              const header = decodeMetricHeader(data);
              if (receivedAtNs >= pacedDrainDeadlineNs) break;
              if (!header || header.runId !== runId || header.msgSize !== options.msgSize) continue;
              lastPayloadNs = receivedAtNs;
              if (isPhaseMarker(header, PHASE_LATENCY)) {
                pacedStopped.add(index);
                continue;
              }
              if (header.phase !== PHASE_WARMUP && header.phase !== PHASE_LATENCY) continue;
              pacedCounts[index] += 1;
              if (pacedEpochNs === 0n && header.sentTsNs > 0n) pacedEpochNs = header.sentTsNs;
              if (header.phase === PHASE_LATENCY && catchUpNs !== 0n
                  && header.sentTsNs > 0n && header.sentTsNs <= receivedAtNs) {
                latencyCounts[index] += 1;
                latency.recordLatencyNs(Number(receivedAtNs - header.sentTsNs));
              }
            }
          }
          const observedAtNs = monotonicNs();
          if (catchUpNs === 0n && pacedEpochNs !== 0n
              && observedAtNs <= pacedEpochNs + latencyDurationNs) {
            const scheduled = scheduledCount(target, pacedEpochNs, observedAtNs);
            if (tracker.observe(observedAtNs, pacedCounts, scheduled)) {
              catchUpNs = observedAtNs;
              console.log(`PHASE_CATCHUP,${options.msgSize}`);
            }
          }
        }
        const latencyReceived = Math.min(...latencyCounts);
        console.log(`PHASE_COMPLETE,${options.msgSize},${latencyReceived}`);
        const activeTotal = activeCounts.reduce((sum, count) => sum + count, 0);
        const latencyResult = await latency.finish();
        if (inputClosed) return;
        if (invalidReason === null && tracker.caughtUp && latencyResult.accepted > 0) {
          for (const resultLine of summarizeMetrics(
            'PUBSUB', options.transport, options.msgSize, latencyResult.latenciesNs, options.duration,
            'current', activeTotal, latencyResult.latencyMeanNs, 'multi'
          )) console.log(resultLine);
        } else {
          invalidReason ??= 'receiver_not_caught_up_by_deadline';
          const throughput = activeTotal / options.duration;
          const bandwidth = throughput * options.msgSize / 1_000_000;
          console.log(`RESULT,current,PUBSUB,${options.transport},${options.msgSize},throughput,${throughput.toFixed(3)}`);
          console.log(`RESULT,current,PUBSUB,${options.transport},${options.msgSize},bandwidth,${bandwidth.toFixed(3)}`);
          for (const metric of ['latency', 'latency_p95', 'latency_p99']) {
            console.log(`RESULT,current,PUBSUB,${options.transport},${options.msgSize},${metric},invalid:${invalidReason}`);
          }
        }
        break;
      }
    }

    console.log(`CLIENT_DONE,${options.msgSize}`);
  } finally {
    rl?.close();
    pollBuffer?.close();
    poller?.close();
    for (const received of receivedBySub) {
      received.close();
    }
    for (const sub of subs) {
      sub.close();
    }
    ctx.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
