// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createRunId,
  decodeMetricHeader
} = require('../common/perf_metrics');
const {
  CatchUpTracker,
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  MULTI_DRAIN_LIMIT_NS,
  pacedLatencySeconds,
  scheduledCount,
  summarizePacedMetrics,
  targetRate
} = require('./perf_multi_measurement');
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
  connectClients
} = require('./perf_multi_runtime');
const monotonicNs = () => process.hrtime.bigint();

function yieldToEventLoop() {
  return new Promise((resolve) => setImmediate(resolve));
}

function receiveWaitMs(now: bigint, deadline: bigint, drainDeadline: bigint,
  producerDone: bigint, lastPayload: bigint) {
  const quiet = (lastPayload > producerDone ? lastPayload : producerDone) + 50_000_000n;
  const end = now < deadline ? deadline
    : producerDone && quiet < drainDeadline ? quiet : drainDeadline;
  return Math.min(100, Math.max(1, Number((end - now) / 1_000_000n)));
}

function readHeader(message, runId, size) {
  if (message.routingId || Buffer.byteLength(message.topic) !== 5) return null;
  const payload = measurementPayload(message.parts);
  if (!payload) throw new Error('invalid multipart PUBSUB payload');
  const header = decodeMetricHeader(payload.data());
  return header?.runId === runId && header.msgSize === size ? header : null;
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
      subs.push(sub);
      receivedBySub.push(new zlink.TopicMessage());
    }
    await connectClients(subs, options.endpoint);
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
        const drainDeadlineNs = activeStopNs + MULTI_DRAIN_LIMIT_NS;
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
          const readyCount = poller.wait(pollBuffer,
            receiveWaitMs(nowNs, activeStopNs, drainDeadlineNs, activeDoneAtNs, lastPayloadNs));
          for (let offset = 0; offset < readyCount; offset += 1) {
            const index = pollBuffer.slot(offset);
            if (!Number.isInteger(index) || index < 0 || index >= subs.length
                || !pollEventHas({ revents: pollBuffer.revents(offset) }, POLLIN)) continue;
            for (let receivedCount = 0; receivedCount < MAX_BURST_PER_SENDER; receivedCount += 1) {
              const received = receivedBySub[index];
              if (!subs[index].subscribe(received, zlink.RecvFlags.DontWait)) break;
              const header = readHeader(received, runId, options.msgSize);
              const receivedAtNs = monotonicNs();
              if (receivedAtNs >= drainDeadlineNs) break;
              lastPayloadNs = receivedAtNs;
              if (!header) continue;
              if (isPhaseMarker(header, PHASE_ACTIVE)) {
                stopped.add(index);
                continue;
              }
              if (header.phase !== PHASE_ACTIVE) continue;
              if (receivedAtNs < activeStopNs) {
                activeCounts[index] += 1;
              }
            }
          }
        }
        const activeReceived = Math.min(...activeCounts);
        if (activeReceived <= 0) throw new Error('PUBSUB active receiver count is zero');
        console.log(`PHASE_DRAINED,${options.msgSize},${activeReceived}`);

        const latencySeconds = pacedLatencySeconds(options.duration);
        const target = targetRate(activeReceived, options.duration);
        const tracker = new CatchUpTracker(target);
        const pacedCounts = new Array(subs.length).fill(0);
        const latencyCounts = new Array(subs.length).fill(0);
        const latency = createMetricCollector({ suite: 'multi', runId, msgSize: options.msgSize });
        const reference = createMetricCollector({ suite: 'multi', runId, msgSize: options.msgSize });
        let floor = Infinity;
        let nextProgressNs = 0n;
        const latencyDurationNs = BigInt(Math.floor(latencySeconds * 1e9));
        const pacedStartNs = monotonicNs();
        const phaseDeadlineNs = pacedStartNs + 2n * latencyDurationNs;
        let pacedEpochNs = 0n;
        const pacedDrainDeadlineNs = phaseDeadlineNs + MULTI_DRAIN_LIMIT_NS;
        let catchUpNs = 0n;
        const pacedStopped = new Set();
        let drained = true;
        lastPayloadNs = pacedStartNs;
        while (true) {
          await yieldToEventLoop();
          if (inputClosed) return;
          const nowNs = monotonicNs();
          if (latencyDoneAtNs !== 0n && latencyDoneAtNs < pacedDrainDeadlineNs
              && (pacedStopped.size === subs.length
                || (nowNs >= phaseDeadlineNs && (lastPayloadNs > latencyDoneAtNs ? lastPayloadNs : latencyDoneAtNs)
                  + 50_000_000n <= (nowNs < pacedDrainDeadlineNs ? nowNs : pacedDrainDeadlineNs)))) break;
          if (nowNs >= pacedDrainDeadlineNs) {
            drained = false;
            break;
          }
          const readyCount = poller.wait(pollBuffer,
            receiveWaitMs(nowNs, phaseDeadlineNs, pacedDrainDeadlineNs, latencyDoneAtNs, lastPayloadNs));
          for (let offset = 0; offset < readyCount; offset += 1) {
            const index = pollBuffer.slot(offset);
            if (!Number.isInteger(index) || index < 0 || index >= subs.length
                || !pollEventHas({ revents: pollBuffer.revents(offset) }, POLLIN)) continue;
            for (let receivedCount = 0; receivedCount < MAX_BURST_PER_SENDER; receivedCount += 1) {
              const received = receivedBySub[index];
              if (!subs[index].subscribe(received, zlink.RecvFlags.DontWait)) break;
              const header = readHeader(received, runId, options.msgSize);
              const receivedAtNs = monotonicNs();
              if (receivedAtNs >= pacedDrainDeadlineNs) break;
              lastPayloadNs = receivedAtNs;
              if (!header) continue;
              if (isPhaseMarker(header, PHASE_LATENCY)) {
                pacedStopped.add(index);
                continue;
              }
              if (header.phase !== PHASE_WARMUP && header.phase !== PHASE_LATENCY) continue;
              pacedCounts[index] += 1;
              if (pacedEpochNs === 0n && header.sentTsNs > 0n) pacedEpochNs = header.sentTsNs;
              if (header.sentTsNs > 0n && header.sentTsNs <= receivedAtNs) {
                const sample = Number(receivedAtNs - header.sentTsNs);
                reference.recordLatencyNs(sample);
                if (header.phase === PHASE_LATENCY && catchUpNs !== 0n) {
                  latencyCounts[index] += 1;
                  latency.recordLatencyNs(sample);
                }
              }
            }
          }
          const observedAtNs = monotonicNs();
          if (catchUpNs === 0n && pacedEpochNs !== 0n
              && observedAtNs <= pacedEpochNs + latencyDurationNs) {
            const scheduled = scheduledCount(target, pacedEpochNs, observedAtNs);
            const caughtUp = tracker.observe(observedAtNs, pacedCounts, scheduled);
            if (observedAtNs >= nextProgressNs) {
              floor = Math.min(floor, tracker.inFlight);
              nextProgressNs = observedAtNs + 1_000_000_000n;
            }
            if (caughtUp) {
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
        const referenceResult = await reference.finish();
        if (!drained || !tracker.caughtUp || !latencyResult.accepted) {
          const { percentile } = require('../common/perf_measurement');
          const samples = referenceResult.latenciesNs.sort((a, b) => a - b);
          const prefix = `REFERENCE,current,PUBSUB,${options.transport},${options.msgSize}`;
          if (!Number.isFinite(floor)) floor = 0;
          for (const p of [50, 99]) {
            const ms = percentile(samples, p / 100) / 1e6;
            console.log(`${prefix},latency_ref_p${p},${ms.toFixed(6)}`);
          }
          console.log(`${prefix},inflight_floor,${floor}`);
          console.log(`${prefix},inflight_floor_ms,${(floor * 1000 / target).toFixed(6)}`);
        }
        const invalidReason = drained && (!tracker.caughtUp || latencyResult.accepted === 0)
          ? 'receiver_not_caught_up_by_deadline' : undefined;
        for (const line of summarizePacedMetrics(
          'PUBSUB', options, latencyResult, activeTotal, drained, invalidReason
        )) console.log(line);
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
