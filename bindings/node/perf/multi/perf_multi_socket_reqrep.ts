// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createPayload,
  createRunId,
  currentEpochNs,
  decodeMetricHeader,
  sleepImmediate,
  stampPayload,
  summarizeMetrics
} = require('../common/perf_metrics');
const { configureTlsClient } = require('../common/perf_tls');
const {
  POLLCOMPLETION,
  appendMeasurement,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  pollEvents,
  waitPollerOne,
  waitForConnectionReady
} = require('./perf_multi_runtime');
const {
  MAX_BURST_PER_SENDER,
  MULTI_DRAIN_LIMIT_SECONDS,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  SETTLE_NS,
  SharedSchedule,
  latencySampleNs,
  targetRate
} = require('./perf_multi_pubsub_measurement');

// Read once per process: the runner fixes PERF_PART_COUNT before launching
// this process, and this is on the per-message path. A per-message
// `process.env` lookup puts harness instrumentation inside the measured
// path and charges it only to the binding runner. C reference:
// bindings/c/perf/common/perf_zlink_part_helpers.hpp
// perf_measurement_part_count.
const MEASUREMENT_PART_COUNT = process.env.PERF_PART_COUNT === '1' ? 1 : 2;

function measurementPayload(parts) {
  const count = MEASUREMENT_PART_COUNT;
  if (!Array.isArray(parts) || parts.length !== count) return null;
  if (count === 2 && parts[1].data().length !== 0) return null;
  return parts[0];
}

function closeParts(parts) {
  for (const part of parts ?? []) part?.close?.();
}

function pollTimeoutUntil(deadlineNs, maxWaitMs) {
  const remainingNs = BigInt(deadlineNs) - BigInt(currentEpochNs());
  if (remainingNs <= 0n) return 0;
  const remainingMs = Number(remainingNs / 1_000_000n);
  return Math.min(maxWaitMs, Math.max(1, remainingMs));
}

async function runSocketReqRepClient({ options, pattern, routerClient, serverRoutingId }) {
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'client', pattern);
  const sockets = [];
  let completionPoller = null;
  let completionEvents = null;
  let rl = null;

  try {
    for (let i = 0; i < options.clients; i += 1) {
      const socket = routerClient ? zlink.createRouterSocket(ctx) : zlink.createDealerSocket(ctx);
      applySocketPolicy(socket, { transport: options.transport });
      configureTlsClient(socket, options.transport);
      socket.setRoutingId(zlink.RoutingId.from(Buffer.from(`CLIENT-${i}`, 'ascii')));
      if (routerClient) socket.options.setConnectRoutingId(serverRoutingId);
      sockets.push(socket);
      await waitForConnectionReady(socket, () => socket.connect(options.endpoint));
    }
    ctx.recalculateAutoHwm();
    for (const socket of sockets) {
      emitMultiSocketHwmDetail(socket, 'endpoint', options.transport, options.msgSize);
    }
    completionPoller = zlink.createPoller();
    completionEvents = zlink.createPollEvents(Math.max(1, sockets.length));
    for (let index = 0; index < sockets.length; index += 1) {
      completionPoller.add(sockets[index], pollEvents(POLLCOMPLETION), index);
    }
    // PERF_POLICY.md:469-471 - the C request/reply client uses no runner
    // CLIENT_READY/START barrier; its own CONNECTION_READY gate above is the
    // whole ready condition. A binding runner must not add one.

    const runId = createRunId(1);
    const activeStartNs = currentEpochNs();
    const activeStopNs = activeStartNs
      + BigInt(Math.floor(options.duration * 1_000_000_000));
    const latencyCollector = createMetricCollector({
      suite: 'multi', runId, msgSize: options.msgSize, roundTrip: true
    });
    const requestTimeoutMs = Math.max(1,
      Number(process.env.PERF_MULTI_REQREP_TIMEOUT_MS ?? 200));
    let seq = 1n;

    const payloadTemplates = sockets.map(() => createPayload(options.msgSize));
    const pending = new Set();
    const blocked = new Map();
    const available = sockets.map(() => true);
    let nextSocket = 0;
    let requestFailure = null;
    let activeReceived = 0;
    let pacedReceived = 0;
    let pacedEpochNs = 0n;
    let latencyDurationNs = 0n;

    const collectReply = async (reply) => {
      let parts = null;
      try {
        parts = await reply;
        const replyPayload = measurementPayload(parts);
        const observedNs = currentEpochNs();
        const data = replyPayload?.data?.() ?? null;
        const header = data && decodeMetricHeader(data);
        if (header?.runId === runId && header.msgSize === options.msgSize) {
          if (header.phase === PHASE_ACTIVE && observedNs < activeStopNs) {
            activeReceived += 1;
          } else if (pacedEpochNs > 0n) {
            const sampleNs = latencySampleNs(
              header, observedNs, pacedEpochNs, latencyDurationNs
            );
            if (sampleNs !== null) {
              latencyCollector.recordLatencyNs(Number(sampleNs));
              pacedReceived += 1;
            }
          }
        }
      } catch (error) {
        if (error instanceof zlink.RequestError
            && error.result === zlink.RequestResult.TimedOut) return;
        throw error;
      } finally {
        closeParts(parts);
      }
    };

    while (currentEpochNs() < activeStopNs) {
      const sendStart = nextSocket;
      for (let offset = 0; offset < sockets.length; offset += 1) {
        const index = (sendStart + offset) % sockets.length;
        if (!available[index]) continue;
        const payload = Buffer.from(payloadTemplates[index]);
        const currentSeq = seq;
        seq += 1n;
        // Concurrent logical requests cannot share the stamped first part.
        // The binding owns any pre-admission WRITABLE retry of this Buffer;
        // appendMeasurement shares only the immutable empty tail.
        stampPayload(payload, {
          phase: PHASE_ACTIVE, runId, msgSize: options.msgSize, seq: currentSeq
        });
        let submission;
        try {
          const operation = routerClient
            ? sockets[index].request(serverRoutingId)
            : sockets[index].request();
          submission = appendMeasurement(operation, payload)
            .timeout(requestTimeoutMs).submit();
        } catch (error) {
          requestFailure = error;
          break;
        }
        const task = collectReply(submission.reply);
        pending.add(task);
        task.catch((error) => { requestFailure = error; })
          .finally(() => pending.delete(task));
        if (submission.result === zlink.SubmitResult.Backpressured) {
          available[index] = false;
          const admission = submission.admitted.then(
            () => { available[index] = true; },
            (error) => { requestFailure = error; }
          ).finally(() => blocked.delete(index));
          blocked.set(index, admission);
        }
      }
      nextSocket = (sendStart + 1) % sockets.length;
      if (requestFailure) throw requestFailure;
      // Match the C multi REQREP turn: after one bounded socket sweep, drain
      // the single completion-only poller once and let Promise continuations
      // run. A fully backpressured sweep may wait for the Core signal; a sweep
      // that submitted work only probes readiness.
      const waitMs = blocked.size === sockets.length
        ? pollTimeoutUntil(activeStopNs, 50)
        : 0;
      waitPollerOne(completionPoller, completionEvents, waitMs);
      await sleepImmediate();
    }
    const drainStopNs = currentEpochNs()
      + BigInt(Math.max(1_000, requestTimeoutMs * 4)) * 1_000_000n;
    while ((pending.size > 0 || blocked.size > 0)
           && currentEpochNs() < drainStopNs && !requestFailure) {
      waitPollerOne(
        completionPoller,
        completionEvents,
        pollTimeoutUntil(drainStopNs, 50)
      );
      await sleepImmediate();
    }
    if (requestFailure) throw requestFailure;
    if (pending.size > 0 || blocked.size > 0) {
      throw new Error(
        'request completion drain timed out '
        + `(replies=${pending.size}, admissions=${blocked.size})`
      );
    }

    if (activeReceived <= 0) throw new Error('request/reply received no active replies');
    const latencySeconds = Math.max(1,
      Number(process.env.PERF_MULTI_LATENCY_DURATION_SECONDS) || options.duration);
    const schedule = new SharedSchedule(
      currentEpochNs(), targetRate(activeReceived, options.duration)
    );
    pacedEpochNs = schedule.epochNs;
    latencyDurationNs = BigInt(Math.floor(latencySeconds * 1_000_000_000));
    const pacedStopNs = schedule.epochNs + SETTLE_NS + latencyDurationNs;
    let pacedSends = 0;
    let progress = 0;
    while (currentEpochNs() < pacedStopNs) {
      const nowNs = currentEpochNs();
      if (schedule.due(nowNs)) {
        let index = -1;
        for (let offset = 0; offset < sockets.length; offset += 1) {
          const candidate = (nextSocket + offset) % sockets.length;
          if (available[candidate]) { index = candidate; break; }
        }
        if (index >= 0) {
          const payload = Buffer.from(payloadTemplates[index]);
          stampPayload(payload, {
            phase: nowNs < schedule.epochNs + SETTLE_NS ? PHASE_WARMUP : PHASE_LATENCY,
            runId,
            msgSize: options.msgSize,
            seq
          });
          seq += 1n;
          let submission;
          try {
            const operation = routerClient
              ? sockets[index].request(serverRoutingId)
              : sockets[index].request();
            submission = appendMeasurement(operation, payload)
              .timeout(requestTimeoutMs).submit();
          } catch (error) {
            requestFailure = error;
            break;
          }
          const task = collectReply(submission.reply);
          pending.add(task);
          task.catch((error) => { requestFailure = error; })
            .finally(() => pending.delete(task));
          if (submission.result === zlink.SubmitResult.Backpressured) {
            available[index] = false;
            let settled = false;
            let admissionError = null;
            const admission = submission.admitted.then(
              () => { settled = true; available[index] = true; },
              (error) => { settled = true; admissionError = error; }
            ).finally(() => blocked.delete(index));
            blocked.set(index, admission);
            while (!settled) {
              waitPollerOne(completionPoller, completionEvents, 50);
              await sleepImmediate();
            }
            await admission;
            if (admissionError) {
              requestFailure = admissionError;
              break;
            }
          }
          schedule.accepted();
          pacedSends += 1;
          nextSocket = (index + 1) % sockets.length;
          progress += 1;
          if (progress === MAX_BURST_PER_SENDER) {
            progress = 0;
            waitPollerOne(completionPoller, completionEvents, 0);
            await sleepImmediate();
          }
          if (requestFailure) break;
          continue;
        }
      }
      if (requestFailure) break;
      const untilNs = schedule.due(nowNs) ? nowNs : schedule.nextNs();
      const waitMs = untilNs <= nowNs ? 0
        : Math.floor(Number(untilNs - nowNs) / 1_000_000);
      waitPollerOne(completionPoller, completionEvents, Math.min(50, Math.max(0, waitMs)));
      await sleepImmediate();
    }

    const pacedDrainStopNs = currentEpochNs()
      + BigInt(MULTI_DRAIN_LIMIT_SECONDS) * 1_000_000_000n;
    while ((pending.size > 0 || blocked.size > 0)
           && currentEpochNs() < pacedDrainStopNs && !requestFailure) {
      waitPollerOne(completionPoller, completionEvents, 50);
      await sleepImmediate();
    }
    if (requestFailure) throw requestFailure;
    if (pending.size > 0 || blocked.size > 0) {
      throw new Error(
        'paced request completion drain timed out '
        + `(replies=${pending.size}, admissions=${blocked.size})`
      );
    }

    const latencyResult = await latencyCollector.finish();
    if (pacedReceived === 0) throw new Error('request/reply received no paced latency replies');
    console.log(
      `BENCH_DIAG,${pattern},${options.msgSize}`
      + `,active_received_rate,${(activeReceived / options.duration).toPrecision(12)}`
      + `,target_sender_rate,${schedule.rate.toPrecision(12)}`
      + `,paced_received_rate,${(pacedReceived / latencySeconds).toPrecision(12)}`
      + `,latency_samples,${latencyResult.accepted},paced_sends,${pacedSends}`
    );
    for (const line of summarizeMetrics(pattern, options.transport, options.msgSize,
      latencyResult.latenciesNs, options.duration, 'current', activeReceived,
      latencyResult.latencyMeanNs, 'multi')) {
      console.log(line);
    }
    console.log(`CLIENT_DONE,${options.msgSize}`);
    // PERF_MULTI_TEST_POLICY.md:386-388 / PERF_POLICY.md:483-486 - keep the
    // request completion target sockets open until the runner has stopped the
    // server and sent STOP. C reference:
    // bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:722-731.
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    let stopped = false;
    for await (const line of rl) {
      if (line === 'STOP' || line === 'QUIT') { stopped = true; break; }
    }
    if (!stopped) {
      throw new Error('runner closed stdin before STOP after CLIENT_DONE');
    }
  } finally {
    rl?.close();
    completionEvents?.close();
    completionPoller?.close();
    for (const socket of sockets) socket.close();
    ctx.close();
  }
}

module.exports = { runSocketReqRepClient };
