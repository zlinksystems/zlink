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
  HEADER_SIZE,
  sleepImmediate,
  stampPayload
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
  MULTI_DRAIN_LIMIT_NS,
  MAX_PACED_WAIT_MS,
  PacedSenders,
  PHASE_ACTIVE,
  SETTLE_NS,
  SharedSchedule,
  latencySampleNs,
  pacedLatencySeconds,
  pollTimeoutUntil,
  printDiagnostic,
  summarizePacedMetrics,
  targetRate
} = require('./perf_multi_measurement');

// Read once per process: the runner fixes PERF_PART_COUNT before launching
// this process, and this is on the per-message path. A per-message
// `process.env` lookup puts harness instrumentation inside the measured
// path and charges it only to the binding runner. C reference:
// bindings/c/perf/common/perf_zlink_part_helpers.hpp
// perf_measurement_part_count.
const MEASUREMENT_PART_COUNT = process.env.PERF_PART_COUNT === '1' ? 1 : 2;
const WEBSOCKET_PROGRESS_BYTES = 32 * 1024;

function measurementPayload(parts) {
  const count = MEASUREMENT_PART_COUNT;
  if (!Array.isArray(parts) || parts.length !== count) return null;
  if (count === 2 && parts[1].data().length !== 0) return null;
  return parts[0];
}

function closeParts(parts) {
  for (const part of parts ?? []) part?.close?.();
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
    const websocketTransport = options.transport === 'ws' || options.transport === 'wss';
    // Match C's payload budget between completion polls for WebSocket transports.
    const payloadSize = Math.max(options.msgSize, HEADER_SIZE);
    const submitCount = websocketTransport
      ? Math.min(sockets.length, Math.max(1, Math.floor(WEBSOCKET_PROGRESS_BYTES / payloadSize)))
      : sockets.length;
    const pending = new Set();
    const blocked = new Map();
    const available = sockets.map(() => true);
    let nextSocket = 0;
    let requestFailure = null;
    let requestTimeouts = 0;
    let activeSends = 0;
    let activeReceived = 0;
    let pacedReceived = 0;
    let sampleStartNs = 0n;
    let sampleStopNs = 0n;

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
          } else if (sampleStartNs > 0n) {
            const sampleNs = latencySampleNs(
              header, observedNs, sampleStartNs, sampleStopNs
            );
            if (sampleNs !== null) {
              latencyCollector.recordLatencyNs(Number(sampleNs));
              pacedReceived += 1;
            }
          }
        }
      } catch (error) {
        if (error instanceof zlink.RequestError
            && error.result === zlink.RequestResult.TimedOut) {
          requestTimeouts += 1;
          return;
        }
        throw error;
      } finally {
        closeParts(parts);
      }
    };

    const submitRequest = (index, phase, sentTsNs = undefined) => {
      // A logical request owns its payload across the binding's managed
      // admission and reply stages.
      const payload = Buffer.from(payloadTemplates[index]);
      stampPayload(payload, { phase, runId, msgSize: options.msgSize, seq, sentTsNs });
      seq += 1n;
      const operation = routerClient
        ? sockets[index].request(serverRoutingId)
        : sockets[index].request();
      const submission = appendMeasurement(operation, payload).timeout(requestTimeoutMs).submit();
      if (submission.result !== zlink.SubmitResult.Ok
          && submission.result !== zlink.SubmitResult.Backpressured) {
        throw new Error(`request send rejected: ${submission.result}`);
      }
      const task = collectReply(submission.reply);
      pending.add(task);
      task.catch((error) => { requestFailure ??= error; })
        .finally(() => pending.delete(task));
      return submission;
    };

    while (currentEpochNs() < activeStopNs) {
      const sendStart = nextSocket;
      for (let offset = 0; offset < submitCount; offset += 1) {
        const index = (sendStart + offset) % sockets.length;
        if (!available[index]) continue;
        const submission = submitRequest(index, PHASE_ACTIVE);
        if (submission.result === zlink.SubmitResult.Backpressured) {
          available[index] = false;
          const admission = submission.admitted.then(
            () => { available[index] = true; activeSends += 1; },
            (error) => { requestFailure = error; }
          ).finally(() => blocked.delete(index));
          blocked.set(index, admission);
        } else {
          activeSends += 1;
        }
      }
      nextSocket = (sendStart + (websocketTransport ? submitCount : 1)) % sockets.length;
      if (requestFailure) throw requestFailure;
      // Match the C multi REQREP turn: after one bounded socket sweep, drain
      // the single completion-only poller once and let Promise continuations
      // run. A fully backpressured sweep may wait for the Core signal; a sweep
      // that submitted work only probes readiness.
      const waitMs = blocked.size === sockets.length
        ? pollTimeoutUntil(activeStopNs, MAX_PACED_WAIT_MS)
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
        pollTimeoutUntil(drainStopNs, MAX_PACED_WAIT_MS)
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

    if (activeReceived <= 0) {
      throw new Error(`request/reply received no active replies (request_timeouts=${requestTimeouts})`);
    }
    const latencySeconds = pacedLatencySeconds(options.duration);
    const schedule = new SharedSchedule(
      currentEpochNs(), targetRate(activeReceived, options.duration)
    );
    sampleStartNs = schedule.epochNs + SETTLE_NS;
    const pacedStopNs = sampleStartNs + BigInt(Math.floor(latencySeconds * 1_000_000_000));
    sampleStopNs = pacedStopNs;
    const senders = new PacedSenders(schedule, pacedStopNs, sockets.length);
    const pacedDrainStopNs = pacedStopNs + MULTI_DRAIN_LIMIT_NS;
    while (currentEpochNs() < pacedStopNs && !requestFailure) {
      // Use the same turn budget as in the active sweep, with one request per sender.
      const submitted = senders.submitDue(submitRequest, 1, submitCount);
      const pacedWaitMs = senders.waitMs(submitted);
      waitPollerOne(completionPoller, completionEvents, pacedWaitMs);
      await sleepImmediate();
    }

    while ((pending.size > 0 || senders.blockedCount > 0)
           && currentEpochNs() < pacedDrainStopNs && !requestFailure) {
      senders.checkFailure();
      waitPollerOne(completionPoller, completionEvents, pollTimeoutUntil(pacedDrainStopNs, MAX_PACED_WAIT_MS));
      await sleepImmediate();
    }
    senders.checkFailure();
    if (requestFailure) throw requestFailure;
    const drained = pending.size === 0 && senders.blockedCount === 0;

    const latencyResult = await latencyCollector.finish();
    printDiagnostic({
      pattern, options, activeSends, activeReceived, schedule, pacedReceived, latencySeconds,
      requestTimeouts
    });
    if (drained && pacedReceived === 0) throw new Error('request/reply received no paced latency replies');
    for (const line of summarizePacedMetrics(pattern, options, latencyResult, activeReceived, drained)) {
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
