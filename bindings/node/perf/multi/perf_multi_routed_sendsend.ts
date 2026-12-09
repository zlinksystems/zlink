// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createPayload,
  createRunId,
  decodeMetricHeader,
  HEADER_SIZE,
  currentEpochNs,
  sleepImmediate,
  stampPayload,
  summarizeMetrics
} = require('../common/perf_metrics');
const { configureTlsClient, configureTlsServer } = require('../common/perf_tls');
const {
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  MULTI_DRAIN_LIMIT_SECONDS,
  SETTLE_NS,
  SharedSchedule,
  targetRate,
  latencySampleNs
} = require('./perf_multi_pubsub_measurement');
const { parseMultiArgs } = require('./perf_multi_common');
const {
  POLLIN,
  POLLCOMPLETION,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  measurementParts,
  measurementPayload,
  pollEvents,
  pollEventHas,
  recvNoWaitInto,
  sendRouted,
  waitForConnectionReady,
  waitForConnectionReadyCount,
  waitPollerOne
} = require('./perf_multi_runtime');

// Read once per process: the runner fixes PERF_PART_COUNT before launching
// this process, and this is on the per-message recv path. A per-message
// `process.env` lookup puts harness instrumentation inside the measured path.
const MEASUREMENT_PART_COUNT = process.env.PERF_PART_COUNT === '1' ? 1 : 2;

const SERVER_ROUTING_ID = zlink.RoutingId.from(Buffer.from('SERVER', 'ascii'));
const ASYNC_PROGRESS_BATCH = MAX_BURST_PER_SENDER;
const RELAY_TEARDOWN_RESERVE_MS = 2000;

function positiveEnvMs(names, fallback) {
  for (const name of names) {
    const parsed = Number(process.env[name]);
    if (Number.isFinite(parsed) && parsed > 0) return Math.floor(parsed);
  }
  return fallback;
}

function relayShutdownDrainMs() {
  const sendDrainMs = positiveEnvMs(['PERF_MULTI_SEND_DRAIN_TIMEOUT_MS'], 5000);
  const shutdownMs = positiveEnvMs([
    'PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS',
    'PERF_SERVER_SHUTDOWN_TIMEOUT_MS'
  ], 5000);
  return Math.max(250, Math.min(sendDrainMs, shutdownMs - RELAY_TEARDOWN_RESERVE_MS));
}

// Echo clients keep their sockets open until every admitted record has been
// received. This count is observed only during teardown; it never gates sends
// in the active window.
class EchoReplyDrain {
  pending: number;

  constructor() {
    this.pending = 0;
  }

  // Count before awaiting admission because receive dispatch can precede the
  // Promise continuation even though Core has already admitted the record.
  submitted() {
    this.pending += 1;
  }

  admissionRejected() {
    this.finishOne('echo admission rejection without a matching submission');
  }

  received() {
    this.finishOne('echo reply without a matching submission');
  }

  finishOne(errorMessage) {
    if (this.pending === 0) throw new Error(errorMessage);
    this.pending -= 1;
  }
}

function resolveRoutedPattern(pattern, family) {
  const base = family;
  const normalized = String(pattern || `${base}_REQREP`).trim().toUpperCase();
  if (normalized === base || normalized === `${base}_SENDSEND`) {
    return `${base}_SENDSEND`;
  }
  return `${base}_REQREP`;
}

function createClientSocket(ctx, routerClient) {
  return routerClient
    ? zlink.createRouterSocket(ctx)
    : zlink.createDealerSocket(ctx);
}

function sendPayload(socket, routerClient, payload) {
  return routerClient
    ? sendRouted(socket, SERVER_ROUTING_ID, payload)
    : sendRouted(socket, payload);
}

function submitServerReply(received) {
  try {
    let reply = received.send();
    for (const part of received.parts) {
      reply = reply.message(part);
    }
    return reply.submit();
  } catch (error) {
    if (error instanceof zlink.SubmitError
        && (error.result === zlink.SubmitResult.NotConnected
          || error.result === zlink.SubmitResult.NotFound)) {
      return null;
    }
    throw error;
  }
}

async function sendServerReply(received) {
  const submission = submitServerReply(received);
  if (submission?.result === zlink.SubmitResult.Backpressured) {
    await submission.admitted;
  }
  return true;
}

async function runRoutedSendSendRounds({
  sockets,
  payloads,
  measurementRecords,
  routerClient,
  msgSize,
  runId,
  activeStopNs,
  sendDrainStopNs,
  replyDrain = null,
  submit = sendPayload,
  drainReplies = async (_timeoutMs = 0) => {},
  yieldTurn = sleepImmediate,
  nowNs = currentEpochNs
}) {
  let seq = 1n;
  let nextSocket = 0;
  let failure = null;
  let okSinceProgress = 0;
  const available = sockets.map(() => true);
  const blocked = new Map();

  const submitOne = (index) => {
    available[index] = false;
    replyDrain?.submitted();
    let submission;
    try {
      submission = submit(
        sockets[index], routerClient, measurementRecords[index]
      );
    } catch (error) {
      available[index] = true;
      try {
        replyDrain?.admissionRejected();
      } catch (drainError) {
        failure ??= drainError;
        return;
      }
      failure ??= error;
      return;
    }

    if (submission.result === zlink.SubmitResult.Ok) {
      available[index] = true;
      return true;
    }
    const admission = submission.admitted.then(
      () => { available[index] = true; },
      (error) => {
        try {
          replyDrain?.admissionRejected();
        } catch (drainError) {
          failure ??= drainError;
          return;
        }
        failure ??= error;
      }
    ).finally(() => blocked.delete(index));
    blocked.set(index, admission);
    return false;
  };

  while (!failure && nowNs() < activeStopNs) {
    const sendStart = nextSocket;
    for (let offset = 0; offset < sockets.length; offset += 1) {
      if (nowNs() >= activeStopNs || failure) break;
      const index = (sendStart + offset) % sockets.length;
      if (!available[index]) continue;

      const currentSeq = seq;
      seq += 1n;
      stampPayload(payloads[index], {
        phase: 1, runId, msgSize, seq: currentSeq
      });
      // OK keeps the socket runnable without a Promise turn. BACKPRESSURED
      // removes only this socket until its admitted stage resolves.
      if (submitOne(index)) {
        okSinceProgress += 1;
        if (okSinceProgress === ASYNC_PROGRESS_BATCH) {
          okSinceProgress = 0;
          // The public poller owns completion draining. Match C's bounded
          // zero-time poll and then let Promise/socket-watch callbacks run.
          await drainReplies();
          await yieldTurn();
        }
      }
    }
    if (sockets.length > 0) {
      nextSocket = (sendStart + 1) % sockets.length;
    }

    if (blocked.size === sockets.length) {
      await drainReplies();
      await yieldTurn();
    }
  }

  // The active deadline stops new records. Keep receive/retry progress alive
  // inside the existing teardown deadline. Once admissions have settled, the
  // poller can wait for echoes without delaying a Promise continuation.
  while (blocked.size > 0 || (replyDrain?.pending ?? 0) > 0) {
    const remainingNs = BigInt(sendDrainStopNs) - BigInt(nowNs());
    if (remainingNs <= 0n) break;
    const remainingMs = Math.max(1, Number(remainingNs / 1_000_000n));
    const waitMs = blocked.size === 0 ? remainingMs : Math.min(50, remainingMs);
    await drainReplies(waitMs);
    await yieldTurn();
  }

  if (failure) throw failure;
  if (blocked.size > 0 || (replyDrain?.pending ?? 0) > 0) {
    throw new Error(
      'multi routed send admission or echo drain timed out '
      + `(echoes=${replyDrain?.pending ?? 0}, admissions=${blocked.size})`
    );
  }

  return { sent: seq - 1n };
}

async function runRoutedPacedRounds({
  sockets,
  payloads,
  measurementRecords,
  routerClient,
  msgSize,
  runId,
  schedule,
  latencyDurationNs,
  replyDrain,
  drainReplies,
  nowNs = currentEpochNs
}) {
  const phaseStopNs = schedule.epochNs + SETTLE_NS + BigInt(latencyDurationNs);
  const pacedDrainStopNs = phaseStopNs
    + BigInt(MULTI_DRAIN_LIMIT_SECONDS) * 1_000_000_000n;
  let nextSocket = 0;
  let seq = 1n;
  while (nowNs() < phaseStopNs) {
    const now = nowNs();
    if (schedule.due(now)) {
      const index = nextSocket;
      const phase = now < schedule.epochNs + SETTLE_NS ? PHASE_WARMUP : PHASE_LATENCY;
      stampPayload(payloads[index], { phase, runId, msgSize, seq });
      const submission = sendPayload(sockets[index], routerClient, measurementRecords[index]);
      replyDrain.submitted();
      if (submission.result === zlink.SubmitResult.Backpressured) {
        let settled = false;
        let admissionError = null;
        const admission = submission.admitted.then(
          () => { settled = true; },
          (error) => { settled = true; admissionError = error; }
        );
        while (!settled) {
          await drainReplies(0);
          await sleepImmediate();
        }
        await admission;
        if (admissionError) throw admissionError;
      }
      else if (submission.result !== zlink.SubmitResult.Ok) {
        replyDrain.admissionRejected();
        throw new Error(`paced echo send rejected: ${submission.result}`);
      }
      schedule.accepted();
      seq += 1n;
      nextSocket = (index + 1) % sockets.length;
      await drainReplies(0);
      continue;
    }
    const remainingMs = Math.floor(Number(schedule.nextNs() - now) / 1_000_000);
    await drainReplies(Math.min(50, Math.max(0, remainingMs)));
  }

  while (replyDrain.pending > 0 && nowNs() < pacedDrainStopNs) {
    await drainReplies(50);
  }
  if (replyDrain.pending > 0) throw new Error('paced echo reply drain timed out');
}

function trackPendingReplyTask(pendingTasks, task, reportFailure) {
  pendingTasks.add(task);
  task.catch(reportFailure)
    .finally(() => pendingTasks.delete(task));
}

async function runRoutedSendSendClient({ options, pattern, routerClient }) {
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'client', pattern);
  const sockets = [];
  const payloads = [];
  const measurementRecords = [];
  const replies = [];
  const poller = zlink.createPoller();
  const pollBuffer = zlink.createPollEvents(Math.max(1, options.clients));
  let rl = null;

  try {
    for (let i = 0; i < options.clients; i += 1) {
      const socket = createClientSocket(ctx, routerClient);
      applySocketPolicy(socket, { transport: options.transport });
      configureTlsClient(socket, options.transport);
      if (routerClient) {
        socket.setRoutingId(
          zlink.RoutingId.from(Buffer.from(`multi-router-client-${i}`, 'ascii'))
        );
        socket.options.setConnectRoutingId(SERVER_ROUTING_ID);
      } else {
        socket.setRoutingId(zlink.RoutingId.from(Buffer.from(`CLIENT-${i}`, 'ascii')));
      }
      sockets.push(socket);
      const payload = createPayload(options.msgSize);
      payloads.push(payload);
      measurementRecords.push(measurementParts(payload));
      replies.push(new zlink.Received());
    }

    for (let i = 0; i < sockets.length; i += 1) {
      await waitForConnectionReady(sockets[i], () => sockets[i].connect(options.endpoint));
      poller.add(sockets[i], pollEvents(POLLIN | POLLCOMPLETION), i);
    }
    ctx.recalculateAutoHwm();
    for (const socket of sockets) {
      emitMultiSocketHwmDetail(socket, 'endpoint', options.transport, options.msgSize);
    }

    // PERF_POLICY.md:469-471 - the C send/send echo client uses no runner
    // CLIENT_READY/START barrier (bindings/c/perf/multi/src/
    // perf_multi_dealer_router_client.cpp emits neither token). Its own
    // CONNECTION_READY gate above is the whole ready condition.

    const runId = createRunId(1);
    const activeStartNs = currentEpochNs();
    const activeStopNs = activeStartNs
      + BigInt(Math.floor(options.duration * 1_000_000_000));
    const collector = createMetricCollector({
      suite: 'multi',
      runId,
      msgSize: options.msgSize,
      activeStartNs,
      activeStopNs,
      roundTrip: true
    });
    const replyDrain = new EchoReplyDrain();
    let activeReceived = 0;
    let latencyReceived = 0;
    let pacedEpochNs = 0n;
    let latencyDurationNs = 0n;
    let repliesSinceYield = 0;
    const drainReadyReplies = async (timeoutMs = 0) => {
      const readyCount = poller.wait(pollBuffer, timeoutMs);
      for (let offset = 0; offset < readyCount; offset += 1) {
        const index = pollBuffer.slot(offset);
        if (!Number.isInteger(index) || index < 0 || index >= sockets.length) {
          continue;
        }
        const event = { revents: pollBuffer.revents(offset) };
        if (pollEventHas(event, POLLIN)) {
          while (recvNoWaitInto(sockets[index], replies[index])) {
            const reply = replies[index];
            const payload = measurementPayload(reply.parts);
            if (!payload) throw new Error('invalid multipart echo reply');
            const data = payload.data();
            const header = decodeMetricHeader(data);
            if (!header || data.length !== options.msgSize
                || header.runId !== runId
                || ![PHASE_ACTIVE, PHASE_WARMUP, PHASE_LATENCY].includes(header.phase)
                || header.msgSize !== options.msgSize) {
              continue;
            }
            const receivedAtNs = currentEpochNs();
            replyDrain.received();
            if (header.phase === PHASE_ACTIVE && receivedAtNs < activeStopNs) {
              activeReceived += 1;
            } else if (pacedEpochNs > 0n) {
              const sampleNs = latencySampleNs(
                header, receivedAtNs, pacedEpochNs, latencyDurationNs
              );
              if (sampleNs === null) continue;
              collector.recordLatencyNs(Number(sampleNs));
              latencyReceived += 1;
            }
            repliesSinceYield += 1;
            if (repliesSinceYield === ASYNC_PROGRESS_BATCH) {
              repliesSinceYield = 0;
              // Refill closes the previous owned parts. Keep the stable
              // per-socket Received wrapper and yield once per bounded batch.
              await sleepImmediate();
            }
          }
        }
      }
    };
    // C echo client (perf_multi_client_helpers.hpp): the teardown window is
    // max(PERF_MULTI_SEND_DRAIN_TIMEOUT_MS, 3 s per active second) because
    // small messages can fill every per-client Core queue.
    const sendDrainMs = Math.max(
      Math.max(1, Number(process.env.PERF_MULTI_SEND_DRAIN_TIMEOUT_MS ?? 5000)),
      Math.max(1, Math.floor(options.duration)) * 3000);
    const sendDrainStopNs = activeStopNs + BigInt(Math.floor(sendDrainMs * 1_000_000));

    await runRoutedSendSendRounds({
      sockets,
      payloads,
      measurementRecords,
      routerClient,
      msgSize: options.msgSize,
      runId,
      activeStopNs,
      sendDrainStopNs,
      replyDrain,
      drainReplies: drainReadyReplies
    });

    if (activeReceived <= 0) throw new Error('routed echo received no active replies');
    const latencySeconds = Math.max(1,
      Number(process.env.PERF_MULTI_LATENCY_DURATION_SECONDS) || options.duration);
    const schedule = new SharedSchedule(currentEpochNs(), targetRate(activeReceived, options.duration));
    const pacedTargetRate = schedule.rate;
    pacedEpochNs = schedule.epochNs;
    latencyDurationNs = BigInt(Math.floor(latencySeconds * 1_000_000_000));
    await runRoutedPacedRounds({
      sockets,
      payloads,
      measurementRecords,
      routerClient,
      msgSize: options.msgSize,
      runId,
      schedule,
      latencyDurationNs,
      replyDrain,
      drainReplies: drainReadyReplies
    });

    const result = await collector.finish();
    if (latencyReceived === 0) throw new Error('routed echo received no paced latency replies');
    console.log(
      `BENCH_DIAG,${pattern},${options.msgSize}`
      + `,active_received_rate,${(activeReceived / options.duration).toPrecision(12)}`
      + `,target_sender_rate,${pacedTargetRate.toPrecision(12)}`
      + `,paced_received_rate,${(latencyReceived / latencySeconds).toPrecision(12)}`
      + `,latency_samples,${result.accepted}`
    );
    for (const metricLine of summarizeMetrics(
      pattern,
      options.transport,
      options.msgSize,
      result.latenciesNs,
      options.duration,
      'current',
      activeReceived,
      result.latencyMeanNs,
      'multi'
    )) {
      console.log(metricLine);
    }
    // No CLIENT_DONE here: the C send/send echo client emits none
    // (PERF_POLICY.md:469-471, D-2). The runner observes client exit.
  } finally {
    rl?.close();
    pollBuffer.close();
    poller.close();
    for (const reply of replies) {
      reply.close();
    }
    for (const socket of sockets) {
      socket.close();
    }
    ctx.close();
  }
}

async function runRoutedSendSendServer({ options, pattern, family }) {
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', pattern);
  const router = zlink.createRouterSocket(ctx);
  const poller = zlink.createPoller();
  const received = new zlink.Received();
  const pendingTasks = new Set<Promise<boolean>>();
  let sendFailure = null;
  let replyBatchCount = 0;
  let pollBuffer = null;
  let rl = null;

  try {
    applySocketPolicy(router, { transport: options.transport });
    configureTlsServer(router, options.transport);
    if (family === 'ROUTER_ROUTER') {
      router.setRoutingId(SERVER_ROUTING_ID);
    }
    router.bind(options.endpoint);
    ctx.recalculateAutoHwm();
    emitMultiSocketHwmDetail(router, 'endpoint', options.transport, options.msgSize);
    poller.add(router, pollEvents(POLLIN | POLLCOMPLETION), 0);
    pollBuffer = zlink.createPollEvents(1);
    const readyBarrier = waitForConnectionReadyCount(router, options.clients);
    console.log(`READY,${options.endpoint}`);

    // PERF_POLICY.md:469-471 - the C send/send echo relay server has only a
    // stdin STOP/QUIT watcher and no runner START gate
    // (bindings/c/perf/multi/common/perf_multi_relay_server.hpp:667-677).
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    const stopController = new AbortController();
    rl.on('line', (line) => {
      if (line === 'STOP' || line === 'QUIT') {
        stopController.abort();
      }
    });

    await readyBarrier;
    while (!stopController.signal.aborted) {
      // Pending public admission stages and stdin both run on this event loop.
      // A zero-time readiness probe followed by setImmediate keeps those
      // signal-driven continuations runnable without a timer pump.
      const ready = waitPollerOne(poller, pollBuffer, 0);
      if (ready && pollEventHas(ready, POLLIN)) {
        while (router.recv(received, zlink.RecvFlags.DontWait)) {
          if (!received.routingId) {
            throw new Error('routed echo received without routing id');
          }
          const expectedParts = MEASUREMENT_PART_COUNT;
          if (received.parts.length !== expectedParts
              || (expectedParts === 2 && received.parts[1].size() !== 0)) {
            const partSizes = received.parts.map((part) => part.size()).join(',');
            throw new Error(
              `invalid multipart echo request: expected=${expectedParts}, sizes=${partSizes}`
            );
          }
          // OK replies keep draining this receive burst. On backpressure, C
          // returns to its completion poller before receiving another record;
          // drive the same public admission stage without retrying here.
          const submission = submitServerReply(received);
          if (submission?.result === zlink.SubmitResult.Backpressured) {
            const task = submission.admitted.then(() => true);
            trackPendingReplyTask(
              pendingTasks,
              task,
              (error) => { sendFailure ??= error; }
            );
            while (pendingTasks.has(task)) {
              waitPollerOne(poller, pollBuffer, 50);
              await sleepImmediate();
              if (sendFailure) throw sendFailure;
            }
          }
          replyBatchCount += 1;
          if (replyBatchCount === ASYNC_PROGRESS_BATCH) {
            replyBatchCount = 0;
            // Let Promise continuations reap settled admission tasks without
            // imposing an application reply window.
            await sleepImmediate();
            if (sendFailure) throw sendFailure;
          }
        }
      }
      await sleepImmediate();
      if (sendFailure) throw sendFailure;
    }
    // Only backpressured sends contribute a pending admission task. Give the
    // already-owned reply the same bounded post-STOP
    // drain as the C relay, while reserving time for socket/context teardown.
    const drainMs = relayShutdownDrainMs();
    const drainDeadlineNs = currentEpochNs() + BigInt(drainMs) * 1_000_000n;
    while (pendingTasks.size > 0 && currentEpochNs() < drainDeadlineNs) {
      waitPollerOne(poller, pollBuffer, 0);
      await sleepImmediate();
      if (sendFailure) throw sendFailure;
    }
    if (pendingTasks.size > 0) {
      console.error(
        '[perf-multi-relay] shutdown drain expired '
        + `window_ms=${drainMs} pending_replies=${pendingTasks.size}`
      );
      console.error(
        '[perf-multi-relay] reply abandoned after shutdown drain; '
        + 'socket close will terminate its admission stage'
      );
    }
  } finally {
    rl?.close();
    received.close();
    pollBuffer?.close();
    poller.close();
    router.close();
    ctx.close();
  }
}

module.exports = {
  resolveRoutedPattern,
  runRoutedSendSendRounds,
  runRoutedPacedRounds,
  runRoutedSendSendClient,
  runRoutedSendSendServer,
  relayShutdownDrainMs,
  sendServerReply,
  trackPendingReplyTask
};
