// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  HEADER_SIZE,
  copyMetricHeader,
  createMetricCollector,
  createPayload,
  createRunId,
  decodeMetricHeader,
  currentEpochNs,
  sleepImmediate,
  stampPayload
} = require('../common/perf_metrics');
const { configureTlsClient, configureTlsServer } = require('../common/perf_tls');
const {
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_DRAIN_FENCE,
  PHASE_DRAIN_LIMIT_NS,
  PHASE_LATENCY,
  sendDrainTimeoutMs,
  pollTimeoutUntil,
  MAX_PACED_WAIT_MS,
  SenderRotation,
  SETTLE_NS,
  SharedSchedule,
  targetRate,
  latencySampleNs,
  pacedLatencySeconds,
  printDiagnostic,
  summarizePacedMetrics
} = require('./perf_multi_measurement');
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
  connectClients,
  waitPollerOne
} = require('./perf_multi_runtime');

// Read once per process: the runner fixes PERF_PART_COUNT before launching
// this process, and this is on the per-message recv path. A per-message
// `process.env` lookup puts harness instrumentation inside the measured path.
const MEASUREMENT_PART_COUNT = process.env.PERF_PART_COUNT === '1' ? 1 : 2;

const SERVER_ROUTING_ID = zlink.RoutingId.from(Buffer.from('SERVER', 'ascii'));
const ASYNC_PROGRESS_BATCH = MAX_BURST_PER_SENDER;
// Echo clients keep their sockets open until every admitted record has been
// received. This count is observed only during teardown; it never gates sends
// in the active window.
class EchoReplyDrain {
  pending = 0;
  private replies: number[];

  constructor(count) {
    this.replies = new Array(count).fill(0);
  }

  // Count before awaiting admission because receive dispatch can precede the
  // Promise continuation even though Core has already admitted the record.
  submitted(index) {
    this.replies[index] += 1;
    this.pending += 1;
  }

  received(index) {
    if (!this.replies[index]) throw new Error('echo reply without a matching submission');
    this.replies[index] -= 1;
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
  sendDrainStopNs = null,
  sendDrainNs = 0n,
  replyDrain = null,
  submit = sendPayload,
  drainReplies = async (_timeoutMs = 0, _submitDue = null, _deadlineNs = null, _phase = PHASE_ACTIVE) => {},
  yieldTurn = sleepImmediate,
  nowNs = currentEpochNs
}) {
  let seq = 1n;
  const senders = new SenderRotation(null, activeStopNs, sockets.length, nowNs);
  const send = (index, phase) => {
    stampPayload(payloads[index], { phase, runId, msgSize, seq: seq++ });
    const submission = submit(sockets[index], routerClient, measurementRecords[index]);
    replyDrain?.submitted(index);
    return submission;
  };
  while (nowNs() < activeStopNs) {
    const submitted = senders.submitDue(send);
    if (nowNs() >= activeStopNs) break;
    await drainReplies(senders.waitMs(submitted));
    await yieldTurn();
  }
  const deadline = sendDrainStopNs ?? (nowNs() + sendDrainNs);
  const drain = async (rotation, phase) => {
    while (rotation.blockedCount || replyDrain?.pending) {
      rotation.checkFailure();
      const waitMs = pollTimeoutUntil(deadline, MAX_PACED_WAIT_MS, nowNs());
      if (!waitMs) throw new Error(`multi routed echo drain timed out (phase=${phase})`);
      await drainReplies(waitMs, null, deadline, phase);
      await yieldTurn();
    }
    rotation.checkFailure();
  };
  await drain(senders, PHASE_ACTIVE);
  const active = { sent: seq - 1n, accepted: senders.acceptedCount };

  if (replyDrain) {
    // One sweep submits one fence per socket through the existing admission path.
    const fences = new SenderRotation(null, deadline, sockets.length, nowNs);
    fences.submitDue((index) => send(index, PHASE_DRAIN_FENCE), 1);
    await drain(fences, PHASE_DRAIN_FENCE);
    if (nowNs() >= deadline) throw new Error(`multi routed echo drain timed out (phase=${PHASE_DRAIN_FENCE})`);
  }
  return active;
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
  sendDrainNs = BigInt(sendDrainTimeoutMs()) * 1_000_000n,
  replyDrain,
  drainReplies,
  nowNs = currentEpochNs
}) {
  const phaseStopNs = schedule.epochNs + SETTLE_NS + latencyDurationNs;
  const senders = new SenderRotation(schedule, phaseStopNs, sockets.length, nowNs);
  let seq = 1n;
  const submit = (index, phase, sentTsNs) => {
    stampPayload(payloads[index], { phase, runId, msgSize, seq, sentTsNs });
    seq += 1n;
    const submission = sendPayload(sockets[index], routerClient, measurementRecords[index]);
    if (submission.result === zlink.SubmitResult.Ok
        || submission.result === zlink.SubmitResult.Backpressured) {
      replyDrain.submitted(index);
    }
    return submission;
  };
  const submitDue = () => senders.submitDue(submit);

  while (nowNs() < phaseStopNs) {
    const submitted = submitDue();
    const waitMs = senders.waitMs(submitted);
    await drainReplies(waitMs, submitDue, phaseStopNs);
    if (senders.blockedCount > 0) await sleepImmediate();
  }

  const drainStopNs = nowNs() + sendDrainNs;
  while ((replyDrain.pending > 0 || senders.blockedCount > 0) && nowNs() < drainStopNs) {
    senders.checkFailure();
    await drainReplies(pollTimeoutUntil(drainStopNs, MAX_PACED_WAIT_MS, nowNs()), null, drainStopNs);
    await sleepImmediate();
  }
  senders.checkFailure();
  return replyDrain.pending === 0 && senders.blockedCount === 0;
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

    await connectClients(sockets, options.endpoint);
    for (let i = 0; i < sockets.length; i += 1) {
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
    const collector = createMetricCollector({
      suite: 'multi',
      runId,
      msgSize: options.msgSize,
      roundTrip: true
    });
    const replyDrain = new EchoReplyDrain(sockets.length);
    let activeReceived = 0;
    let pacedReceived = 0;
    let sampleStartNs = 0n;
    let sampleStopNs = 0n;
    let repliesSinceSubmit = 0;
    const headerBytes = Buffer.alloc(HEADER_SIZE);
    const drainReadyReplies = async (
      timeoutMs = 0, submitDue = null, deadlineNs = null,
      phase = sampleStartNs ? PHASE_LATENCY : PHASE_ACTIVE
    ) => {
      const readyCount = poller.wait(pollBuffer, timeoutMs);
      for (let offset = 0; offset < readyCount; offset += 1) {
        const index = pollBuffer.slot(offset);
        if (!Number.isInteger(index) || index < 0 || index >= sockets.length) {
          continue;
        }
        if ((pollBuffer.revents(offset) & POLLIN) === 0) continue;
        while (recvNoWaitInto(sockets[index], replies[index])) {
          const payload = measurementPayload(replies[index].parts);
          if (!payload) throw new Error('invalid multipart echo reply');
          const header = decodeMetricHeader(copyMetricHeader(payload, headerBytes, options.msgSize));
          if (header && header.runId === runId
              && header.msgSize === options.msgSize && header.phase === phase) {
            replyDrain.received(index);
            if (phase === PHASE_ACTIVE) {
              if (currentEpochNs() < activeStopNs) activeReceived += 1;
            } else if (phase === PHASE_LATENCY) {
              const now = currentEpochNs();
              if (now >= sampleStartNs && now < sampleStopNs) pacedReceived += 1;
              const sampleNs = latencySampleNs(header, now, sampleStartNs, sampleStopNs);
              if (sampleNs !== null) {
                collector.recordLatencyNs(Number(sampleNs));
              }
            }
          }

          if (++repliesSinceSubmit === ASYNC_PROGRESS_BATCH) {
            repliesSinceSubmit = 0;
            if (deadlineNs !== null && currentEpochNs() >= deadlineNs) return;
            submitDue?.();
          }
        }
      }
    };
    // C echo client (perf_multi_client_helpers.hpp): the paced teardown window is
    // max(PERF_MULTI_SEND_DRAIN_TIMEOUT_MS, 3 s per active second) because
    // small messages can fill every per-client Core queue.
    const sendDrainNs = BigInt(Math.max(sendDrainTimeoutMs(),
      Math.max(1, Math.floor(options.duration)) * 3000)) * 1_000_000n;
    const activeStopNs = currentEpochNs() + BigInt(Math.floor(options.duration * 1e9));
    const active = await runRoutedSendSendRounds({
      sockets,
      payloads,
      measurementRecords,
      routerClient,
      msgSize: options.msgSize,
      runId,
      activeStopNs,
      sendDrainStopNs: activeStopNs + PHASE_DRAIN_LIMIT_NS,
      replyDrain,
      drainReplies: drainReadyReplies
    });

    if (activeReceived <= 0 || !active.accepted) throw new Error('routed echo received no active replies');
    const latencySeconds = pacedLatencySeconds(options.duration);
    const schedule = new SharedSchedule(currentEpochNs(), targetRate(activeReceived, options.duration));
    const latencyDurationNs = BigInt(Math.floor(latencySeconds * 1_000_000_000));
    repliesSinceSubmit = 0;
    sampleStartNs = schedule.epochNs + SETTLE_NS;
    sampleStopNs = sampleStartNs + latencyDurationNs;
    const drained = await runRoutedPacedRounds({
      sockets,
      payloads,
      measurementRecords,
      routerClient,
      msgSize: options.msgSize,
      runId,
      schedule,
      latencyDurationNs,
      sendDrainNs,
      replyDrain,
      drainReplies: drainReadyReplies
    });

    const result = await collector.finish();
    printDiagnostic({
      pattern, options, activeSends: active.accepted, activeReceived, schedule,
      pacedReceived, latencySeconds
    });
    for (const metricLine of summarizePacedMetrics(pattern, options, result, activeReceived, drained)) {
      console.log(metricLine);
    }
    // No CLIENT_DONE here: the C send/send echo client emits none
    // (PERF_POLICY.md:469-471, D-2). The runner observes client exit.
  } finally {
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

    while (!stopController.signal.aborted) {
      const ready = waitPollerOne(poller, pollBuffer, 100);
      if (ready && pollEventHas(ready, POLLIN)) {
        while (!stopController.signal.aborted && router.recv(received, zlink.RecvFlags.DontWait)) {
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
          const submission = submitServerReply(received);
          if (submission?.result === zlink.SubmitResult.Backpressured) {
            const task = submission.admitted.then(() => true);
            trackPendingReplyTask(
              pendingTasks,
              task,
              (error) => { sendFailure ??= error; }
            );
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
    const drainMs = sendDrainTimeoutMs();
    poller.modify(router, pollEvents(POLLCOMPLETION));
    const drainDeadlineNs = currentEpochNs() + BigInt(drainMs) * 1_000_000n;
    while (pendingTasks.size > 0 && currentEpochNs() < drainDeadlineNs) {
      waitPollerOne(poller, pollBuffer, pollTimeoutUntil(drainDeadlineNs, MAX_PACED_WAIT_MS));
      await sleepImmediate();
      if (sendFailure) throw sendFailure;
    }
    if (pendingTasks.size > 0) {
      throw new Error(`relay shutdown drain expired after ${drainMs}ms, pending=${pendingTasks.size}`);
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
  relayShutdownDrainMs: sendDrainTimeoutMs,
  sendServerReply,
  trackPendingReplyTask
};
