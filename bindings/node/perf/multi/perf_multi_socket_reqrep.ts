// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const { constants: { errno } } = require('node:os');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createPayload,
  createRunId,
  currentEpochNs,
  decodeMetricHeader,
  sleepImmediate,
  stampPayload
} = require('../common/perf_metrics');
const { configureTlsClient, configureTlsServer } = require('../common/perf_tls');
const {
  POLLIN,
  POLLCOMPLETION,
  appendMeasurement,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  pollEvents,
  waitPollerOne,
  connectClients
} = require('./perf_multi_runtime');
const {
  sendDrainTimeoutMs,
  MAX_PACED_WAIT_MS,
  SenderRotation,
  PHASE_ACTIVE,
  PHASE_DRAIN_FENCE,
  PHASE_DRAIN_LIMIT_NS,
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
    }
    await connectClients(sockets, options.endpoint);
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
    const latencyCollector = createMetricCollector({
      suite: 'multi', runId, msgSize: options.msgSize, roundTrip: true
    });
    // PERF_MULTI_REQREP_TIMEOUT_MS configures paced requests only.
    const pacedRequestTimeoutMs = Math.max(1,
      Number(process.env.PERF_MULTI_REQREP_TIMEOUT_MS ?? 200));
    const sequence = sockets.map(() => 1n);

    const drainNs = BigInt(Math.max(sendDrainTimeoutMs(), pacedRequestTimeoutMs * 4)) * 1_000_000n;
    const payloadTemplates = sockets.map(() => createPayload(options.msgSize));
    const submitCount = sockets.length;
    const blocked = new Map();
    const available = sockets.map(() => true);
    let pending = 0;
    let draining = false;
    let requestFailure = null;
    let requestTimeouts = 0;
    let activeSends = 0;
    let activeReceived = 0;
    let pacedReceived = 0;
    let sampleStartNs = 0n;
    let sampleStopNs = 0n;

    const collectReply = async (reply, phase) => {
      try {
        let parts = null;
        try {
          parts = await reply;
          const replyPayload = measurementPayload(parts);
          const data = replyPayload?.data?.() ?? null;
          const header = data && decodeMetricHeader(data);
          const matched = header?.runId === runId && header.msgSize === options.msgSize
            && header.phase === phase;
          if (phase === PHASE_DRAIN_FENCE) {
            if (!matched || data.length !== options.msgSize) throw new Error('invalid drain fence reply');
            return;
          }
          if (matched) {
            const observedNs = currentEpochNs();
            if (header.sentTsNs <= 0n || header.sentTsNs > observedNs) return;
            if (header.phase === PHASE_ACTIVE && observedNs < activeStopNs) {
              activeReceived += 1;
            } else if (sampleStartNs > 0n) {
              if (observedNs >= sampleStartNs && observedNs < sampleStopNs) pacedReceived += 1;
              const sampleNs = latencySampleNs(
                header, observedNs, sampleStartNs, sampleStopNs
              );
              if (sampleNs !== null) {
                latencyCollector.recordLatencyNs(Number(sampleNs));
              }
            }
          }
        } catch (error) {
          if (phase === PHASE_DRAIN_FENCE) throw new Error('request drain fence failed', { cause: error });
          if (error instanceof zlink.RequestError
              && error.result === zlink.RequestResult.TimedOut) {
            requestTimeouts += 1;
            return;
          }
          if (!(draining && error instanceof zlink.RequestError)) throw error;
        } finally {
          closeParts(parts);
        }
      } catch (error) {
        requestFailure ??= error;
      } finally {
        pending -= 1;
      }
    };

    const submitRequest = (index, phase, sentTsNs = undefined, timeoutMs = pacedRequestTimeoutMs) => {
      // submit copies Buffer input. A blocked slot stays unavailable until admitted.
      const payload = payloadTemplates[index];
      stampPayload(payload, { phase, runId, msgSize: options.msgSize, seq: sequence[index]++, sentTsNs });
      const operation = routerClient
        ? sockets[index].request(serverRoutingId)
        : sockets[index].request();
      const submission = appendMeasurement(operation, payload).timeout(timeoutMs).submit();
      if (submission.result !== zlink.SubmitResult.Ok
          && submission.result !== zlink.SubmitResult.Backpressured) {
        throw new Error(`request send rejected: ${submission.result}`);
      }
      pending += 1;
      void collectReply(submission.reply, phase);
      return submission;
    };

    const activeRequestTimeoutMs = Number(PHASE_DRAIN_LIMIT_NS / 1_000_000n);
    const activeStopNs = currentEpochNs() + BigInt(Math.floor(options.duration * 1e9));
    while (currentEpochNs() < activeStopNs && !requestFailure) {
      let submitted = false;
      for (let index = 0; index < submitCount; ++index) {
        if (!available[index]) continue;
        const submission = submitRequest(index, PHASE_ACTIVE, undefined, activeRequestTimeoutMs);
        if (submission.result === zlink.SubmitResult.Backpressured) {
          available[index] = false;
          const admission = submission.admitted.then(
            () => { available[index] = true; if (currentEpochNs() < activeStopNs) activeSends += 1; },
            (error) => { requestFailure = error; }
          ).finally(() => blocked.delete(index));
          blocked.set(index, admission);
        } else {
          submitted = true;
          if (currentEpochNs() < activeStopNs) activeSends += 1;
        }
      }
      if (requestFailure) throw requestFailure;
      // Match the C multi REQREP turn: after one bounded socket sweep, drain
      // the single completion-only poller once and let Promise continuations
      // run. A fully backpressured sweep may wait for the Core signal; a sweep
      // that submitted work only probes readiness.
      const waitMs = !submitted
        ? pollTimeoutUntil(activeStopNs, MAX_PACED_WAIT_MS)
        : 0;
      waitPollerOne(completionPoller, completionEvents, waitMs);
      await sleepImmediate();
    }
    draining = true;
    const drainStopNs = activeStopNs + PHASE_DRAIN_LIMIT_NS;
    const drainActiveCompletions = async () => {
      while ((pending > 0 || blocked.size > 0)
             && currentEpochNs() < drainStopNs && !requestFailure) {
        waitPollerOne(
          completionPoller, completionEvents, pollTimeoutUntil(drainStopNs, MAX_PACED_WAIT_MS)
        );
        await sleepImmediate();
      }
      if (requestFailure) throw requestFailure;
      if (pending > 0 || blocked.size > 0 || currentEpochNs() >= drainStopNs) {
        throw new Error('request active drain timed out');
      }
    };
    await drainActiveCompletions();
    for (let index = 0; index < submitCount; ++index) {
      const remainingMs = pollTimeoutUntil(drainStopNs, Number(PHASE_DRAIN_LIMIT_NS / 1_000_000n));
      if (!remainingMs) throw new Error('request drain fence timed out');
      submitRequest(index, PHASE_DRAIN_FENCE, undefined, remainingMs);
    }
    await drainActiveCompletions();

    if (activeReceived <= 0 || !activeSends) {
      throw new Error(`request/reply received no active replies (request_timeouts=${requestTimeouts})`);
    }
    sequence.fill(1n);
    const latencySeconds = pacedLatencySeconds(options.duration);
    const schedule = new SharedSchedule(
      currentEpochNs(), targetRate(activeReceived, options.duration)
    );
    sampleStartNs = schedule.epochNs + SETTLE_NS;
    const pacedStopNs = sampleStartNs + BigInt(Math.floor(latencySeconds * 1_000_000_000));
    sampleStopNs = pacedStopNs;
    const senders = new SenderRotation(schedule, pacedStopNs, sockets.length);
    draining = false;
    while (currentEpochNs() < pacedStopNs && !requestFailure) {
      // Use the same turn budget as in the active sweep, with one request per sender.
      const submitted = senders.submitDue(submitRequest, 1, submitCount);
      const pacedWaitMs = senders.waitMs(submitted);
      waitPollerOne(completionPoller, completionEvents, pacedWaitMs);
      await sleepImmediate();
    }

    draining = true;
    const pacedDrainStopNs = currentEpochNs() + drainNs;
    while ((pending > 0 || senders.blockedCount > 0)
           && currentEpochNs() < pacedDrainStopNs && !requestFailure) {
      senders.checkFailure();
      waitPollerOne(completionPoller, completionEvents, pollTimeoutUntil(pacedDrainStopNs, MAX_PACED_WAIT_MS));
      await sleepImmediate();
    }
    senders.checkFailure();
    if (requestFailure) throw requestFailure;
    const drained = pending === 0 && senders.blockedCount === 0;

    const latencyResult = await latencyCollector.finish();
    printDiagnostic({
      pattern, options, activeSends, activeReceived, schedule, pacedReceived, latencySeconds,
      requestTimeouts
    });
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

// submit() consumes the parts on success and throws SubmitError on rejection.
// Only the replier has no managed WRITABLE token.
function tryReply(request) {
  let reply = request.reply();
  for (const part of request.parts) reply = reply.message(part);
  try {
    reply.submit();
    return true;
  } catch (error) {
    if (error instanceof zlink.SubmitError && error.result === zlink.SubmitResult.Backpressured
        && (error.nativeErrno === errno.EAGAIN || error.nativeErrno === errno.EWOULDBLOCK)) {
      return false;
    }
    throw error;
  }
}

async function runSocketReqRepServer(options, pattern, routerClient) {
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', pattern);
  const router = zlink.createRouterSocket(ctx);
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  const pending = [];
  const byRoute = new Map();
  let request = new zlink.Received();
  let rl;
  let stopped = false;
  try {
    applySocketPolicy(router);
    configureTlsServer(router, options.transport);
    if (routerClient) router.setRoutingId(zlink.RoutingId.from(Buffer.from('SERVER', 'ascii')));
    router.bind(options.endpoint);
    ctx.recalculateAutoHwm();
    emitMultiSocketHwmDetail(router, 'endpoint', options.transport, options.msgSize);
    const read = pollEvents(POLLIN);
    const write = zlink.PollEventFlag.PollOut;
    poller.add(router, read, 0);
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    rl.on('line', line => { if (line === 'STOP' || line === 'QUIT') stopped = true; });
    console.log(`READY,${options.endpoint}`);
    while (!stopped) {
      const ready = waitPollerOne(poller, events, 100);
      await sleepImmediate();
      if (stopped || !ready) continue;
      if (ready.revents & POLLIN) {
        while (router.recv(request, zlink.RecvFlags.DontWait)) {
          if (!request.routingId?.size || !request.replyToken || !measurementPayload(request.parts)) {
            throw new Error('invalid request route, token or multipart payload');
          }
          const route = pending.length ? request.routingId.toHex() : null;
          if (!byRoute.has(route) && tryReply(request)) continue;
          const key = route ?? request.routingId.toHex();
          byRoute.set(key, (byRoute.get(key) ?? 0) + 1);
          pending.push({ request, key });
          request = new zlink.Received();
          if (pending.length === 1) poller.modify(router, [...read, write]);
        }
      }
      if ((ready.revents & write) && pending.length) {
        const front = pending[0];
        const accepted = tryReply(front.request);
        pending.shift();
        if (!accepted) {
          pending.push(front);
          continue;
        }
        front.request.close();
        const left = byRoute.get(front.key) - 1;
        if (left) byRoute.set(front.key, left);
        else byRoute.delete(front.key);
        if (!pending.length) poller.modify(router, read);
      }
    }
  } finally {
    for (const entry of pending) entry.request.close();
    request.close();
    rl?.close();
    events.close();
    poller.close();
    router.close();
    ctx.close();
  }
}

module.exports = { runSocketReqRepClient, runSocketReqRepServer };
