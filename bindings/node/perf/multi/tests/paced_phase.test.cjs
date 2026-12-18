'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { EventEmitter } = require('node:events');
const { constants } = require('node:os');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const { runInThisContext } = require('node:vm');
const { promiseHooks } = require('node:v8');
const metrics = require('../../../dist-tools/perf/common/perf_metrics');
const {
  targetRate,
  SharedSchedule,
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  latencySampleNs,
  summarizePacedMetrics
} = require('../../../dist-tools/perf/multi/perf_multi_measurement');
const { forwardMultiPhase } = require('../../../dist-tools/perf/multi/perf_multi_orchestrator');

function loadRunner(path, mocks, invoke, console = globalThis.console) {
  const filename = require.resolve(path);
  const localRequire = createRequire(filename);
  const run = runInThisContext(
    `(require, module, exports, console) => {${readFileSync(filename, 'utf8')}
return ${invoke};}`,
    { filename }
  );
  const module = { exports: {} };
  return run((name) => mocks[name] ?? localRequire(name), module, module.exports, console);
}

test('multi paced policy matches the C target rate and shared epoch schedule', () => {
  assert.equal(targetRate(800, 10), 64);
  assert.equal(MAX_BURST_PER_SENDER, 64);
  const schedule = new SharedSchedule(1_000_000_000n, 64);
  assert.equal(schedule.nextNs(), 1_000_000_000n);
  schedule.accepted(1_001_000_001n);
  assert.equal(schedule.lateCount, 1);
  assert.equal(schedule.nextNs(), 1_015_625_000n);
  assert.equal(schedule.waitMs(1_014_625_001n, 2_000_000_000n), 0);
  assert.equal(schedule.waitMs(1_014_625_000n, 2_000_000_000n), 1);
  assert.equal(schedule.waitMs(1_000_000_000n, 1_003_900_000n), 3);
  assert.equal(new SharedSchedule(2_000_000_000n, 64).waitMs(1_000_000_000n, 3_000_000_000n), 50);
});

test('routed echo samples latency only from the paced phase', () => {
  const sampleStartNs = 1_500_000_000n;
  const sampleStopNs = 2_500_000_000n;
  assert.equal(latencySampleNs({ phase: 1, sentTsNs: sampleStartNs }, 1_600_000_000n,
    sampleStartNs, sampleStopNs), null);
  assert.equal(latencySampleNs({ phase: 0, sentTsNs: sampleStartNs }, 1_600_000_000n,
    sampleStartNs, sampleStopNs), null);
  assert.equal(latencySampleNs({ phase: 3, sentTsNs: sampleStartNs }, 1_600_000_000n,
    sampleStartNs, sampleStopNs), 100_000_000n);
  assert.equal(latencySampleNs({ phase: 3, sentTsNs: 2_500_000_000n }, 2_600_000_000n,
    sampleStartNs, sampleStopNs), null);
});

test('empty multi latency preserves throughput and differs from a measured zero', () => {
  const options = { transport: 'tcp', msgSize: 64, duration: 2 };
  const empty = { latenciesNs: [], latencyMeanNs: null };
  const zero = { latenciesNs: [0], latencyMeanNs: 0 };
  for (const pattern of ['PUBSUB', 'DEALER_DEALER', 'DEALER_ROUTER_REQREP', 'ROUTER_ROUTER_REQREP',
    'DEALER_ROUTER_SENDSEND', 'ROUTER_ROUTER_SENDSEND']) {
    const lines = summarizePacedMetrics(pattern, options, empty, 800, true);
    const measured = summarizePacedMetrics(pattern, options, zero, 800, true);
    assert.deepEqual(lines.slice(0, 2), measured.slice(0, 2));
    assert.deepEqual(lines.slice(2), ['latency', 'latency_p95', 'latency_p99'].map(
      metric => `RESULT,current,${pattern},tcp,64,${metric},invalid:no_latency_samples`
    ));
    assert.ok(measured[2].endsWith(',latency,0.000000'));
  }
});

test('only PUBSUB preserves active metrics after a paced drain timeout', () => {
  const options = { transport: 'tcp', msgSize: 64, duration: 2 };
  const result = { latenciesNs: [1_000_000, 2_000_000], latencyMeanNs: 1_500_000 };
  for (const pattern of ['DEALER_DEALER', 'DEALER_ROUTER_REQREP', 'ROUTER_ROUTER_REQREP',
    'DEALER_ROUTER_SENDSEND', 'ROUTER_ROUTER_SENDSEND']) {
    const completed = summarizePacedMetrics(pattern, options, result, 800, true);
    assert.equal(completed[0], `RESULT,current,${pattern},tcp,64,throughput,400.000`);
    assert.throws(() => summarizePacedMetrics(pattern, options, result, 800, false),
      /paced drain timed out/);
  }
  const completed = summarizePacedMetrics('PUBSUB', options, result, 800, true);
  const timedOut = summarizePacedMetrics('PUBSUB', options, result, 800, false);
  assert.deepEqual(timedOut.slice(0, 2), completed.slice(0, 2));
  assert.equal(timedOut.length, 5);
  assert.ok(timedOut.slice(2).every(line => line.endsWith(',invalid:paced_drain_timeout')));
});

test('DEALER_DEALER keeps its sender open through PHASE_COMPLETE', { timeout: 2_000 }, async () => {
  const { STOP_TOKEN_BYTES } = require('../../../dist-tools/perf/perf_stop_token');
  const commands = new EventEmitter();
  commands.close = () => {};
  const events = [];
  let afterPacedStop;
  const pacedStop = new Promise((resolve) => { afterPacedStop = resolve; });
  let done = false;
  let stopCount = 0;
  let lastPhase;
  let clock = 0n;
  const ok = { result: 0 };
  const mock = {
    'node:readline': { createInterface: () => commands },
    '@zlink-systems/zlink': {
      SubmitResult: { Ok: 0, Backpressured: 1 },
      createContext: () => ({ recalculateAutoHwm() {}, close() {} }),
      createDealerSocket: () => ({
        options: {},
        send() {
          return {
            message(bytes) { assert.deepEqual(bytes, STOP_TOKEN_BYTES); return this; },
            submit_sync() {
              events.push(['stop', lastPhase]);
              if (++stopCount === 1) forwardMultiPhase('PHASE_DRAINED,64,800', 'server', args, null, client);
              else afterPacedStop();
            }
          };
        },
        close: () => events.push('close')
      }),
      createPoller: () => ({ add() {}, close() {} }),
      createPollEvents: () => ({ close() {} })
    },
    '../common/perf_tls': { configureTlsClient() {} },
    '../common/perf_metrics': {
      currentEpochNs: () => { clock += 150_000_000n; return clock; },
      createRunId: () => 1,
      createPayload: () => Buffer.alloc(64),
      sleepImmediate: async () => {},
      stampPayload(_payload, { phase }) { lastPhase = phase; }
    },
    './perf_multi_common': {
      parseMultiArgs: () => ({ clients: 1, msgSize: 64, duration: 1, transport: 'tcp' })
    },
    './perf_multi_runtime': {
      applyContextPolicy() {},
      applySocketPolicy() {},
      emitMultiSocketHwmDetail() {},
      measurementParts: (payload) => [payload],
      pollEvents() {},
      sendRouted() { return ok; },
      sendStopTokenOnce: require('../../../dist-tools/perf/multi/perf_multi_runtime').sendStopTokenOnce,
      connectClients: async () => {},
      waitPoller() {}
    }
  };
  const args = { pattern: 'DEALER_DEALER', msgSize: 64 };
  const client = { stdin: { write: (line) => commands.emit('line', line.trim()) } };
  const task = loadRunner(
    '../../../dist-tools/perf/multi/perf_multi_dealer_dealer_client', mock, 'main()', {
      log(line) {
        if (line === 'CLIENT_READY,64') setImmediate(() => commands.emit('line', 'START,64'));
        if (line === 'CLIENT_DONE,64') done = true;
      }
    }
  );
  await Promise.race([pacedStop, task]);
  await new Promise(setImmediate);
  try {
    assert.deepEqual(events, [['stop', PHASE_ACTIVE], ['stop', PHASE_LATENCY]]);
    assert.equal(done, false);
  } finally {
    forwardMultiPhase('PHASE_COMPLETE,64,640', 'server', args, null, client);
    await task;
  }
  assert.equal(done, true);
  assert.deepEqual(events, [['stop', PHASE_ACTIVE], ['stop', PHASE_LATENCY], 'close']);
});

test('SENDSEND batches due sends and advances past a backpressured sender', async () => {
  const zlink = require('@zlink-systems/zlink');
  const { createPayload } = metrics;
  const { runRoutedPacedRounds } = require('../../../dist-tools/perf/multi/perf_multi_routed_sendsend');
  const epoch = 1_000_000_000n;
  let now = epoch + 10_000_000n;
  const events = [];
  let release;
  const admitted = new Promise((resolve) => { release = resolve; });
  const sockets = [0, 1].map((index) => ({
    send: () => ({
      message() { return this; },
      submit() {
        events.push(index);
        return index === 0
          ? { result: zlink.SubmitResult.Backpressured, admitted }
          : { result: zlink.SubmitResult.Ok };
      }
    })
  }));
  const payloads = sockets.map(() => createPayload(64));
  const replyDrain = {
    pending: 0,
    submitted() { this.pending += 1; }
  };
  await runRoutedPacedRounds({
    sockets,
    payloads,
    measurementRecords: payloads.map((payload) => [payload]),
    routerClient: false,
    msgSize: 64,
    runId: 1,
    schedule: new SharedSchedule(epoch, 1000),
    latencyDurationNs: 1_000_000_000n,
    replyDrain,
    nowNs: () => now,
    drainReplies: async () => {
      events.push('poll');
      release();
      now = epoch + 1_500_000_000n;
      replyDrain.pending = 0;
    }
  });
  assert.deepEqual(events.slice(0, 3), [0, 1, 1]);
});

test('SENDSEND polls once after send progress and sleeps while admission is blocked', async () => {
  const { SubmitResult } = require('@zlink-systems/zlink');
  const { runRoutedPacedRounds } = require('../../../dist-tools/perf/multi/perf_multi_routed_sendsend');
  const epoch = 1_000_000_000n;
  const nsPerMs = 1_000_000n;
  const admissionAt = epoch + 1_500n * nsPerMs;
  const waits = [];
  let now = epoch + 10n * nsPerMs;
  let submitted = 0;
  let admit;
  const admitted = new Promise((resolve) => { admit = resolve; });
  const payload = metrics.createPayload(64);
  const socket = {
    send: () => ({
      message() { return this; },
      submit() {
        return ++submitted === 1
          ? { result: SubmitResult.Ok }
          : { result: SubmitResult.Backpressured, admitted };
      }
    })
  };
  const replyDrain = { pending: 0, submitted() { this.pending += 1; } };
  const drained = await runRoutedPacedRounds({
    sockets: [socket],
    payloads: [payload],
    measurementRecords: [[payload]],
    routerClient: false,
    msgSize: 64,
    runId: 1,
    schedule: new SharedSchedule(epoch, 1000),
    latencyDurationNs: 1_000n * nsPerMs,
    replyDrain,
    nowNs: () => now,
    async drainReplies(waitMs) {
      waits.push(waitMs);
      now += BigInt(waitMs || 1) * nsPerMs;
      if (now >= admissionAt) {
        now = admissionAt;
        replyDrain.pending = 0;
        admit();
      }
    }
  });
  assert.equal(drained, true);
  assert.equal(submitted, 2);
  assert.equal(waits[0], 0, 'service replies once after a successful submission');
  assert.ok(waits.length < 40, 'a stalled sender must not spin');
  assert.ok(waits.slice(1).every((waitMs) => waitMs > 0));
});

test('SENDSEND submits due sends in the receive turn after 64 paced replies', async () => {
  await checkSendSendTurns(false);
});

test('SENDSEND fences the echo connection after the server pauses active receives', async () => {
  await checkSendSendTurns(true);
});

test('SENDSEND fails the cell if the fence echo never arrives', async () => {
  await checkSendSendTurns(false, true);
});

async function checkSendSendTurns(delayReceive, dropFence = false) {
  const options = { clients: 1, msgSize: 64, duration: 0.01, transport: 'tcp' };
  const replies = [];
  let now = 1_000_000_000n;
  let activeReplies = 0;
  let pacedReplies = 0;
  const sendsAtBoundary = [];
  let pacedPolls = 0;
  let lastPhase = PHASE_ACTIVE;
  let fenceSends = 0;
  let fenceReplies = 0;
  let fencedAtFirstPaced;
  let lateActive = 0;
  const stop = new Error('paced receive turn observed');
  const mock = {
    '@zlink-systems/zlink': {
      SubmitResult: { Ok: 0, Backpressured: 1 },
      RoutingId: class { static from() {} },
      Received: class { close() {} },
      createContext: () => ({ recalculateAutoHwm() {}, close() {} }),
      createDealerSocket: () => ({ setRoutingId() {}, close() {} }),
      createPollEvents: () => ({ slot: () => 0, revents: () => 1, close() {} }),
      createPoller: () => ({
        add() {},
        close() {},
        wait(_events, waitMs) {
          if (lastPhase === PHASE_ACTIVE) {
            if (delayReceive && activeReplies === 63) now += BigInt(waitMs) * 1_000_000n;
            return 1;
          }
          if (lastPhase === 4) {
            if (!dropFence) return 1;
            now += BigInt(waitMs) * 1_000_000n;
            return 0;
          }
          if (++pacedPolls === 1) now += 30_000_000n;
          return replies.length >= 65 ? 1 : 0;
        }
      })
    },
    '../common/perf_tls': { configureTlsClient() {} },
    '../common/perf_metrics': {
      ...metrics,
      currentEpochNs: () => now,
      createMetricCollector: () => ({ recordLatencyNs() {} }),
      stampPayload(payload, header) {
        lastPhase = header.phase;
        metrics.stampPayload(payload, { ...header, sentTsNs: now });
      },
      async sleepImmediate() {
        if (activeReplies === (delayReceive ? 63 : 64) && now < 1_010_000_000n) {
          now = 1_010_000_000n;
        }
      }
    },
    './perf_multi_runtime': {
      POLLIN: 1,
      applyContextPolicy() {},
      applySocketPolicy() {},
      emitMultiSocketHwmDetail() {},
      measurementParts: (payload) => [payload],
      measurementPayload: (parts) => parts[0],
      pollEvents() {},
      pollEventHas: () => true,
      connectClients: async () => {},
      sendRouted(_socket, [payload]) {
        const { phase } = metrics.decodeMetricHeader(payload);
        if (phase === 4) fenceSends += 1;
        if (phase === PHASE_LATENCY) fencedAtFirstPaced ??= fenceReplies;
        if (pacedReplies > 0) sendsAtBoundary.push(pacedReplies);
        if (phase !== 4 || !dropFence) replies.push(Buffer.from(payload));
        return { result: 0 };
      },
      recvNoWaitInto(_socket, received) {
        if (replies.length === 0) return false;
        const payload = replies[0];
        const { phase } = metrics.decodeMetricHeader(payload);
        if (phase === PHASE_ACTIVE) {
          if (delayReceive && activeReplies === 63 && now < 1_910_000_000n) return false;
          activeReplies += 1;
          if (fencedAtFirstPaced !== undefined) lateActive += 1;
        } else if (phase === 4) {
          fenceReplies += 1;
        } else if (++pacedReplies === 65) {
          throw stop;
        }
        replies.shift();
        received.parts = [{ size: () => payload.length, copyTo: (target, start, offset, length) => payload.copy(target, offset, start, start + length) }];
        return true;
      }
    }
  };
  await assert.rejects(loadRunner(
    '../../../dist-tools/perf/multi/perf_multi_routed_sendsend',
    mock,
    `runRoutedSendSendClient({
      options: ${JSON.stringify(options)}, pattern: 'DEALER_ROUTER_SENDSEND', routerClient: false
    })`
  ), dropFence ? /echo drain timed out \(phase=4\)/ : (error) => error === stop);
  if (dropFence) {
    assert.equal(fenceSends, 1);
    assert.equal(fencedAtFirstPaced, undefined);
    return;
  }
  assert.ok(sendsAtBoundary.length > 0);
  assert.deepEqual([...new Set(sendsAtBoundary)], [64]);
  if (delayReceive) {
    assert.equal(activeReplies, 64);
    assert.equal(lateActive, 0);
    assert.equal(fencedAtFirstPaced, 1, 'the fence echo must arrive before paced admission');
    assert.equal(fenceSends, 1);
  }
}

test('REQREP shares its paced schedule, polls blocked senders and counts timeouts',
  { timeout: 2_000 }, () => checkReqRepTurns('tcp', 64, 2));

test('REQREP fences each connection after a timed-out active request reaches the server',
  { timeout: 2_000 }, () => checkReqRepTurns('tcp', 64, 2, true));

test('REQREP visits every sender in each active and paced WebSocket turn',
  { timeout: 2_000 }, async () => {
    await checkReqRepTurns('ws', 32768, 2);
    await checkReqRepTurns('wss', 65536, 2);
  });

test('REQREP completes an active request after a 300 ms receive delay',
  { timeout: 2_000 }, () => checkReqRepTurns('tcp', 64, 2, true, true));

test('REQREP reports an error from closing an active reply',
  { timeout: 2_000 }, () => checkReqRepTurns('tcp', 64, 2, false, false, new Error('close failed')));

async function checkReqRepTurns(
  transport, msgSize, turnLimit, delayReceive = false, phaseTimeouts = false, closeError
) {
    const zlink = require('@zlink-systems/zlink');
    const options = { clients: 2, msgSize, duration: 0.1, transport };
    const output = [];
    const pacedSends = [];
    const pacedWaits = [];
    const sendsPerPoll = [];
    const admissions = [];
    const samples = [];
    let now = 1_000_000_000n;
    const activeSendsPerPoll = [];
    let activeSends = [];
    let timedOutOnce = false;
    let socketIndex = 0;
    let firstUnpolledSend = 0;
    let delayedActive;
    let delayedActiveSucceeded = false;
    let lateActive = 0;
    let pacedAcceptedOnDelayedSocket = false;
    const fenceReplies = [];
    const fenced = [];
    let activePromises = 0;
    let stopCounting;

    function submit(index, payload, timeoutMs) {
      const header = metrics.decodeMetricHeader(payload);
      const reply = () => [{
        size: () => payload.length,
        copyTo: (target, start, offset, length) => payload.copy(target, offset, start, start + length),
        close() { if (closeError) throw closeError; }
      }];
      if (header.phase === PHASE_ACTIVE) {
        if (!stopCounting) {
          stopCounting = promiseHooks.onInit(() => { activePromises += 1; });
        }
        activeSends.push(index);
        if (delayReceive && index === 0) {
          return {
            result: zlink.SubmitResult.Ok,
            reply: new Promise((resolve, reject) => {
              delayedActive = {
                timeoutAt: now + (phaseTimeouts ? BigInt(timeoutMs) : 200n) * 1_000_000n,
                receiveAt: now + (phaseTimeouts ? 300_000_000n : 900_000_000n),
                succeed: () => { delayedActiveSucceeded = true; resolve(reply()); },
                timeout: () => reject(new zlink.RequestError(zlink.RequestResult.TimedOut))
              };
            })
          };
        }
        return { result: zlink.SubmitResult.Ok, reply: Promise.resolve(reply()) };
      }
      if (header.phase === 4) {
        const echo = () => { fenced.push(index); return reply(); };
        return {
          result: zlink.SubmitResult.Ok,
          reply: delayReceive && index === 0 && delayedActive
            ? new Promise((resolve) => fenceReplies.push(() => resolve(echo())))
            : Promise.resolve(echo())
        };
      }
      assert.equal(header.phase, PHASE_LATENCY, 'echo headers use latency phase throughout settling');
      if (pacedSends.length < options.clients) assert.equal(header.seq, 1n);
      pacedSends.push([index, header.sentTsNs]);
      if (pacedSends.length <= options.clients) {
        let admit;
        const admitted = new Promise((resolve) => {
          admit = () => {
            if (index === 0) pacedAcceptedOnDelayedSocket = true;
            resolve();
          };
        });
        admissions.push(admit);
        return { result: zlink.SubmitResult.Backpressured, admitted, reply: admitted.then(reply) };
      }
      const timedOut = header.phase === PHASE_LATENCY && !timedOutOnce;
      if (phaseTimeouts && timedOut) assert.equal(timeoutMs, 200);
      if (timedOut) timedOutOnce = true;
      return {
        result: zlink.SubmitResult.Ok,
        reply: timedOut
          ? Promise.reject(new zlink.RequestError(zlink.RequestResult.TimedOut))
          : Promise.resolve(reply())
      };
    }

    const mock = {
      'node:readline': {
        createInterface: () => ({ async *[Symbol.asyncIterator]() { yield 'STOP'; }, close() {} })
      },
      '@zlink-systems/zlink': {
        ...zlink,
        RoutingId: { from() {} },
        createContext: () => ({ recalculateAutoHwm() {}, close() {} }),
        createDealerSocket() {
          const index = socketIndex++;
          return {
            setRoutingId() {},
            close() {},
            request: () => ({
              message(payload) { this.payload = payload; return this; },
              timeout(ms) { this.timeoutMs = ms; return this; },
              submit() { return submit(index, this.payload, this.timeoutMs); }
            })
          };
        },
        createPoller: () => ({ add() {}, close() {} }),
        createPollEvents: () => ({ close() {} })
      },
      '../common/perf_metrics': {
        ...metrics,
        currentEpochNs: () => now,
        stampPayload: (payload, header) =>
          metrics.stampPayload(payload, { ...header, sentTsNs: header.sentTsNs ?? now }),
        sleepImmediate: async () => { now += 1_000_000n; },
        createMetricCollector: () => ({
          recordLatencyNs: (sample) => samples.push(sample),
          finish: async () => ({ accepted: samples.length, latenciesNs: samples, latencyMeanNs: 1 })
        })
      },
      '../common/perf_tls': { configureTlsClient() {} },
      './perf_multi_runtime': {
        POLLCOMPLETION: 4,
        appendMeasurement: (operation, payload) => operation.message(payload),
        applyContextPolicy() {},
        applySocketPolicy() {},
        emitMultiSocketHwmDetail() {},
        measurementPayload(parts) {
          return parts.length === 1 ? parts[0] : null;
        },
        pollEvents() {},
        connectClients: async () => {},
        waitPoller(_poller, _events, waitMs) {
          if (activeSendsPerPoll.length * turnLimit < options.clients) {
            stopCounting?.();
            stopCounting = undefined;
            activeSendsPerPoll.push(activeSends);
            activeSends = [];
            if (activeSendsPerPoll.length * turnLimit >= options.clients) {
              queueMicrotask(() => { now += 100_000_000n; });
            }
            return;
          }
          if (delayedActive) {
            now += BigInt(waitMs) * 1_000_000n;
            if (now >= delayedActive.timeoutAt) {
              delayedActive.timeout?.();
              delayedActive.timeout = null;
            }
            if (now >= delayedActive.receiveAt) {
              lateActive += Number(pacedAcceptedOnDelayedSocket);
              delayedActive.timeout && delayedActive.succeed();
              delayedActive = undefined;
              for (const echo of fenceReplies) echo();
            }
          }
          sendsPerPoll.push(pacedSends.slice(firstUnpolledSend).map(([index]) => index));
          firstUnpolledSend = pacedSends.length;
          if (admissions.length < options.clients) return;
          pacedWaits.push(waitMs);
          if (pacedWaits.length === 1) admissions[1]();
          if (pacedWaits.length === 10) {
            admissions[0]();
            // Make several sends due on each socket before the next sweep.
            now += 150_000_000n;
          }
          now += BigInt(waitMs) * 1_000_000n;
        }
      }
    };

    const logger = { log: (line) => output.push(line) };
    mock['./perf_multi_measurement'] = loadRunner(
      '../../../dist-tools/perf/multi/perf_multi_measurement', mock, 'module.exports', logger
    );
    const oldPartCount = process.env.PERF_PART_COUNT;
    process.env.PERF_PART_COUNT = '1';
    try {
      const running = loadRunner(
        '../../../dist-tools/perf/multi/perf_multi_socket_reqrep', mock,
        `runSocketReqRepClient({
          options: ${JSON.stringify(options)}, pattern: 'DEALER_ROUTER_REQREP', routerClient: false
        })`,
        logger
      );
      if (closeError) {
        await assert.rejects(running, (error) => error === closeError);
        return;
      }
      await running;
    } finally {
      stopCounting?.();
      if (oldPartCount === undefined) delete process.env.PERF_PART_COUNT;
      else process.env.PERF_PART_COUNT = oldPartCount;
    }

    assert.deepEqual(activeSendsPerPoll, [[0, 1]]);
    // For each submit, count the reply, the async collector and its await.
    assert.equal(activePromises, 3 * options.clients, 'Promises created during active submit');
    if (delayReceive) {
      assert.ok(pacedAcceptedOnDelayedSocket, 'paced was never admitted on the delayed socket');
      assert.equal(delayedActive, undefined, 'server never received the delayed active request');
      assert.equal(lateActive, 0, 'active requests received after paced admission on the same socket');
      assert.deepEqual(fenced.sort(), [0, 1]);
      if (phaseTimeouts) {
        assert.ok(delayedActiveSucceeded, 'active request timed out before the delayed server receive');
        assert.ok(output.some((line) => line.startsWith('BENCH_DIAG,') && line.endsWith(',request_timeouts,1')));
      }
      return;
    }
    assert.ok(sendsPerPoll.some((indices) => indices.length === turnLimit));
    assert.deepEqual(sendsPerPoll.find((indices) => indices.length > 0), [0, 1],
      'the first paced turn must submit every available slot before polling');
    assert.ok(sendsPerPoll.every((indices) => indices.length <= turnLimit));
    assert.equal(pacedWaits[0], 50,
      'all blocked senders must wait on the completion poller');
    assert.ok(sendsPerPoll.every((indices) => new Set(indices).size === indices.length),
      'drain completions after at most one request per sender even when sends are overdue');
    assert.deepEqual(pacedSends.slice(0, 3).map(([index]) => index), [0, 1, 1]);
    const epoch = pacedSends[0][1];
    assert.equal(pacedSends[1][1], epoch + (turnLimit === 1 ? 1_000_000n : 0n));
    const periodNs = 62_500_000n;
    // With a one-sender turn, visiting the still-blocked sender can cost one tick.
    const clockToleranceNs = turnLimit === 1 ? 2_000_000n : 1_000_000n;
    assert.ok(pacedSends[2][1] >= epoch + periodNs && pacedSends[2][1] < epoch + periodNs + clockToleranceNs);
    assert.ok(output.some((line) => line.startsWith('BENCH_DIAG,') && line.endsWith(',request_timeouts,1')));
    assert.ok(output.some((line) => line.startsWith('RESULT,') && line.includes(',latency_p99,')
      && !line.includes('invalid')));
}

test('DEALER_DEALER shares its receive window across phases and samples only paced frames',
  { timeout: 2_000 }, () => checkDealerDealerReceiveWindow(false));

test('DEALER_DEALER fails the case when the paced drain times out',
  { timeout: 2_000 }, () => checkDealerDealerReceiveWindow(true));

async function checkDealerDealerReceiveWindow(drainTimeout) {
    const { STOP_TOKEN_BYTES } = require('../../../dist-tools/perf/perf_stop_token');
    const output = [];
    const samples = [];
    const decoded = [];
    const frames = [];
    let now = 1_000_000_000n;
    let phase;
    let pacedDrainPolls = 0;
    let close;
    const closed = new Promise((resolve) => { close = resolve; });
    const options = { clients: 2, msgSize: 64, duration: 1, transport: 'tcp', endpoint: 'tcp://test' };
    const frame = (phase, sentTsNs, seq = 1n) => {
      const data = metrics.createPayload(64);
      metrics.stampPayload(data, { phase, runId: 42, msgSize: 64, seq, sentTsNs });
      return data;
    };
    const active = frame(PHASE_ACTIVE, now - 5n);
    const paced = frame(PHASE_LATENCY, 2_500_000_000n, 0n);
    frames.push(active, STOP_TOKEN_BYTES, active, STOP_TOKEN_BYTES);
    const mock = {
      'node:readline': {
        createInterface: () => ({ async *[Symbol.asyncIterator]() { yield 'START,64'; }, close() {} })
      },
      '@zlink-systems/zlink': {
        RecvFlags: { DontWait: 1 },
        Received: class { close() {} },
        createTimer: () => ({ start() {}, stop() {}, close() {} }),
        createContext: () => ({ recalculateAutoHwm() {}, close }),
        createDealerSocket: () => ({
          bind() {},
          recv(received) {
            if (frames.length === 0) return false;
            const data = frames.shift();
            received.parts = [{ data: () => data, size: () => data.length, copyTo: (target, start, offset, length) => data.copy(target, offset, start, start + length) }];
            return true;
          },
          close() {}
        }),
        createPoller: () => ({ add() {}, close() {} }),
        createPollEvents: () => ({ close() {} })
      },
      '../common/perf_metrics': {
        ...metrics,
        currentEpochNs: () => now,
        createRunId: () => 42,
        decodeMetricHeader(...args) {
          const header = metrics.decodeMetricHeader(...args);
          decoded.push([phase, header]);
          return header;
        },
        createMetricCollector: () => ({
          recordLatencyNs: (sample) => samples.push(sample),
          finish: async () => ({ latenciesNs: samples, latencyMeanNs: 1 })
        })
      },
      '../common/perf_tls': { configureTlsServer() {} },
      './perf_multi_common': { parseMultiArgs: () => options },
      './perf_multi_runtime': {
        POLLIN: 1,
        applyContextPolicy() {},
        applySocketPolicy() {},
        emitMultiSocketHwmDetail() {},
        measurementPayload: (parts) => parts[0],
        pollEvents() {},
        waitPollerOne(_poller, _events, waitMs) {
          assert.ok(drainTimeout && phase === PHASE_LATENCY, 'unexpected receive poll');
          assert.equal(waitMs, -1);
          pacedDrainPolls += 1;
          now += 3_500_000_000n;
        }
      }
    };
    phase = PHASE_ACTIVE;
    const task = loadRunner('../../../dist-tools/perf/multi/perf_multi_dealer_dealer_server', mock, 'main()', {
      error(error) { throw error; },
      log(line) {
        output.push(line);
        if (line.startsWith('PHASE_DRAINED,')) {
          phase = PHASE_LATENCY;
          now = 3_000_000_000n;
          frames.push(active, frame(0, now - 7n), STOP_TOKEN_BYTES,
            frame(PHASE_LATENCY, now + 1n), frame(PHASE_LATENCY, now - 9n), paced);
          if (!drainTimeout) frames.push(STOP_TOKEN_BYTES, paced);
        }
      }
    });
    if (drainTimeout) await assert.rejects(task, /paced drain timed out/);
    else await task;
    await closed;
    assert.ok(output.includes('PHASE_DRAINED,64,2'));
    assert.deepEqual(samples, [9, 500_000_000], 'sample the paced phase even with sequence zero');
    if (drainTimeout) {
      assert.ok(pacedDrainPolls > 0);
      assert.ok(!output.some(line => /^(RESULT|PHASE_COMPLETE),/.test(line)));
    } else {
      assert.ok(output.includes('PHASE_COMPLETE,64,0'));
      assert.equal(frames.length, 1, 'both sender stop tokens end the window');
    }
    for (const windowPhase of [PHASE_ACTIVE, PHASE_LATENCY]) {
      const headers = decoded.filter(([p]) => p === windowPhase).map(([, header]) => header);
      assert.ok(headers.length > 1);
      assert.ok(headers.every((header) => header === headers[0]), 'reuse one header per window');
    }
}

test('REQREP retains a rejected reply until POLLOUT and rotates it on repeated pressure',
  () => checkReplyBackpressure(constants.errno.EAGAIN));

test('REQREP fails a reply refusal with a non-retryable errno',
  () => checkReplyBackpressure(constants.errno.EINVAL));

async function checkReplyBackpressure(nativeErrno) {
  const binding = require('@zlink-systems/zlink');
  const control = new EventEmitter();
  control.close = () => {};
  const requests = [1, 2, 3];
  const attempts = [];
  const interests = [];
  const router = {
    bind() {}, close() {},
    recv(message) {
      if (!requests.length) return false;
      message.id = requests.shift();
      message.routingId = binding.RoutingId.from(Buffer.from([message.id === 3 ? 2 : 1]));
      message.parts = [{}, { size: () => 0 }];
      message.replyToken = {};
      return true;
    }
  };
  let poll = 0;
  const mock = {
    'node:readline': { createInterface: () => control },
    '@zlink-systems/zlink': {
      ...binding,
      Received: class {
        close() { this.parts = null; }
        reply() {
          const id = this.id;
          assert.ok(this.parts);
          return {
            message() { return this; },
            submit() {
              attempts.push(id);
              if (id === 1 && attempts.length <= 3) {
                throw new binding.SubmitError(binding.SubmitResult.Backpressured, nativeErrno);
              }
            }
          };
        }
      },
      createContext: () => ({ recalculateAutoHwm() {}, close() {} }),
      createRouterSocket: () => router,
      createPoller: () => ({
        add() {}, close() {},
        modify(_router, flags) { interests.push(flags); }
      }),
      createPollEvents: () => ({ close() {} })
    },
    '../common/perf_tls': { configureTlsServer() {} },
    './perf_multi_runtime': {
      POLLIN: 1, pollEvents: () => [1],
      measurementPayload: require('../../../dist-tools/perf/multi/perf_multi_runtime').measurementPayload,
      applyContextPolicy() {}, applySocketPolicy() {}, emitMultiSocketHwmDetail() {},
      waitPollerOne() {
        if (++poll === 5) control.emit('line', 'STOP');
        assert.ok(poll <= 5);
        return { revents: poll === 1 ? 1 : 2 };
      }
    }
  };
  const running = loadRunner('../../../dist-tools/perf/multi/perf_multi_socket_reqrep', mock,
    "runSocketReqRepServer({msgSize:64}, 'DEALER_ROUTER_REQREP', false)", { log() {} });
  if (nativeErrno === constants.errno.EINVAL) {
    await assert.rejects(running, { nativeErrno });
    assert.deepEqual(attempts, [1]);
    assert.deepEqual(interests, []);
    return;
  }
  await running;
  assert.deepEqual(attempts, [1, 3, 1, 2, 1]);
  assert.deepEqual(interests, [[1, 2], [1]]);
}

test('STREAM uses the raw completion budget and resolves role before stream and shared IO', () => {
  const { buildClientSpawn } = require('../../../dist-tools/perf/multi/perf_multi_orchestrator');
  const previous = process.env.PERF_STREAM_CLIENT_BINARY;
  process.env.PERF_STREAM_CLIENT_BINARY = 'perf_stream_client';
  try {
    const args = { pattern: 'STREAM', transport: 'tcp', clients: 4, msgSize: 64, duration: 1,
      serverShutdownTimeoutMs: 9000, ioThreads: 2,
      extraEnv: { PERF_MULTI_STREAM_CLIENT_IO_THREADS: '3', PERF_MULTI_CLIENT_IO_THREADS: '5',
        PERF_MULTI_STREAM_COMPLETION_WAIT_MS: '', PERF_STREAM_COMPLETION_WAIT_MS: '' } };
    const option = key => {
      const argv = buildClientSpawn(null, ['--endpoint', 'tcp://test'], args).args;
      assert.ok(argv.includes(key));
      return argv[argv.indexOf(key) + 1];
    };
    assert.equal(option('--completion-wait-ms'), '500');
    assert.equal(option('--io-threads'), '5');
    args.extraEnv.PERF_MULTI_CLIENT_IO_THREADS = '';
    args.extraEnv.PERF_CLIENT_IO_THREADS = '';
    assert.equal(option('--io-threads'), '3');
    args.extraEnv.PERF_MULTI_STREAM_COMPLETION_WAIT_MS = '123';
    assert.equal(option('--completion-wait-ms'), '123');
  } finally {
    if (previous === undefined) delete process.env.PERF_STREAM_CLIENT_BINARY;
    else process.env.PERF_STREAM_CLIENT_BINARY = previous;
  }
});

test('blocking stop submission is bounded per socket and propagates terminal failure', () => {
  const { sendStopTokenOnce } = require('../../../dist-tools/perf/multi/perf_multi_runtime');
  const socket = { options: {} };
  let attempts = 0;
  assert.throws(() => sendStopTokenOnce(socket, () => { attempts++; return false; }), /timed out/);
  assert.equal(attempts, 5);
  assert.equal(socket.options.sendTimeout, 2000);
  assert.throws(() => sendStopTokenOnce(socket, () => { throw new Error('terminal'); }), /terminal/);
});
