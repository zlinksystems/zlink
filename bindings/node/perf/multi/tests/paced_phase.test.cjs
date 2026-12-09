'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { EventEmitter } = require('node:events');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const { runInThisContext } = require('node:vm');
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
  schedule.accepted();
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

test('paced drain timeout preserves throughput and bandwidth and invalidates latency', () => {
  const pattern = 'DEALER_ROUTER_REQREP';
  const options = { transport: 'tcp', msgSize: 64, duration: 2 };
  const result = { latenciesNs: [1_000_000, 2_000_000], latencyMeanNs: 1_500_000 };
  const activeReceived = 800;
  const completed = summarizePacedMetrics(pattern, options, result, activeReceived, true);
  const timedOut = summarizePacedMetrics(pattern, options, result, activeReceived, false);
  const prefix = `RESULT,current,${pattern},tcp,64`;

  assert.deepEqual(completed.slice(0, 2), [
    `${prefix},throughput,400.000`,
    `${prefix},bandwidth,0.051`
  ]);
  assert.deepEqual(timedOut, [
    ...completed.slice(0, 2),
    `${prefix},latency,invalid:paced_drain_timeout`,
    `${prefix},latency_p95,invalid:paced_drain_timeout`,
    `${prefix},latency_p99,invalid:paced_drain_timeout`
  ]);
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
      createDealerSocket: () => ({ close: () => events.push('close') }),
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
      sendRouted(_socket, [record]) {
        if (record.equals(STOP_TOKEN_BYTES)) {
          events.push(['stop', lastPhase]);
          stopCount += 1;
          if (stopCount === 1) {
            forwardMultiPhase('PHASE_DRAINED,64,800', 'server', args, null, client);
          } else {
            afterPacedStop();
          }
        }
        return ok;
      },
      waitForConnectionReady: async () => {},
      waitPollerOne() {}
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

test('SENDSEND submits due sends in the receive turn after 64 paced replies', async () => {
  const options = { clients: 1, msgSize: 64, duration: 0.01, transport: 'tcp' };
  const replies = [];
  let now = 1_000_000_000n;
  let activeReplies = 0;
  let pacedReplies = 0;
  const sendsAtBoundary = [];
  let pacedPolls = 0;
  let lastPhase = PHASE_ACTIVE;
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
        wait() {
          if (lastPhase === PHASE_ACTIVE) return 1;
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
        if (activeReplies === 64 && lastPhase === PHASE_ACTIVE) now = 1_010_000_000n;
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
      waitForConnectionReady: async () => {},
      sendRouted(_socket, [payload]) {
        if (pacedReplies > 0) sendsAtBoundary.push(pacedReplies);
        replies.push(Buffer.from(payload));
        return { result: 0 };
      },
      recvNoWaitInto(_socket, received) {
        if (replies.length === 0) return false;
        if (lastPhase === PHASE_ACTIVE) activeReplies += 1;
        else if (++pacedReplies === 65) throw stop;
        const payload = replies.shift();
        received.parts = [{ data: () => payload }];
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
  ), (error) => error === stop);
  assert.ok(sendsAtBoundary.length > 0);
  assert.deepEqual([...new Set(sendsAtBoundary)], [64]);
});
