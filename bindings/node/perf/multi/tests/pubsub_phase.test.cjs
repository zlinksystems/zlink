// SPDX-License-Identifier: MPL-2.0

const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const test = require('node:test');
const { runInNewContext } = require('node:vm');
const {
  createPayload,
  createRunId,
  decodeMetricHeader,
  stampPayload
} = require('../../../dist-tools/perf/common/perf_metrics');
const measurement = require('../../../dist-tools/perf/multi/perf_multi_measurement');
const { MULTI_DRAIN_LIMIT_NS } = measurement;
const { forwardMultiPhase } = require('../../../dist-tools/perf/multi/perf_multi_orchestrator');

test('runner forwards PUBSUB phase signals to the peer', () => {
  const sent = [];
  const client = { stdin: { write: (line) => sent.push(['client', line]) } };
  const server = { stdin: { write: (line) => sent.push(['server', line]) } };
  const args = { pattern: 'PUBSUB', msgSize: 64 };

  assert.equal(forwardMultiPhase('PHASE_DRAINED,64,12', 'client', args, server, client), true);
  assert.equal(forwardMultiPhase('PHASE_DONE,64,1', 'server', args, server, client), true);
  assert.deepEqual(sent, [
    ['server', 'PHASE_PACED,64,12\n'],
    ['client', 'PHASE_DONE,64,1\n']
  ]);
  assert.equal(forwardMultiPhase('PHASE_DRAINED,65,12', 'client', args, server, client), false);
  assert.equal(forwardMultiPhase('PHASE_DONE,64,1', 'client', args, server, client), false);
  assert.equal(forwardMultiPhase('PHASE_DONE,64,2', 'server', args, server, client), false);
});

test('runner keeps invalid PUBSUB latency and aggregates valid throughput', () => {
  const {
    medianMetrics,
    primaryMetricsFromResultLines
  } = require('../../../dist-tools/perf/common/perf_metrics');
  const {
    multiResultDataLines
  } = require('../../../dist-tools/perf/common/perf_c_emitter');
  const measured = (throughput, latency) => primaryMetricsFromResultLines(
    'PUBSUB', 64,
    [['throughput', throughput], ['bandwidth', 1], ['latency', latency],
      ['latency_p95', latency], ['latency_p99', latency]]
      .map(([metric, value]) => `RESULT,current,PUBSUB,tcp,64,${metric},${value}`)
  );
  const late = 'invalid:paced_drain_timeout';
  const runs = [measured(100, 0.1), measured(200, late), measured(300, 'invalid:no_samples')];
  const metrics = medianMetrics(runs);
  assert.deepEqual(
    multiResultDataLines([{ pattern: 'PUBSUB', transport: 'tcp', size: 64, ...metrics }]),
    [
      'RESULT,current,PUBSUB,tcp,64,bandwidth,1.000',
      `RESULT,current,PUBSUB,tcp,64,latency,${late}`,
      `RESULT,current,PUBSUB,tcp,64,latency_p95,${late}`,
      `RESULT,current,PUBSUB,tcp,64,latency_p99,${late}`,
      'RESULT,current,PUBSUB,tcp,64,throughput,200.000'
    ]
  );
  assert.equal(medianMetrics([measured(100, 0.1), measured(200, 0.3)]).latency, 0.2);
});

async function runPubsubClient(scenario) {
  const clientPath = require.resolve('../../../dist-tools/perf/multi/perf_multi_pubsub_client');
  const clientRequire = createRequire(clientPath);
  const control = new EventEmitter();
  control.close = () => control.emit('close');
  const output = [];
  const errors = [];
  const activeDeadline = 1_010_000_000n;
  const drainDeadline = activeDeadline + 1_000_000_000n;
  let time = 10_000_000n;
  let polls = 0;
  let frames = [];
  let pacedStart;
  const resource = { close() {} };
  const payload = (phase, marker = false, sentAt = time) => {
    const data = createPayload(64);
    stampPayload(data, {
      phase,
      runId: createRunId(1),
      msgSize: 64,
      seq: marker ? 0n : 1n,
      sentTsNs: marker ? 0n : sentAt
    });
    return [{ data: () => data, size: () => data.length, copyTo: (target, start, offset, length) => data.copy(target, offset, start, start + length) }];
  };
  const sub = {
    ...resource,
    setSubscription() {},
    subscribe(message) {
      if (frames.length === 0) {
        if (polls === 1) time = activeDeadline + 1n;
        return false;
      }
      message.topic = 'bench';
      message.parts = frames.shift();
      const { seq } = decodeMetricHeader(message.parts[0].data());
      if (polls === 2 && (scenario === 'timeout' || (scenario === 'active-boundary' && seq === 0n))) {
        time = drainDeadline - 1n;
      }
      if (polls === 3 && scenario === 'paced-boundary' && seq === 0n) {
        time = pacedStart + 2_500_000_000n - 1n;
      }
      return true;
    }
  };
  const zlink = {
    createContext: () => ({ ...resource, recalculateAutoHwm() {} }),
    createSubSocket: () => sub,
    TopicMessage: class {
      close() {}
    },
    RecvFlags: { DontWait: 1 },
    createPollEvents: () => ({ ...resource, slot: () => 0, revents: () => 1 }),
    createPoller: () => ({
      ...resource,
      add() {},
      wait() {
        polls += 1;
        if (polls === 1) {
          const activeCount = scenario.startsWith('slow') ? 10 : 1;
          for (let i = 0; i < activeCount; i += 1) frames.push(payload(measurement.PHASE_ACTIVE));
        }
        if (polls === 2) {
          frames.push(payload(measurement.PHASE_ACTIVE));
          if (scenario !== 'timeout') frames.push(payload(measurement.PHASE_ACTIVE, true));
        }
        if (polls === 3 && scenario !== 'paced-timeout') {
          if (scenario === 'slow' || scenario === 'slow-idle') {
            frames.push(payload(measurement.PHASE_WARMUP, false, pacedStart + 499_999_999n));
            frames.push(payload(measurement.PHASE_LATENCY, false, pacedStart + 500_000_000n));
            time = pacedStart + 1_600_000_000n;
          }
          if (scenario !== 'slow-idle') frames.push(payload(measurement.PHASE_LATENCY, true));
        }
        assert.ok(polls <= 3, 'phase continued polling after its expected end');
        return 1;
      }
    })
  };
  const runtime = {
    applyContextPolicy() {},
    applySocketPolicy() {},
    emitMultiSocketHwmDetail() {},
    pollEvents: () => 1,
    pollEventHas: () => true,
    measurementPayload: ([part]) => part,
    connectClients: async () => {}
  };
  const fakeProcess = {
    argv: ['node', clientPath, '--msg-size', '64', '--duration', '1'],
    env: {},
    hrtime: { bigint: () => time }
  };
  const phaseDone = (phase, deadline) => {
    if (deadline !== undefined) time = deadline - 1n;
    control.emit('line', `PHASE_DONE,64,${phase}`);
    if (deadline !== undefined) time = deadline;
  };
  const overrides = {
    'node:readline': {
      createInterface() {
        queueMicrotask(() => control.emit('line', 'START,64'));
        return control;
      }
    },
    '@zlink-systems/zlink': zlink,
    './perf_multi_runtime': runtime,
    './perf_multi_measurement': { ...measurement, MULTI_DRAIN_LIMIT_NS: 1_000_000_000n }
  };
  await runInNewContext(
    readFileSync(clientPath, 'utf8'),
    {
      Buffer,
      exports: {},
      require: (name) => overrides[name] ?? clientRequire(name),
      process: fakeProcess,
      console: {
        log(line) {
          output.push(line);
          if (line.startsWith('PHASE_DRAINED,')) pacedStart = time;
        },
        error: (error) => errors.push(error.message)
      },
      setImmediate(callback) {
        setImmediate(() => {
          if (polls === 0 && scenario === 'stop') control.emit('line', 'STOP');
          if (polls === 2) {
            phaseDone(
              measurement.PHASE_ACTIVE,
              scenario === 'active-boundary' ? drainDeadline : undefined
            );
            if (scenario === 'timeout') time = drainDeadline;
            if (scenario === 'quit') control.emit('line', 'QUIT');
          }
          if (polls === 3) {
            if (scenario === 'paced-timeout') {
              time = pacedStart + 2_500_000_000n;
            } else {
              phaseDone(
                measurement.PHASE_LATENCY,
                scenario === 'paced-boundary' ? pacedStart + 2_500_000_000n : undefined
              );
            }
            if (scenario === 'slow-idle') time += 50_000_000n;
            if (scenario === 'paced-stop') control.emit('line', 'STOP');
          }
          callback();
        });
      }
    },
    { filename: clientPath }
  );
  return { output, errors, exitCode: fakeProcess.exitCode ?? 0, polls };
}

test('PUBSUB client excludes drain payloads from active count and throughput', async () => {
  const { output, errors, exitCode } = await runPubsubClient('success');
  assert.equal(exitCode, 0, errors.join('\n'));
  assert.ok(output.includes('PHASE_DRAINED,64,1'));
  assert.ok(output.includes('RESULT,current,PUBSUB,tcp,64,throughput,1.000'));
  for (const metric of ['latency', 'latency_p95', 'latency_p99']) {
    assert.ok(output.includes(`RESULT,current,PUBSUB,tcp,64,${metric},invalid:no_latency_samples`));
  }
});

for (const [scenario, completion] of [['slow', 'marker'], ['slow-idle', 'receive idle']]) {
  test(`PUBSUB reports slow subscriber latency after drain ends by ${completion}`, async () => {
    const { output, errors, exitCode } = await runPubsubClient(scenario);
    assert.equal(exitCode, 0, errors.join('\n'));
    assert.ok(output.includes('PHASE_COMPLETE,64,1'), output.join('\n'));
    for (const metric of ['latency', 'latency_p95', 'latency_p99']) {
      assert.ok(output.includes(`RESULT,current,PUBSUB,tcp,64,${metric},1100.000000`), output.join('\n'));
    }
  });
}

test('PUBSUB active drain at its cap fails the case without recording results', async () => {
  const { output, errors, exitCode } = await runPubsubClient('timeout');
  assert.equal(exitCode, 1);
  assert.deepEqual(errors, ['PUBSUB active drain timed out']);
  assert.ok(!output.some((line) => /^PHASE_DRAINED,|^RESULT,/.test(line)));
});

test('PUBSUB paced drain cap keeps throughput and invalidates all latency metrics', async () => {
  const { output, errors, exitCode } = await runPubsubClient('paced-timeout');
  assert.equal(exitCode, 0, errors.join('\n'));
  assert.ok(output.includes('PHASE_COMPLETE,64,0'));
  assert.ok(output.includes('CLIENT_DONE,64'));
  assert.deepEqual(output.filter((line) => line.startsWith('RESULT,')), [
    'RESULT,current,PUBSUB,tcp,64,throughput,1.000',
    'RESULT,current,PUBSUB,tcp,64,bandwidth,0.000',
    ...['latency', 'latency_p95', 'latency_p99'].map(
      (metric) => `RESULT,current,PUBSUB,tcp,64,${metric},invalid:paced_drain_timeout`
    )
  ]);
});

for (const phase of ['active', 'paced']) {
  test(`PUBSUB keeps ${phase} completion observed one nanosecond before its drain cap`, async () => {
    const { output, errors, exitCode } = await runPubsubClient(`${phase}-boundary`);
    assert.equal(exitCode, 0, errors.join('\n'));
    assert.ok(output.includes('CLIENT_DONE,64'));
  });
}

test('PUBSUB client stops on STOP or QUIT during each phase', async () => {
  for (const [command, expectedPolls] of [
    ['stop', 0],
    ['quit', 2],
    ['paced-stop', 3]
  ]) {
    const { output, errors, exitCode, polls } = await runPubsubClient(command);
    assert.equal(exitCode, 0, errors.join('\n'));
    assert.equal(polls, expectedPolls);
    const expectedOutput = ['CLIENT_READY,64'];
    if (command === 'paced-stop') expectedOutput.push('PHASE_DRAINED,64,1');
    assert.deepEqual(output, expectedOutput);
  }
});

test('PUBSUB server bounds drain waits, waits for PHASE_PACED and preserves a blocked stamp', async () => {
  const serverPath = require.resolve('../../../dist-tools/perf/multi/perf_multi_pubsub_server');
  const serverRequire = createRequire(serverPath);
  const durationSeconds = 1;
  const connectReadyTimeoutMs = 10_000;
  const activeDrainWaitMs = Number(MULTI_DRAIN_LIMIT_NS) / 1e6 + connectReadyTimeoutMs;
  const pacedDrainWaitMs = activeDrainWaitMs + durationSeconds * 1000;
  for (const scenario of ['timeout', 'ready', 'backpressure']) {
    const replyToActive = scenario !== 'timeout';
    const control = new EventEmitter();
    control.close = () => control.emit('close');
    const output = [];
    const errors = [];
    const deadlines = [];
    const published = [];
    let blocked;
    let pacedSignalAt;
    let epochNs;
    let now = 0n;
    const fakeProcess = {
      argv: ['node', serverPath, '--msg-size', '64', '--duration', String(durationSeconds)],
      env: {},
      hrtime: { bigint: () => (now += 100_000_000n) }
    };
    const overrides = {
      'node:readline': {
        createInterface() {
          queueMicrotask(() => control.emit('line', 'START,64'));
          return control;
        }
      },
      '@zlink-systems/zlink': {
        createContext: () => ({ recalculateAutoHwm() {}, close() {} }),
        createPubSocket: () => ({ bind() {}, close() {} })
      },
      '../common/perf_args': { resolveMultiConnectReadyTimeoutMs: () => connectReadyTimeoutMs },
      './perf_multi_measurement': {
        ...measurement,
        SharedSchedule: class extends measurement.SharedSchedule {
          constructor(epoch, rate) {
            super(epoch, rate);
            epochNs = epoch;
          }
        }
      },
      './perf_multi_runtime': {
        applyContextPolicy() {},
        applySocketPolicy() {},
        emitMultiSocketHwmDetail() {},
        measurementParts: (data) => data,
        sendStopTokenOnce(_socket, submit) { assert.equal(submit(), true); },
        trySocketPublish(_socket, _topic, data) {
          const { phase, seq, sentTsNs } = decodeMetricHeader(data);
          published.push({ phase, seq, sentTsNs, at: now });
          if (scenario === 'backpressure' && !blocked && phase === measurement.PHASE_WARMUP) {
            blocked = { phase, seq, sentTsNs };
            now = epochNs + measurement.SETTLE_NS;
            return false;
          }
          return true;
        }
      }
    };
    await runInNewContext(
      readFileSync(serverPath, 'utf8'),
      {
        exports: {},
        require: (name) => overrides[name] ?? serverRequire(name),
        process: fakeProcess,
        console: {
          log(line) {
            output.push(line);
            if (line === 'PHASE_DONE,64,1' && replyToActive) {
              queueMicrotask(() => {
                pacedSignalAt = now;
                control.emit('line', 'PHASE_PACED,64,10');
              });
            }
          },
          error: (error) => errors.push(error.message)
        },
        setTimeout(callback, delay) {
          if (delay > 50) deadlines.push(delay);
          return setImmediate(callback);
        },
        clearTimeout: clearImmediate
      },
      { filename: serverPath }
    );
    assert.equal(fakeProcess.exitCode, 1);
    assert.deepEqual(deadlines, replyToActive ? [activeDrainWaitMs, pacedDrainWaitMs] : [activeDrainWaitMs]);
    assert.deepEqual(errors, [
      `PUBSUB timed out waiting for ${replyToActive ? 'PHASE_COMPLETE' : 'PHASE_PACED'}`
    ]);
    const paced = published.filter(({ phase }) => phase !== measurement.PHASE_ACTIVE);
    assert.ok(paced.every(({ at }) => pacedSignalAt !== undefined && at > pacedSignalAt));
    assert.equal(paced.some(({ seq }) => seq > 0n), replyToActive);
    if (replyToActive) {
      const sampleStart = epochNs + measurement.SETTLE_NS;
      const sampleEnd = sampleStart + 1_000_000_000n;
      const payloads = paced.filter(({ seq }) => seq > 0n);
      if (scenario === 'backpressure') {
        const [first, retry] = payloads;
        assert.ok(first.at < sampleStart && retry.at >= sampleStart);
        assert.deepEqual({ phase: retry.phase, seq: retry.seq, sentTsNs: retry.sentTsNs }, blocked);
      } else {
        assert.ok(payloads.some(({ sentTsNs }) => sentTsNs === sampleStart));
      }
      assert.ok(payloads.some(({ sentTsNs }) => sentTsNs < sampleStart));
      for (const { phase, sentTsNs } of payloads) {
        assert.ok(sentTsNs < sampleEnd);
        assert.equal(phase, sentTsNs < sampleStart ? measurement.PHASE_WARMUP : measurement.PHASE_LATENCY);
      }
    }
    assert.equal(output.includes('PHASE_DONE,64,3'), replyToActive);
  }
});
