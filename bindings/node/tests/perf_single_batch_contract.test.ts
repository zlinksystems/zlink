// SPDX-License-Identifier: MPL-2.0

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import test from 'node:test';
import type {
  Message, Received, RecvFlags as ReceiveFlags, ReplySubmitOperation, RequestSubmitOperation,
  RoutingId, TopicMessage
} from '../src';
import type { Batch, SingleOptions } from '../perf/single/perf_single_common';

const zlink: typeof import('../src') = require('@zlink-systems/zlink');
const { createContext, RecvError, RecvFlags, RecvResult } = zlink;
const { decodeMetricHeader } = require('../perf/common/perf_metrics');
const savedPartCount = process.env.PERF_PART_COUNT;
process.env.PERF_PART_COUNT = '2';
const {
  emitSocketOptions, resolveBatchSize, runBatchPhases, runCase, runOneWay,
} = require('../perf/single/perf_single_common');
if (savedPartCount === undefined) delete process.env.PERF_PART_COUNT;
else process.env.PERF_PART_COUNT = savedPartCount;
const { runPubSubBenchmark } = require('../perf/single/perf_pubsub');
const { resolveReqRepBatchSize, runSocketReqRep } = require('../perf/single/perf_socket_reqrep');
const packageRoot = path.resolve(__dirname, '../..');
const singleDir = path.join(packageRoot, 'dist-tools/perf/single');

function setEnv(t: test.TestContext, name: string, value: string): void {
  const saved = process.env[name];
  process.env[name] = value;
  t.after(() => {
    if (saved === undefined) delete process.env[name];
    else process.env[name] = saved;
  });
}

test('single finishes each batch and counts only valid active receives before the deadline', async (t) => {
  const batchSize = 7;
  setEnv(t, 'PERF_SINGLE_BATCH', String(batchSize));
  const second = 1_000_000_000n;
  let now = 0n;
  t.mock.method(process.hrtime, 'bigint', () => now);
  t.mock.method(console, 'error', () => {});
  const socket = { options: { sendHwm: 0n, recvHwm: 0n } };
  const wait = t.mock.fn((_events: unknown, timeout: number) => {
    assert.equal(timeout, -1);
    return 1;
  });
  t.mock.method(zlink, 'createPoller', () => ({ add() {}, wait, close() {} }));
  const message = (data: Buffer) => ({ data: () => data, size: () => data.length });
  const empty = message(Buffer.alloc(0));
  const envelope = { parts: [] as ReturnType<typeof message>[] };
  const payloads: Buffer[] = [];
  const sendPhases: number[] = [];
  const sendSequences: bigint[] = [];
  const sendTimestamps: bigint[] = [];
  const events: string[] = [];
  const metrics = await runOneWay(64, { transport: 'inproc', duration: 1 },
    socket, socket, envelope,
    (payload: Buffer) => {
      events.push('send');
      payloads.push(Buffer.from(payload));
      const header = decodeMetricHeader(payload);
      sendPhases.push(header.phase);
      sendSequences.push(header.seq);
      sendTimestamps.push(header.sentTsNs);
      now += 1n;
    },
    (flags: number) => {
      const index = events.filter((event) => event === 'receive').length;
      assert.equal(flags, RecvFlags.DontWait);
      // The first poll may wake without a message. The next wait must also be infinite.
      if (index === 0 && wait.mock.callCount() === 1) return false;
      events.push('receive');
      const payload = payloads.shift();
      assert.ok(payload);
      envelope.parts = [message(payload), empty];
      if (index === 8) envelope.parts = [];
      if (index === 9) envelope.parts[1] = message(Buffer.from([1]));
      if (index === 10) payload.writeUInt32LE(0, 0);
      if (index === 11) envelope.parts[0] = message(payload.subarray(0, -1));
      if (index === batchSize - 1) now = second;
      if (index === batchSize) now = second * 2n - 1n;
      if (index >= 12) now += 1n;
      return true;
    });
  const batch = [...Array(batchSize).fill('send'), ...Array(batchSize).fill('receive')];
  assert.equal(wait.mock.callCount(), 3);
  assert.deepEqual(events, [...batch, ...batch]);
  assert.deepEqual(sendPhases, [...Array(batchSize).fill(0), ...Array(batchSize).fill(1)]);
  const offsets = Array.from({ length: batchSize }, (_, index) => BigInt(index));
  assert.deepEqual(sendSequences, [...offsets.map(offset => offset + 1n),
    ...offsets.map(offset => offset + BigInt(batchSize) + 1n)]);
  assert.deepEqual(sendTimestamps, [...offsets, ...offsets.map(offset => second + offset)]);
  assert.equal(metrics.accepted, 1);
  assert.deepEqual(metrics.latenciesNs, [999_999_999]);
});

test('single uses the policy defaults for one-way and REQREP batch sizes', () => {
  const saved = process.env.PERF_SINGLE_BATCH;
  delete process.env.PERF_SINGLE_BATCH;
  try {
    for (const [size, oneWay, reqrep] of [
      [64, 1024, 1024], [256, 1024, 1024], [1024, 1024, 1024],
      [4096, 1024, 466], [16384, 256, 7], [65536, 64, 1],
    ]) {
      assert.equal(resolveBatchSize(size), oneWay, `one-way ${size} B`);
      assert.equal(resolveReqRepBatchSize(size), reqrep, `REQREP ${size} B`);
    }
    assert.throws(() => resolveReqRepBatchSize(8192), /unsupported single REQREP msg size/);
    process.env.PERF_SINGLE_BATCH = '3';
    assert.equal(resolveBatchSize(4096), 3);
    assert.equal(resolveReqRepBatchSize(4096), 3);
    process.env.PERF_SINGLE_BATCH = '2048';
    assert.equal(resolveBatchSize(4096), 2048);
    assert.equal(resolveReqRepBatchSize(64), 2048);
    assert.throws(() => resolveReqRepBatchSize(8192), /unsupported single REQREP msg size/);
  } finally {
    if (saved === undefined) delete process.env.PERF_SINGLE_BATCH;
    else process.env.PERF_SINGLE_BATCH = saved;
  }
});

test('single wakes the first receive at the active deadline and shares one drain-first finish budget', async (t) => {
  const batchSize = 5;
  setEnv(t, 'PERF_SINGLE_BATCH', String(batchSize));
  setEnv(t, 'PERF_SINGLE_RCVTIMEO_MS', '200');
  const second = 1_000_000_000n;
  const ms = 1_000_000n;
  let now = 0n;
  let received = 0;
  let sent = 0;
  const drainMisses: number[] = [];
  const blockingTimeouts: number[] = [];
  const socket = { options: { sendHwm: 0n, recvHwm: 0n, recvTimeout: -1 } };
  t.mock.method(process.hrtime, 'bigint', () => now);
  t.mock.method(console, 'error', () => {});
  let timerDeadline: bigint | undefined;
  const start = t.mock.fn((delay: bigint, count: bigint) => {
    assert.equal(delay, second);
    assert.equal(count, 1n);
    timerDeadline = now + delay;
  });
  const timer = { start, close() {} };
  t.mock.method(zlink, 'createTimer', () => timer);
  const add = t.mock.fn();
  const wait = t.mock.fn((_events: unknown, timeout: number) => {
    assert.equal(timeout, -1);
    if (received === 2 * batchSize) {
      assert.equal(now, second + 100n * ms);
      assert.ok(timerDeadline === 2n * second);
      now = timerDeadline;
    }
    return 1;
  });
  t.mock.method(zlink, 'createPoller', () => ({ add, wait, close() {} }));

  await assert.rejects(runOneWay(64, { transport: 'inproc', duration: 1 },
    socket, socket, { parts: [] }, () => { sent += 1; }, (flags: number) => {
      // The last batch's first poll wakes on the timer with no data ready.
      if (received % batchSize !== 0 || received === 2 * batchSize) {
        if (flags === RecvFlags.DontWait) {
          drainMisses.push(received);
          return false;
        }
        assert.equal(drainMisses.at(-1), received);
        blockingTimeouts.push(socket.options.recvTimeout);
      }
      received += 1;
      if (received === batchSize) now += second;
      if (received === batchSize + 2) now += 100n * ms;
      if (received === 2 * batchSize + 1) now += 75n * ms;
      if (received === 3 * batchSize - 1) now += 125n * ms;
      return true;
    }), /receive timed out at batch message 5/);

  assert.equal(sent, 3 * batchSize);
  assert.equal(received, 3 * batchSize - 1);
  assert.equal(wait.mock.callCount(), 3);
  assert.deepEqual(add.mock.calls.map((call) => call.arguments),
    [[socket, [zlink.PollEventFlag.PollIn], 0], [timer, 1]]);
  assert.equal(start.mock.callCount(), 1);
  assert.deepEqual(drainMisses, [1, 2, 3, 4, 6, 7, 8, 9, 10, 10, 11, 12, 13, 14]);
  assert.deepEqual(blockingTimeouts, [-1, -1, -1, -1, 1200, 1100, 1100, 1100, 200, 125, 125, 125]);
  assert.equal(socket.options.recvTimeout, -1);
});

for (const [elapsedMs, queued] of [[25, false], [75, false], [75, true]] as const) {
  test(`single probes the first receive ${elapsedMs} ms after the deadline (queued: ${queued})`, async (t) => {
    setEnv(t, 'PERF_SINGLE_BATCH', '1');
    setEnv(t, 'PERF_SINGLE_RCVTIMEO_MS', '75');
    const second = 1_000_000_000n;
    let now = 0n;
    let sent = 0;
    const receives: Array<[number, number]> = [];
    const socket = { options: { sendHwm: 0n, recvHwm: 0n, recvTimeout: -1 } };
    t.mock.method(process.hrtime, 'bigint', () => now);
    t.mock.method(console, 'error', () => {});
    const wait = t.mock.fn((_events: unknown, timeout: number) => {
      assert.equal(timeout, -1);
      return 1;
    });
    t.mock.method(zlink, 'createPoller', () => ({ add() {}, wait, close() {} }));

    const result = runOneWay(64, { transport: 'inproc', duration: 1 },
      socket, socket, { parts: [] },
      () => {
        sent += 1;
        now += second;
        if (sent === 2) now += BigInt(elapsedMs) * 1_000_000n;
      },
      (flags: number) => {
        receives.push([flags, socket.options.recvTimeout]);
        if (flags === RecvFlags.None) throw new RecvError(RecvResult.NoData);
        return sent === 1 || queued;
      });
    if (queued) assert.equal((await result).accepted, 0);
    else await assert.rejects(result, /receive timed out at batch message 1/);

    assert.equal(sent, 2);
    assert.equal(wait.mock.callCount(), 1);
    const probes = [[RecvFlags.DontWait, -1], [RecvFlags.DontWait, -1]];
    if (elapsedMs < 75) probes.push([RecvFlags.None, 75 - elapsedMs]);
    assert.deepEqual(receives, probes);
  });
}

test('single rejects zero socket timeouts before launching a case', () => {
  for (const name of [
    'PERF_SINGLE_SNDTIMEO_MS', 'PERF_SINGLE_RCVTIMEO_MS', 'PERF_SINGLE_PUBSUB_RCVTIMEO_MS',
  ]) {
    const result = spawnSync(process.execPath, [
      path.join(singleDir, 'run_benchmarks.js'), '--pattern', 'PUBSUB', '--transports', 'inproc',
      '--msg-sizes', '64', '--duration', '1',
    ], {
      cwd: packageRoot,
      encoding: 'utf8',
      timeout: 5_000,
      env: {
        ...process.env,
        PERF_SINGLE_SNDTIMEO_MS: '1',
        PERF_SINGLE_RCVTIMEO_MS: '1',
        PERF_SINGLE_PUBSUB_RCVTIMEO_MS: '1',
        [name]: '0',
      },
    });
    assert.ifError(result.error);
    assert.equal(result.status, 1, result.stderr);
    assert.ok(result.stderr.includes(`${name} must be an integer`), result.stderr);
    assert.equal(result.stdout, '');
  }
});

test('single fails when either socket reads back nonzero HWM unless manual overrides are enabled', (t) => {
  const saved = process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES;
  t.after(() => {
    if (saved === undefined) delete process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES;
    else process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES = saved;
  });
  const log = t.mock.method(console, 'error', () => {});
  const normal = { options: { sendHwm: 0n, recvHwm: 0n } };
  process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES = '0';
  for (const key of ['sendHwm', 'recvHwm']) {
    const overridden = { options: { ...normal.options, [key]: 1n } };
    assert.throws(() => emitSocketOptions(normal, overridden, 4), /requires SNDHWM=0 and RCVHWM=0/);
    assert.throws(() => emitSocketOptions(overridden, normal, 4), /requires SNDHWM=0 and RCVHWM=0/);
  }
  const overridden = { options: { sendHwm: 0n, recvHwm: 1n } };
  process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES = '1';
  emitSocketOptions(normal, overridden, 4);
  assert.deepEqual(log.mock.calls.slice(-2).map(({ arguments: args }) => args),
    [['SOCKET_OPTIONS,sender,0,0,4'], ['SOCKET_OPTIONS,receiver,0,1,4']]);
});

test('single fails when the active window completes without a valid measurement', async (t) => {
  let now = 0n;
  t.mock.method(process.hrtime, 'bigint', () => now);
  const errors = t.mock.method(console, 'error', () => {});
  const output = t.mock.method(console, 'log', () => {});
  const savedArgv = process.argv;
  const savedExitCode = process.exitCode;
  process.argv = [process.execPath, 'perf_case.js', 'current', 'inproc', '64'];
  try {
    await runCase('PAIR', () =>
      runBatchPhases(64, { transport: 'inproc', duration: 1 }, 1, (batch: Batch) => {
        batch.record([]);
        now += 1_000_000_000n;
      }));
    assert.equal(process.exitCode, 1);
    assert.match(String(errors.mock.calls[0]?.arguments[0]), /no measured messages/);
    assert.equal(output.mock.calls.length, 0);
  } finally {
    process.argv = savedArgv;
    process.exitCode = savedExitCode;
  }
});

test('single REQREP exits with failure on a BACKPRESSURED request submission', () => {
  const result = spawnSync(
    process.execPath,
    [path.join(singleDir, 'perf_dealer_router_reqrep.js'), 'current', 'inproc', '65536'],
    {
      cwd: packageRoot,
      encoding: 'utf8',
      timeout: 15_000,
      env: {
        ...process.env,
        PERF_PART_COUNT: '2',
        PERF_SINGLE_DURATION_SECONDS: '1',
        PERF_SINGLE_BATCH: '2',
        PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES: '0',
      },
    }
  );
  assert.ifError(result.error);
  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stderr, /request submission 2\/2 returned Backpressured/);
  assert.doesNotMatch(result.stdout, /^RESULT,/m);
});

for (const [elapsedMs, queued, expectedWaits] of [
  [25, false, [50, 0]], [75, false, [0]], [75, true, [0]],
] as const) {
  test(`single REQREP drains completions ${elapsedMs} ms after the deadline (queued: ${queued})`,
    { timeout: 15_000 }, async (t) => {
      setEnv(t, 'PERF_SINGLE_BATCH', '1');
      setEnv(t, 'PERF_SINGLE_RCVTIMEO_MS', '75');
      const monotonicNow = process.hrtime.bigint;
      const second = 1_000_000_000n;
      let now: bigint | undefined;
      let replies = 0;
      const completionWaits: number[] = [];
      t.mock.method(process.hrtime, 'bigint', () => now ?? monotonicNow());
      t.mock.method(console, 'error', () => {});

      const beginReply = zlink.Received.prototype.reply;
      t.mock.method(zlink.Received.prototype, 'reply', function (this: Received) {
        const operation = beginReply.call(this);
        function onReply(): void {
          replies += 1;
          now = replies === 1 ? monotonicNow() + second : now! + second + BigInt(elapsedMs) * 1_000_000n;
        }
        if (replies === 0 || queued) {
          observeSubmit(operation as ReplySubmitOperation, onReply);
        } else {
          t.mock.method(operation, 'submit', onReply);
        }
        return operation;
      });

      const createPoller = zlink.createPoller;
      t.mock.method(zlink, 'createPoller', () => {
        const poller = createPoller();
        const wait = poller.wait.bind(poller);
        t.mock.method(poller, 'wait', (events: Parameters<typeof wait>[0], timeout: number) => {
          if (replies < 2) return wait(events, timeout);
          assert.equal(timeout, expectedWaits[completionWaits.length]);
          completionWaits.push(timeout);
          return wait(events, timeout);
        });
        return poller;
      });

      const result = runSocketReqRep(64, { transport: 'inproc', duration: 1 }, false);
      if (queued) assert.equal((await result).accepted, 0);
      else await assert.rejects(result, /receive timed out waiting for reply completion/);
      assert.equal(replies, 2);
      assert.deepEqual(completionWaits, expectedWaits);
    });
}

const multipartBatchSize = 4;
const multipartPayloadSize = 1024;

function assertMeasurementParts(parts: readonly Message[]): void {
  assert.equal(parts.length, 2);
  assert.equal(parts[0].data().length, multipartPayloadSize);
  assert.equal(parts[1].data().length, 0);
}

function advanceClockAfterBatch(t: test.TestContext): () => void {
  const monotonicNow = process.hrtime.bigint;
  let elapsed = 0n;
  let received = 0;
  t.mock.method(process.hrtime, 'bigint', () => monotonicNow() + elapsed);
  // Keep real connection deadlines and run one batch per measurement phase.
  return () => {
    received += 1;
    if (received % multipartBatchSize === 0) elapsed += 1_000_000_000n;
  };
}

async function assertMultipartCaseResults(
  t: test.TestContext,
  pattern: string,
  transport: string,
  benchmark: (size: number, options: SingleOptions) => Promise<unknown>
): Promise<void> {
  setEnv(t, 'PERF_SINGLE_DURATION_SECONDS', '1');
  setEnv(t, 'PERF_SINGLE_BATCH', String(multipartBatchSize));
  setEnv(t, 'PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES', '0');
  const output = t.mock.method(console, 'log', () => {});
  const errors = t.mock.method(console, 'error', () => {});
  const savedArgv = process.argv;
  const savedExitCode = process.exitCode;
  process.argv = [process.execPath, 'perf_case.js', 'current', transport, String(multipartPayloadSize)];
  try {
    await runCase(pattern, benchmark);
    assert.equal(process.exitCode, savedExitCode,
      errors.mock.calls.map(({ arguments: args }) => args.join(' ')).join('\n'));
  } finally {
    process.argv = savedArgv;
    process.exitCode = savedExitCode;
  }

  assert.deepEqual(errors.mock.calls.map(({ arguments: args }) => args), [
    [`SOCKET_OPTIONS,sender,0,0,${multipartBatchSize}`],
    [`SOCKET_OPTIONS,receiver,0,0,${multipartBatchSize}`],
  ]);
  const rows = output.mock.calls.map(({ arguments: args }) => String(args[0]).split(','));
  assert.deepEqual(rows.map((row) => row.slice(0, 5)),
    Array.from({ length: 5 }, () => ['RESULT', 'current', pattern, transport, String(multipartPayloadSize)]));
  assert.deepEqual(rows.map((row) => row[5]),
    ['throughput', 'bandwidth', 'latency', 'latency_p95', 'latency_p99']);
  assert.ok(rows.every((row) => row.length === 7 && Number.isFinite(Number(row[6]))));
  assert.ok(Number(rows[0][6]) > 0);
  const bandwidth = (Number(rows[0][6]) * multipartPayloadSize / 1_000_000).toFixed(3);
  assert.equal(rows[1][6], bandwidth);
}

test('single WSS PUBSUB delivers two wire parts of 1024 and 0 bytes', { timeout: 15_000 }, async (t) => {
  let received = 0;
  const onReceive = advanceClockAfterBatch(t);
  const createSubSocket = zlink.createSubSocket;
  t.mock.method(zlink, 'createSubSocket', (ctx: Parameters<typeof createSubSocket>[0]) => {
    const socket = createSubSocket(ctx);
    const subscribe = socket.subscribe.bind(socket);
    const close = socket.close.bind(socket);
    t.mock.method(socket, 'subscribe', (message: TopicMessage, flags?: ReceiveFlags) => {
      const timeout = socket.options.recvTimeout;
      if (flags === RecvFlags.None && received >= multipartBatchSize) {
        assert.ok(Number.isFinite(timeout) && timeout > 0, 'active blocking receive needs a finite positive timeout');
      } else {
        assert.equal(timeout, -1);
      }
      const result = subscribe(message, flags);
      if (result) {
        assertMeasurementParts(message.parts);
        received += 1;
        onReceive();
      }
      return result;
    });
    t.mock.method(socket, 'close', () => {
      try {
        assert.equal(socket.options.recvTimeout, -1);
      } finally {
        close();
      }
    });
    return socket;
  });
  await assertMultipartCaseResults(t, 'PUBSUB', 'wss', runPubSubBenchmark);
  assert.equal(received, 2 * multipartBatchSize);
});

function observeSubmit<T>(operation: { submit(): T }, submitted: () => void): void {
  const submit = operation.submit.bind(operation);
  operation.submit = () => {
    const result = submit();
    submitted();
    return result;
  };
}

for (const [pattern, routedClient] of [
  ['DEALER_ROUTER_REQREP', false],
  ['ROUTER_ROUTER_REQREP', true],
] as const) {
  test(`single ${pattern} submits N requests, replies N times, then completes N two-part replies`,
    { timeout: 15_000 }, async (t) => {
      const events: string[] = [];
      const onCompletion = advanceClockAfterBatch(t);
      const createDealerSocket = zlink.createDealerSocket;
      const createRouterSocket = zlink.createRouterSocket;
      const multipartClose = zlink.multipartClose;
      const beginReply = zlink.Received.prototype.reply;
      t.mock.method(zlink, 'createDealerSocket', (ctx: Parameters<typeof createDealerSocket>[0]) => {
        const socket = createDealerSocket(ctx);
        const request = socket.request.bind(socket);
        t.mock.method(socket, 'request', () => {
          const operation = request();
          t.mock.method(operation, 'timeout', () => assert.fail('single requester set a per-request timeout'));
          observeSubmit(operation as RequestSubmitOperation, () => events.push('request'));
          return operation;
        });
        return socket;
      });
      t.mock.method(zlink, 'createRouterSocket', (ctx: Parameters<typeof createRouterSocket>[0]) => {
        const socket = createRouterSocket(ctx);
        const request = socket.request.bind(socket);
        const recv = socket.recv.bind(socket);
        t.mock.method(socket, 'request', (routingId: RoutingId) => {
          const operation = request(routingId);
          t.mock.method(operation, 'timeout', () => assert.fail('single requester set a per-request timeout'));
          observeSubmit(operation as RequestSubmitOperation, () => events.push('request'));
          return operation;
        });
        t.mock.method(socket, 'recv', (message: Received, flags?: ReceiveFlags) => {
          const received = recv(message, flags);
          if (received) events.push('receive');
          return received;
        });
        return socket;
      });
      t.mock.method(zlink.Received.prototype, 'reply', function (this: Received) {
        const operation = beginReply.call(this);
        observeSubmit(operation as ReplySubmitOperation, () => events.push('reply'));
        return operation;
      });
      t.mock.method(zlink, 'multipartClose', (parts: Message[]) => {
        try {
          assertMeasurementParts(parts);
          events.push('completion');
          onCompletion();
        } finally {
          multipartClose(parts);
        }
      });
      await assertMultipartCaseResults(t, pattern, 'tcp',
        (size, options) => runSocketReqRep(size, options, routedClient));
      const batch = [
        ...Array(multipartBatchSize).fill('request'),
        ...Array.from({ length: multipartBatchSize }, () => ['receive', 'reply']).flat(),
        ...Array(multipartBatchSize).fill('completion'),
      ];
      assert.deepEqual(events, [...batch, ...batch]);
    });
}

test('single context policy defaults io threads to 1 without PERF_IO_THREADS', () => {
  const { applyContextPolicy } = require('../perf/single/perf_single_common');
  const saved = process.env.PERF_IO_THREADS;
  delete process.env.PERF_IO_THREADS;
  const ctx = createContext();
  try {
    applyContextPolicy(ctx);
    assert.equal(ctx.options.ioThreads, 1);
  } finally {
    ctx.close();
    if (saved !== undefined) process.env.PERF_IO_THREADS = saved;
  }
});
