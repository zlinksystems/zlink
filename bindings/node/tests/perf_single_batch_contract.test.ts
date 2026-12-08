// SPDX-License-Identifier: MPL-2.0

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import test from 'node:test';
import type { Batch } from '../perf/single/perf_single_common';

const { createContext, RecvError, RecvFlags, RecvResult } = require('@zlink-systems/zlink');
const { decodeMetricHeader } = require('../perf/common/perf_metrics');
const {
  emitSocketOptions, receiveBatchMessage, resolveBatchSize, runBatchPhases, runCase, runOneWay,
} = require('../perf/single/perf_single_common');
const { resolveReqRepBatchSize } = require('../perf/single/perf_socket_reqrep');
const packageRoot = path.resolve(__dirname, '../..');
const singleDir = path.join(packageRoot, 'dist-tools/perf/single');

test('single finishes each batch and counts only valid active receives before the deadline', async (t) => {
  const batchSize = 7;
  const second = 1_000_000_000n;
  let now = 0n;
  t.mock.method(process.hrtime, 'bigint', () => now);
  t.mock.method(console, 'error', () => {});
  const socket = { options: { sendHwm: 0n, recvHwm: 0n } };
  const message = (data: Buffer) => ({ data: () => data, size: () => data.length });
  const empty = message(Buffer.alloc(0));
  const envelope = { parts: [] as ReturnType<typeof message>[] };
  const payloads: Buffer[] = [];
  const sendPhases: number[] = [];
  const events: string[] = [];
  const metrics = await runOneWay(64, { transport: 'inproc', duration: 1, batch: batchSize },
    socket, socket, envelope,
    (payload: Buffer) => {
      events.push('send');
      payloads.push(Buffer.from(payload));
      sendPhases.push(decodeMetricHeader(payload).phase);
    },
    (flags: number) => {
      const index = events.filter((event) => event === 'receive').length;
      assert.equal(flags, index % batchSize === 0 ? RecvFlags.None : RecvFlags.DontWait);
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
  assert.deepEqual(events, [...batch, ...batch]);
  assert.deepEqual(sendPhases, [...Array(batchSize).fill(0), ...Array(batchSize).fill(1)]);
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
    assert.equal(resolveReqRepBatchSize(4096, 2), 2);
    assert.throws(() => resolveReqRepBatchSize(8192, 2), /unsupported single REQREP msg size/);
  } finally {
    if (saved === undefined) delete process.env.PERF_SINGLE_BATCH;
    else process.env.PERF_SINGLE_BATCH = saved;
  }
});

test('single waits in blocking recv on NO_DATA while draining the batch', () => {
  const receive = test.mock.fn((flags: number) => flags === RecvFlags.None);
  receiveBatchMessage(receive, 1);
  assert.deepEqual(receive.mock.calls.map(({ arguments: args }) => args),
    [[RecvFlags.DontWait], [RecvFlags.None]]);
});

test('single fails the batch when blocking recv times out after NO_DATA', () => {
  const receive = test.mock.fn((flags: number) => {
    if (flags === RecvFlags.None) throw new RecvError(RecvResult.NoData);
    return false;
  });
  assert.throws(() => receiveBatchMessage(receive, 1), /receive timed out at batch message 2/);
  assert.deepEqual(receive.mock.calls.map(({ arguments: args }) => args),
    [[RecvFlags.DontWait], [RecvFlags.None]]);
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
  assert.deepEqual(log.mock.calls.at(-1)?.arguments,
    ['SOCKET_OPTIONS,send_sndhwm=0,send_rcvhwm=0,recv_sndhwm=0,recv_rcvhwm=1,batch=4']);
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

for (const [pattern, file, transport] of [
  ['PUBSUB', 'perf_pubsub', 'wss'],
  ['DEALER_ROUTER_REQREP', 'perf_dealer_router_reqrep', 'tcp'],
  ['ROUTER_ROUTER_REQREP', 'perf_router_router_reqrep', 'tcp'],
]) {
  test(`single ${pattern} measures valid two-part payloads through its public I/O path`, () => {
    const result = spawnSync(
      process.execPath, [path.join(singleDir, `${file}.js`), 'current', transport, '1024'],
      {
        cwd: packageRoot,
        encoding: 'utf8',
        timeout: 15_000,
        env: {
          ...process.env,
          PERF_PART_COUNT: '2',
          PERF_SINGLE_DURATION_SECONDS: '1',
          PERF_SINGLE_BATCH: '4',
          PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES: '0',
        },
      }
    );
    assert.ifError(result.error);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stderr, /^SOCKET_OPTIONS,send_sndhwm=0,send_rcvhwm=0,recv_sndhwm=0,recv_rcvhwm=0,batch=4$/m);
    const rows = result.stdout.trim().split('\n').map((line) => line.split(','));
    assert.deepEqual(rows.map(([tag, lib, name, medium, size]) => [tag, lib, name, medium, size]),
      Array.from({ length: 5 }, () => ['RESULT', 'current', pattern, transport, '1024']));
    assert.deepEqual(rows.map((row) => row[5]),
      ['throughput', 'bandwidth', 'latency', 'latency_p95', 'latency_p99']);
    assert.ok(rows.every((row) => row.length === 7 && Number.isFinite(Number(row[6]))));
    assert.ok(Number(rows[0][6]) > 0);
    const bandwidth = (Number(rows[0][6]) * 1024 / 1_000_000).toFixed(3);
    assert.equal(rows[1][6], bandwidth);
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
