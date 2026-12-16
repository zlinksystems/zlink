// SPDX-License-Identifier: MPL-2.0
'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { withBatchReceiver } = require('../../../dist-tools/perf/single/perf_single_common');
const metrics = require('../../../dist-tools/perf/common/perf_measurement');

test('a valid active sample needs both the send and receive inside the window', async () => {
  const collector = metrics.createMetricCollector({
    runId: 1, msgSize: 64, activeStartNs: 10n, activeStopNs: 20n
  });
  const payload = metrics.createPayload(64);
  for (const [sentTsNs, received] of [[9n, 11n], [10n, 19n], [11n, 20n]]) {
    metrics.stampPayload(payload, { phase: 1, runId: 1, msgSize: 64, sentTsNs });
    collector.recordPayload(payload, received);
  }
  const result = await collector.finish();
  assert.deepEqual(result.latenciesNs, [9]);
});

test('first receive and completion waits share one absolute deadline, rounded down', async t => {
  const saved = process.env.PERF_SINGLE_RCVTIMEO_MS;
  process.env.PERF_SINGLE_RCVTIMEO_MS = '100';
  t.after(() => {
    if (saved === undefined) delete process.env.PERF_SINGLE_RCVTIMEO_MS;
    else process.env.PERF_SINGLE_RCVTIMEO_MS = saved;
  });
  let now = 1n;
  t.mock.method(process.hrtime, 'bigint', () => now);
  const receiver = { options: { recvTimeout: -1 } };
  const deadline = 10_000_000n;
  const waits = [];
  const binding = require('@zlink-systems/zlink');
  let expiration;
  t.mock.method(binding, 'createTimer', () => ({
    start(ns, count) {
      assert.equal(count, 1n);
      expiration = now + ns;
    },
    close() {}
  }));
  t.mock.method(binding, 'createPoller', () => ({
    add() {},
    wait(_events, timeout) {
      assert.equal(timeout, -1);
      assert.equal(expiration, deadline);
      now = expiration;
    },
    close() {}
  }));
  await withBatchReceiver(receiver, flags => {
    if (flags === binding.RecvFlags.DontWait) return false;
    waits.push(receiver.options.recvTimeout);
    return true;
  }, async (first, rest, timeout) => {
    assert.equal(timeout(deadline), 109);
    first(deadline);
    now = 25_000_001n;
    rest(1, deadline);
    now += 84_000_000n;
    assert.equal(timeout(deadline), 0);
    assert.throws(() => rest(2, deadline), /timed out/);
  });
  assert.deepEqual(waits, [100, 84]);
  assert.equal(receiver.options.recvTimeout, -1);
});

test('single accepts only positive integer durations in the C range', () => {
  const { singleDurationSeconds } = require('../../../dist-tools/perf/common/perf_args');
  assert.equal(singleDurationSeconds(1), 1);
  for (const duration of [0, 0.1, NaN, 2 ** 31]) {
    assert.throws(() => singleDurationSeconds(duration), /positive integer/);
  }
});
