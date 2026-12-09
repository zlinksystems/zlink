'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  targetRate,
  SharedSchedule,
  MAX_BURST_PER_SENDER,
  latencySampleNs
} = require('../../../dist-tools/perf/multi/perf_multi_pubsub_measurement');
const { forwardMultiPhase } = require('../../../dist-tools/perf/multi/perf_multi_orchestrator');

test('multi paced policy matches the C target rate and shared epoch schedule', () => {
  assert.equal(targetRate(800, 10), 64);
  assert.equal(MAX_BURST_PER_SENDER, 64);
  const schedule = new SharedSchedule(1_000_000_000n, 64);
  assert.equal(schedule.nextNs(), 1_000_000_000n);
  schedule.accepted();
  assert.equal(schedule.nextNs(), 1_015_625_000n);
});

test('routed echo samples latency only from the paced phase', () => {
  const epochNs = 1_000_000_000n;
  const sampleStartNs = 1_500_000_000n;
  assert.equal(latencySampleNs({ phase: 1, sentTsNs: sampleStartNs }, 1_600_000_000n,
    epochNs, 1_000_000_000n), null);
  assert.equal(latencySampleNs({ phase: 0, sentTsNs: sampleStartNs }, 1_600_000_000n,
    epochNs, 1_000_000_000n), null);
  assert.equal(latencySampleNs({ phase: 3, sentTsNs: sampleStartNs }, 1_600_000_000n,
    epochNs, 1_000_000_000n), 100_000_000n);
  assert.equal(latencySampleNs({ phase: 3, sentTsNs: 2_500_000_000n }, 2_600_000_000n,
    epochNs, 1_000_000_000n), null);
});

test('DEALER_DEALER phases run active, drain, paced, then final drain', () => {
  const sent = [];
  const server = { stdin: { write: (line) => sent.push(['server', line]) } };
  const client = { stdin: { write: (line) => sent.push(['client', line]) } };
  const args = { pattern: 'DEALER_DEALER', msgSize: 64 };
  assert.equal(forwardMultiPhase('PHASE_DRAINED,64,800', 'server', args, server, client), true);
  assert.equal(forwardMultiPhase('PHASE_COMPLETE,64,700', 'server', args, server, client), true);
  assert.deepEqual(sent, [
    ['client', 'PHASE_PACED,64,800\n'],
    ['client', 'PHASE_COMPLETE,64,700\n']
  ]);
});
