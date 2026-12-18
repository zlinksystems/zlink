// SPDX-License-Identifier: MPL-2.0

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const test = require('node:test');

test('REQREP active completion polls skip the unused event projection', () => {
  const source = readFileSync(require.resolve('../../../dist-tools/perf/multi/perf_multi_socket_reqrep'), 'utf8');
  const activePoll = source.match(/(\w+)\(completionPoller, completionEvents, waitMs\)/);
  assert.ok(activePoll);
  const wait = require('../../../dist-tools/perf/multi/perf_multi_runtime')[activePoll[1]];
  let polls = 0;
  let reads = 0;
  const poller = { wait() { polls++; return 1; } };
  const read = () => ++reads;
  const events = { sourceKind: read, slot: read, revents: read, fd: read };
  for (let index = 0; index < 8; index++) wait(poller, events, 0);
  assert.equal(polls, 8);
  assert.equal(reads, 0);
});
