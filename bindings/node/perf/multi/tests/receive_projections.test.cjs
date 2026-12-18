// SPDX-License-Identifier: MPL-2.0

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const test = require('node:test');
const { runInThisContext } = require('node:vm');

const runner = require.resolve('../../../dist-tools/perf/multi/perf_multi_socket_reqrep');
const source = readFileSync(runner, 'utf8');

test('REQREP validates empty tails without projecting them as Buffers', () => {
  const load = runInThisContext(
    `(require, module, exports) => {${source}\nreturn measurementPayload;}`,
    { filename: runner }
  );
  const measurementPayload = load(createRequire(runner), { exports: {} }, {});
  const body = {};
  let reads = 0;
  const tail = {
    size: () => 0,
    data() { reads++; return Buffer.alloc(0); }
  };
  for (let index = 0; index < 8; index++) {
    assert.equal(measurementPayload([body, tail]), body);
  }
  assert.equal(measurementPayload([body, { size: () => 1, data: () => Buffer.from('x') }]), null);
  assert.equal(reads, 0);
});
