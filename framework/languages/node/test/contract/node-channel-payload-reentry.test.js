'use strict';
// SPDX-License-Identifier: Elastic-2.0

const assert = require('node:assert/strict');
const test = require('node:test');
const path = require('node:path');

const dist = path.resolve(__dirname, '../../packages/framework/dist');
const envelope = require(`${dist}/runtime/channels/channel-envelope`);

const REQUEST = 1;
const COMMAND = 3;

function request(payload, tenant = 'north') {
  return envelope.encodeChannelRecordBufferAtDeadline(
    REQUEST,
    'outer',
    'Outer',
    payload,
    Date.parse('2026-09-10T00:00:00.005Z'),
    undefined,
    undefined,
    '00112233445566778899aabbccddeeff',
    false,
    new Map([['tenant', tenant]])
  );
}

function send() {
  return envelope.encodeChannelRecordBufferAtDeadline(
    COMMAND,
    'inner',
    'Inner',
    Buffer.from('inner'),
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    new Map()
  );
}

test('a send from inside payload data() carries only its own header', () => {
  const innerAlone = send();
  const outerAlone = request(Buffer.from('outer'));
  let inner;
  const outer = request({
    data() {
      inner = send();
      return Buffer.from('outer');
    }
  });
  assert.deepEqual(inner, innerAlone);
  assert.deepEqual(outer, outerAlone);
});

test('a payload whose data() throws leaves the next record intact', () => {
  const expected = send();
  const failure = new Error('data failed');
  assert.throws(
    () =>
      request({
        data() {
          throw failure;
        }
      }),
    (error) => error === failure
  );
  assert.deepEqual(send(), expected);
});

test('metadata over its limit is rejected before the payload is read', () => {
  let reads = 0;
  const payload = {
    data() {
      reads += 1;
      return Buffer.from('outer');
    }
  };
  assert.throws(() => request(payload, 'v'.repeat(1100)), { name: 'ZLinkConfigurationException' });
  assert.equal(reads, 0);
});
