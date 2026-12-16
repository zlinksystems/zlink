'use strict';

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { test } = require('node:test');
const { goldenPath } = require('../../scripts/wire-paths');
const {
  decodeServiceWireRecord,
  encodeServiceWireMessage,
  parseServiceWireMessage,
  validateServiceWireMessage,
  ServiceWireParseError,
  ServiceWireValidationError
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');

function fixture(file, group, name) {
  const golden = JSON.parse(readFileSync(goldenPath(file), 'utf8'));
  return golden[group]
    .find((entry) => entry.name === name)
    .framesHex.map((hex) => Buffer.from(hex, 'hex'));
}

test('relocationData keeps an empty payload frame present and re-encodes the exact head', () => {
  const frames = fixture(
    'relocation-control-v2.json',
    'canonical',
    'relocationDataEmptyPayloadFrame'
  );
  const { value, payload } = decodeServiceWireRecord(frames);
  assert.equal(value.command, 'relocationData');
  assert.equal(payload, frames[1]);
  assert.equal(payload.byteLength, 0);
  assert.deepEqual(encodeServiceWireMessage('ServiceRecord', value), frames[0]);
});

test('relocationData rejects a missing payload frame by rule name', () => {
  const frames = fixture(
    'relocation-control-v2.json',
    'reject',
    'relocationDataDescriptorWithoutFrame'
  );
  assert.throws(() => decodeServiceWireRecord(frames), {
    name: ServiceWireValidationError.name,
    rule: 'payload-descriptor-frame'
  });
});

test('invalid UTF-8 is rejected by the protobuf parser', () => {
  const [bytes] = fixture('protobuf-operation-boundaries-v2.json', 'reject', 'invalid-utf8');
  assert.throws(() => parseServiceWireMessage('SortedText8Vector', bytes), ServiceWireParseError);
});

test('opaque uint64 values keep all bits through the protobufjs boundary', () => {
  const operation = { high: (1n << 64n) - 1n, low: 0n };
  const bytes = encodeServiceWireMessage('OperationId', operation);
  assert.equal(bytes.toString('hex'), '09ffffffffffffffff1000');
  const decoded = parseServiceWireMessage('OperationId', bytes);
  validateServiceWireMessage('OperationId', decoded, {});
  assert.deepEqual(decoded, operation);
});

test('the parser skips unknown fields and merges repeated occurrences of a singular message', () => {
  // Two LivenessProbe submessages and an unknown ServiceRecord field.
  const bytes = Buffer.from('2a0208012a020802a00601', 'hex');
  const { value } = decodeServiceWireRecord([bytes]);
  assert.equal(value.command, 'livenessProbe');
  assert.equal(value.livenessProbe.probeId, 2n);
  assert.equal(encodeServiceWireMessage('ServiceRecord', value).toString('hex'), '2a020802');
});
