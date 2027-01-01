'use strict';

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { test } = require('node:test');
const { serviceRecord } = require('./helpers/framework-record');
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

test('relocationData projects an empty declared payload from the record boundary', () => {
  const [head, empty] = fixture(
    'relocation-control-v2.json', 'canonical', 'relocationDataEmptyPayloadFrame'
  );
  for (const fields of [[head], [head, empty]]) {
    const [record] = serviceRecord(fields);
    const { value, payload } = decodeServiceWireRecord([record]);
    assert.equal(value.command, 'relocationData');
    assert.equal(payload.byteLength, 0);
    assert.equal(payload.buffer, record.buffer);
    assert.equal(payload.byteOffset, record.byteOffset + record.length);
    assert.deepEqual(encodeServiceWireMessage('ServiceRecord', value), head);
  }
});

test('livenessProbe rejects payload bytes without a descriptor by rule name', () => {
  const head = Buffer.from('2a020801', 'hex');
  assert.throws(() => decodeServiceWireRecord(serviceRecord([head, Buffer.from([1])])), {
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
  const value = parseServiceWireMessage('ServiceRecord', bytes);
  assert.equal(value.command, 'livenessProbe');
  assert.equal(value.livenessProbe.probeId, 2n);
  assert.equal(encodeServiceWireMessage('ServiceRecord', value).toString('hex'), '2a020802');
});

test('a later ServiceRecord command replaces the earlier command on the wire', () => {
  const probe = Buffer.from('2a020801', 'hex');
  const reply = Buffer.from('a201080801100122024200', 'hex');
  for (const [previous, last] of [
    [probe, reply],
    [reply, probe]
  ]) {
    const actual = parseServiceWireMessage('ServiceRecord', Buffer.concat([previous, last]));
    assert.deepEqual(actual, parseServiceWireMessage('ServiceRecord', last));
    assert.deepEqual(encodeServiceWireMessage('ServiceRecord', actual), last);
  }
});

test('reply projection preserves absent fields and an explicitly present zero failure code', () => {
  const absent = Buffer.from('a201080801100122024200', 'hex');
  const present = Buffer.from('a2010a08011001180022024200', 'hex');
  for (const bytes of [absent, present]) {
    const value = parseServiceWireMessage('ServiceRecord', bytes);
    assert.equal(Object.hasOwn(value.reply, 'failureCode'), bytes === present);
    assert.equal(value.reply.failureCode, bytes === present ? 0 : undefined);
    assert.equal(value.reply.correlation, 1n);
    assert.equal(value.reply.tail.selectedCase, 'otherwiseCase');
    assert.deepEqual(encodeServiceWireMessage('ServiceRecord', value), bytes);
  }
});
