'use strict';
// SPDX-License-Identifier: Elastic-2.0

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { rawMeshFixture } = require('./fixtures/raw-mesh-binding');
const {
  decodeServiceWireRecord,
  encodeServiceRecord,
  encodeServiceWireFields,
  encodeServiceWireMessage
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  decodeChannelEnvelope,
  encodeChannelEnvelopePartsAtDeadline
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { decodeRecord } = require('../../packages/framework/dist/runtime/foundation/record-envelope');
const { allocateRecordBuffer, recordBytes } = require('./helpers/framework-record');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');

function record(kind, head, payload = Buffer.alloc(0)) {
  const prefix = Buffer.alloc(5);
  prefix[0] = kind;
  prefix.writeUInt32BE(head.length, 1);
  return Buffer.concat([prefix, head, payload]);
}

test('ServiceRecord encodes absence, empty payload, and payload bytes in one part', () => {
  for (const payload of [undefined, Buffer.alloc(0), Buffer.from([1, 2, 3])]) {
    const [command, body] = payload === undefined
      ? ['livenessProbe', { probeId: 1n }]
      : ['nodeSend', { payloadDescriptor: { packetName: 'Echo', contentType: 'application/octet-stream' } }];
    const head = encodeServiceWireMessage('ServiceRecord', { [command]: body });
    const parts = encodeServiceWireFields(payload === undefined
      ? [encodeServiceRecord(command, body)]
      : [encodeServiceRecord(command, body), payload]);
    assert.deepEqual(parts, [record(1, head, payload)]);
    const wire = parts[0];
    const decoded = decodeRecord(parts, 1);
    assert.deepEqual(decoded.head, head);
    assert.deepEqual(decoded.payload, payload ?? Buffer.alloc(0));
    assert.equal(decoded.head.buffer, wire.buffer);
    assert.equal(decoded.head.byteOffset, wire.byteOffset + 5);
    assert.equal(decoded.payload.buffer, wire.buffer);
    assert.equal(decoded.payload.byteOffset, wire.byteOffset + 5 + head.length);
  }
});

test('RouteMesh sends one Core part for an application ServiceRecord', async () => {
  let submitted;
  const fixture = rawMeshFixture({}, {
    async send(_target, parts) {
      submitted = parts;
    }
  });
  try {
    const payload = Buffer.from([0, 255]);
    const head = encodeServiceRecord('nodeSend', {
      payloadDescriptor: { packetName: 'Echo', contentType: 'application/octet-stream' }
    });
    assert.equal(await fixture.runtime.sendService('peer', [head, payload]), true);
    assert.deepEqual(submitted.map(recordBytes), [record(1, head, payload)]);
  } finally {
    fixture.runtime.close();
  }
});

test('packed channel multipart writes once into the submitted ServiceRecord', async () => {
  const { packedMultipartWriter } = require(
    '../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec'
  );
  const parts = encodeChannelEnvelopePartsAtDeadline(
    1, 'echo', 'Echo', { answer: '한글' }, undefined, undefined, undefined, undefined, false, undefined, true
  );
  const writer = packedMultipartWriter(parts);
  assert.ok(writer);
  let submitted;
  const fixture = rawMeshFixture({}, { async send(_target, wire) { submitted = wire; } });
  try {
    const head = encodeServiceRecord('nodeSend', {
      payloadDescriptor: { packetName: 'ZLinkFrameworkMultipart', contentType: 'application/x-zlink-multipart' }
    });
    assert.equal(await fixture.runtime.sendService('peer', [head, writer]), true);
    const { payload } = decodeRecord(submitted, 1);
    const retained = parts[0];
    assert.equal(retained.buffer, recordBytes(submitted[0]).buffer);
    assert.equal(retained.byteOffset, payload.byteOffset);
    assert.deepEqual(retained, payload);
  } finally {
    fixture.runtime.close();
  }
});

test('ChannelHeader carries payload bytes, including zero bytes, in the same part', () => {
  for (const [payload, expected] of [
    [Buffer.from([1, 2, 3]), Buffer.from([1, 2, 3])],
    [Buffer.alloc(0), Buffer.alloc(0)],
    [{ body: '한글' }, Buffer.from('{"body":"한글"}')]
  ]) {
    const parts = encodeChannelEnvelopePartsAtDeadline(
      1, 'echo', 'Echo', payload, undefined, undefined, undefined, undefined, false, undefined, allocateRecordBuffer
    );
    assert.equal(parts.length, 1);
    const wire = parts[0].data();
    assert.equal(wire[0], 2);
    assert.deepEqual(wire.subarray(5 + wire.readUInt32BE(1)), expected);
    const decoded = decodeChannelEnvelope([ZLinkBufferMessage.fromOwned(wire)], undefined, true, true);
    assert.deepEqual(decoded.payload, expected);
    assert.equal(decoded.payload.buffer, wire.buffer);
    assert.equal(decoded.payload.byteOffset, wire.byteOffset + 5 + wire.readUInt32BE(1));
  }
});

for (const [name, parts] of [
  ['multiple parts', [record(1, Buffer.from('2a020801', 'hex')), Buffer.alloc(0)]],
  ['short prefix', [Buffer.from('01000000', 'hex')]],
  ['unknown kind', [record(3, Buffer.alloc(0))]],
  ['overlong head', [Buffer.from('0100000001', 'hex')]]
]) {
  test(`record codec rejects ${name}`, () => {
    assert.throws(() => decodeServiceWireRecord(parts), /record/i);
    assert.throws(() => decodeChannelEnvelope(parts.map((part) => ZLinkBufferMessage.from(part)), undefined, true, true), /record/i);
  });
}
