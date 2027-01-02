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
  decodeChannelHeader,
  decodeChannelPayload,
  decodeChannelReply,
  encodeChannelEnvelopePartsAtDeadline,
  encodeChannelRecordBufferAtDeadline,
  encodeChannelReplyParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  decodeRecord
} = require('../../packages/framework/dist/runtime/foundation/record-envelope');
const { recordBytes } = require('./helpers/framework-record');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');

function record(kind, head, payload = Buffer.alloc(0)) {
  const prefix = Buffer.alloc(5);
  prefix[0] = kind;
  prefix.writeUInt32BE(head.length, 1);
  return Buffer.concat([prefix, head, payload]);
}

test('ServiceRecord encodes absence, empty payload, and payload bytes in one part', () => {
  for (const payload of [undefined, Buffer.alloc(0), Buffer.from([1, 2, 3])]) {
    const [command, body] =
      payload === undefined
        ? ['livenessProbe', { probeId: 1n }]
        : [
            'nodeSend',
            { payloadDescriptor: { packetName: 'Echo', contentType: 'application/octet-stream' } }
          ];
    const head = encodeServiceWireMessage('ServiceRecord', { [command]: body });
    const parts = encodeServiceWireFields(
      payload === undefined
        ? [encodeServiceRecord(command, body)]
        : [encodeServiceRecord(command, body), payload]
    );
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
  const fixture = rawMeshFixture(
    {},
    {
      async send(_target, parts) {
        submitted = parts;
      }
    }
  );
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

test('temporary record storage can be reused without changing the queued frame', () => {
  const {
    encodeChannelMultipartApplicationPayload,
    packedMultipartWriter
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  const parts = encodeChannelMultipartApplicationPayload(Buffer.of(4), 1, Buffer.of(5));
  assert.deepEqual(Object.keys(parts), ['0']);
  const writer = packedMultipartWriter(parts);
  const scratch = Buffer.alloc(writer.byteLength);
  writer.writeTo(scratch, 0);
  const expected = Buffer.from(scratch);
  scratch.fill(0);
  assert.deepEqual(parts[0], expected);
});

test('queued channel requests retain their own headers when submitted out of order', () => {
  const {
    packedMultipartWriter,
    decodeMultipartParts
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  const pack = (channel) =>
    encodeChannelEnvelopePartsAtDeadline(
      1,
      channel,
      'Echo',
      Buffer.from('body'),
      undefined,
      undefined,
      undefined,
      undefined,
      false,
      undefined,
      true
    );
  const first = pack('first');
  const second = pack('second');
  const submit = (parts, head) => encodeServiceWireFields([head, packedMultipartWriter(parts)]);
  const head = Buffer.from([1]);
  for (const [parts, channel] of [
    [second, 'second'],
    [first, 'first']
  ]) {
    const sent = submit(parts, head);
    const { payload } = decodeRecord(sent, 1);
    const [header, body] = decodeMultipartParts(payload, (bytes) => bytes);
    assert.equal(header.includes(Buffer.from(channel)), true);
    assert.equal(body.toString(), 'body');
    const snapshot = Buffer.from(recordBytes(sent[0]));
    const next = submit(parts, Buffer.from([2]));
    assert.deepEqual(decodeRecord(next, 1).head, Buffer.from([2]));
    assert.deepEqual(recordBytes(sent[0]), snapshot);
  }
  const largeHead = Buffer.alloc(512, 3);
  const oversized = submit(first, largeHead);
  assert.deepEqual(recordBytes(oversized[0]), record(1, largeHead, first[0]));
});

test('packed channel multipart writes once into the submitted ServiceRecord', async () => {
  const {
    packedMultipartWriter
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  const parts = encodeChannelEnvelopePartsAtDeadline(
    1,
    'echo',
    'Echo',
    { answer: '한글' },
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    true
  );
  const writer = packedMultipartWriter(parts);
  assert.ok(writer);
  let submitted;
  const fixture = rawMeshFixture(
    {},
    {
      async send(_target, wire) {
        submitted = wire;
      }
    }
  );
  try {
    const head = encodeServiceRecord('nodeSend', {
      payloadDescriptor: {
        packetName: 'ZLinkFrameworkMultipart',
        contentType: 'application/x-zlink-multipart'
      }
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
      1,
      'echo',
      'Echo',
      payload,
      undefined,
      undefined,
      undefined,
      undefined,
      false,
      undefined,
      'record'
    );
    assert.equal(parts.length, 1);
    const wire = parts[0];
    assert.equal(wire[0], 2);
    assert.deepEqual(wire.subarray(5 + wire.readUInt32BE(1)), expected);
    const decoded = decodeChannelEnvelope(
      [ZLinkBufferMessage.fromOwned(wire)],
      undefined,
      true,
      true
    );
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
    assert.throws(
      () =>
        decodeChannelEnvelope(
          parts.map((part) => ZLinkBufferMessage.from(part)),
          undefined,
          true,
          true
        ),
      /record/i
    );
  });
}

test('encodeChannelRecordBufferAtDeadline matches owned record bytes across payload kinds and sizes', () => {
  const emptyMeta = new Map();
  const withMeta = new Map([
    ['b', '2'],
    ['a', '1']
  ]);
  const codecs = { serializers: new Map() };
  const corrId = '00112233445566778899aabbccddeeff';
  const deadline = 2000000000000;
  const cases = [
    ['command-ascii-json', 3, { seq: 1, body: 'x'.repeat(1000) }, undefined, undefined, emptyMeta],
    ['request-utf8-json', 1, { text: '한글😀테스트'.repeat(50) }, deadline, corrId, withMeta],
    ['command-empty-binary', 3, Buffer.alloc(0), undefined, undefined, emptyMeta],
    ['request-binary-1k', 1, Buffer.alloc(1024, 0x5a), deadline, corrId, emptyMeta],
    ['command-oversized-json', 3, { body: 'a'.repeat(70000) }, undefined, undefined, emptyMeta],
    ['request-oversized-utf8', 1, { body: '한'.repeat(24000) }, deadline, corrId, emptyMeta],
    ['command-oversized-binary', 3, Buffer.alloc(70000, 0x33), undefined, undefined, emptyMeta]
  ];

  for (const [label, kind, payload, dl, corr, meta] of cases) {
    const ownedParts = encodeChannelEnvelopePartsAtDeadline(
      kind,
      'bench',
      'Echo',
      payload,
      dl,
      undefined,
      codecs,
      corr,
      false,
      meta,
      'record'
    );
    const transient = encodeChannelRecordBufferAtDeadline(
      kind,
      'bench',
      'Echo',
      payload,
      dl,
      undefined,
      codecs,
      corr,
      false,
      meta
    );
    assert.deepEqual(transient, ownedParts[0], `${label} record bytes must match exactly`);

    const snapshot = Buffer.from(transient);
    const env = decodeChannelEnvelope([], undefined, false, true, snapshot);
    const decoded = decodeChannelPayload(env, codecs);
    assert.deepEqual(decoded, payload, `${label} decoded payload must roundtrip`);
    assert.deepEqual(
      decodeChannelHeader([ZLinkBufferMessage.fromOwned(snapshot)], false, true),
      env.header,
      `${label} decodeChannelHeader record mode must match`
    );
  }
});

test('transient record buffer reuses scratch safely while reply records remain owned', () => {
  const emptyMeta = new Map();
  const codecs = { serializers: new Map() };
  const firstTransient = encodeChannelRecordBufferAtDeadline(
    3,
    'bench',
    'Echo',
    { seq: 1, body: 'first' },
    undefined,
    undefined,
    codecs,
    undefined,
    false,
    emptyMeta
  );
  const firstSnapshot = Buffer.from(firstTransient);
  const secondTransient = encodeChannelRecordBufferAtDeadline(
    3,
    'bench',
    'Echo',
    { seq: 2, body: 'second' },
    undefined,
    undefined,
    codecs,
    undefined,
    false,
    emptyMeta
  );
  const secondSnapshot = Buffer.from(secondTransient);
  assert.equal(firstTransient.buffer, secondTransient.buffer);
  assert.deepEqual(
    decodeChannelPayload(decodeChannelEnvelope([], undefined, false, true, firstSnapshot), codecs),
    { seq: 1, body: 'first' }
  );
  assert.deepEqual(
    decodeChannelPayload(decodeChannelEnvelope([], undefined, false, true, secondSnapshot), codecs),
    { seq: 2, body: 'second' }
  );

  const oversized = encodeChannelRecordBufferAtDeadline(
    3,
    'bench',
    'Echo',
    Buffer.alloc(70000, 0x2a),
    undefined,
    undefined,
    codecs,
    undefined,
    false,
    emptyMeta
  );
  assert.notEqual(oversized.buffer, secondTransient.buffer);

  // Server replies can be queued during backpressure, so each reply must own its Buffer.
  const reqWire = Buffer.from(
    encodeChannelRecordBufferAtDeadline(
      1,
      'bench',
      'Echo',
      { seq: 1 },
      2000000000000,
      undefined,
      codecs,
      '00112233445566778899aabbccddeeff',
      false,
      emptyMeta
    )
  );
  const reqHeader = decodeChannelEnvelope([], undefined, false, true, reqWire).header;
  const reply1 = encodeChannelReplyParts(reqHeader, { ok: 1, text: '하나' }, codecs, 'record');
  const reply2 = encodeChannelReplyParts(reqHeader, { ok: 2, text: '둘' }, codecs, 'record');
  assert.notEqual(
    reply1[0].buffer === reply2[0].buffer && reply1[0].byteOffset === reply2[0].byteOffset,
    true
  );
  assert.deepEqual(
    decodeChannelReply([ZLinkBufferMessage.fromOwned(reply1[0])], codecs, undefined, 'Echo', true),
    { ok: 1, text: '하나' }
  );
  assert.deepEqual(
    decodeChannelReply([ZLinkBufferMessage.fromOwned(reply2[0])], codecs, undefined, 'Echo', true),
    { ok: 2, text: '둘' }
  );

  const binReply = encodeChannelReplyParts(reqHeader, Buffer.from([9, 8, 7]), codecs, 'record');
  assert.deepEqual(
    decodeChannelReply(
      [ZLinkBufferMessage.fromOwned(binReply[0])],
      codecs,
      undefined,
      'Echo',
      true
    ),
    Buffer.from([9, 8, 7])
  );
  const emptyBinReply = encodeChannelReplyParts(reqHeader, Buffer.alloc(0), codecs, 'record');
  assert.equal(
    decodeChannelReply(
      [ZLinkBufferMessage.fromOwned(emptyBinReply[0])],
      codecs,
      undefined,
      'Echo',
      true
    ),
    undefined
  );
});
