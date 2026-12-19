const { allocateRecordBuffer, channelFields, recordBytes } = require('./helpers/framework-record');
const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const serviceGolden = require('../fixtures/service-record-v2-protoc.json');
const wire = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const envelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { runWithFlow } = require('../../packages/framework/dist/runtime/diagnostics/flow-context');

// Literal byte fixtures precede ingress changes. Do not regenerate expectations
// from either encoder: a matching encode/decode bug must still fail this file.
const correlation = '00112233445566778899aabbccddeeff';
const flow = { flowId: '01992176-0000-7000-8000-000000000001', flowOrigin: 'Application' };
const deadline = Date.parse('2026-09-10T00:00:00.000Z');
const requestHeader = Buffer.from('080112046563686f1a044563686f22186170706c69636174696f6e2f6f637465742d73747265616d2a2030303131323233333434353536363737383839396161626263636464656566663218323032362d30392d31305430303a30303a30302e3030305a', 'hex');

function bytes(part) {
  return typeof part === 'string' ? Buffer.from(part) : Buffer.isBuffer(part) ? part : part.data();
}

function messageParts(parts) {
  return parts.map(part => ({ data: () => bytes(part) }));
}

// Build the expected envelope independently of the production codec.
function expectedApplicationFrame(packetName, contentType, payload) {
  const text8 = value => Buffer.concat([Buffer.from([Buffer.byteLength(value)]), Buffer.from(value)]);
  const u32 = value => { const bytes = Buffer.alloc(4); bytes.writeUInt32BE(value); return bytes; };
  const body = Buffer.concat([text8(packetName), text8(contentType), u32(payload.length), payload]);
  return Buffer.concat([Buffer.from([1]), u32(body.length), body]);
}

for (const size of [0, 1, 1024, 4096, 70000]) {
  test(`application frame matches independent bytes for a ${size}-byte body`, () => {
    const source = new Uint8Array(size + 2).fill(0xee);
    const payload = source.subarray(1, size + 1);
    for (let index = 0; index < payload.length; index++) payload[index] = index & 0xff;
    const frame = wire.encodeApplicationPayload({ packetName: '가', contentType: 'c', payload });
    const expected = expectedApplicationFrame('가', 'c', Buffer.from(payload));
    assert.deepEqual(frame, expected);
    const packed = Buffer.alloc(size + 8);
    packed.writeUInt32BE(1, 0);
    packed.writeUInt32BE(size, 4);
    packed.set(payload, 8);
    const multipart = wire.encodeMultipartApplicationPayload([payload], '가', 'c');
    assert.deepEqual(multipart, expectedApplicationFrame('가', 'c', packed));
    source.fill(0x33);
    assert.deepEqual(frame, expected);
    const bad = Buffer.from(expected);
    bad[4] ^= 1;
    assert.throws(() => assert.deepEqual(frame, bad), assert.AssertionError);
  });
}

test('ingress wire golden: node/channel routing headers and terminal reply', () => {
  const service = require('./helpers/route-mesh-wire');
  const descriptor = { packetName: 'P', contentType: 'c' };
  assert.equal(service.encodeNodeSendHeader(descriptor).toString('hex'), serviceGolden.nodeSend);
  assert.equal(service.encodeNodeRequestHeader(1n, descriptor).toString('hex'), serviceGolden.nodeRequest);
  assert.equal(service.encodeChannelSendHeader('echo', descriptor).toString('hex'), serviceGolden.channelSend);
  assert.equal(service.encodeChannelRequestHeader(1n, 'echo', descriptor).toString('hex'), serviceGolden.channelRequest);
  assert.equal(service.encodeReplyHeader(1n, 0, 0, descriptor).toString('hex'), serviceGolden.successReply);
  assert.equal(service.encodeReplyHeader(1n, 104, code.requestProtocolError).toString('hex'), serviceGolden.protocolErrorReply);
});

test('ingress wire golden: multipart packing and direct packing produce identical bytes', () => {
  // Version, body length, text8 packet/content type, payload length, then
  // count + length-prefixed parts. Includes empty and offset binary parts.
  const source = Buffer.from('aabb00ff80cc', 'hex');
  const parts = [source.subarray(2, 5), Buffer.alloc(0), Buffer.from('가')];
  const packed = Buffer.from('000000030000000300ff800000000000000003eab080', 'hex');
  const expected = Buffer.from('010000001e0150016300000016000000030000000300ff800000000000000003eab080', 'hex');
  const legacy = wire.encodeApplicationPayload({ packetName: 'P', contentType: 'c', payload: packed });
  const direct = wire.encodeMultipartApplicationPayload(parts, 'P', 'c');
  assert.deepEqual(legacy, expected);
  assert.deepEqual(direct, expected);
  const decoded = wire.decodeApplicationPayloadView(expected);
  assert.equal(decoded.packetName, 'P');
  assert.equal(decoded.contentType, 'c');
  assert.deepEqual(decoded.payload, packed);
  assert.equal(decoded.payload.buffer, expected.buffer);
  assert.equal(decoded.payload.byteOffset, expected.byteOffset + 13);
  source.fill(0);
  assert.deepEqual(direct, expected, 'outbound frame owns its bytes after encode returns');
});

test('ingress wire golden: empty application payload and malformed lengths', () => {
  const expected = Buffer.from('01000000080150016300000000', 'hex');
  assert.deepEqual(wire.encodeApplicationPayload({ packetName: 'P', contentType: 'c', payload: Buffer.alloc(0) }), expected);
  assert.equal(wire.decodeApplicationPayloadView(expected).payload.length, 0);
  const trailing = Buffer.concat([expected, Buffer.from([0])]);
  assert.throws(() => wire.decodeApplicationPayloadView(trailing), /length mismatch/);
  assert.throws(() => wire.decodeApplicationPayloadView(expected.subarray(0, 12)));
});

for (const size of [1024, 4096]) {
  test(`ingress wire: every byte value survives ${size}-byte offset payload and multipart framing`, () => {
    const backing = Buffer.alloc(size + 2, 0xee);
    const payload = backing.subarray(1, size + 1);
    for (let i = 0; i < size; i++) payload[i] = i & 0xff;
    const packed = Buffer.alloc(8 + size);
    packed.writeUInt32BE(1, 0);
    packed.writeUInt32BE(size, 4);
    payload.copy(packed, 8);
    const frame = wire.encodeMultipartApplicationPayload([payload], 'P', 'c');
    assert.equal(frame[0], 1);
    assert.equal(frame.readUInt32BE(1), 16 + size);
    assert.equal(frame.readUInt32BE(9), 8 + size);
    assert.deepEqual(frame.subarray(13), packed);
    assert.deepEqual(frame, wire.encodeApplicationPayload({ packetName: 'P', contentType: 'c', payload: packed }));
    assert.deepEqual(wire.decodeApplicationPayloadView(frame).payload.subarray(8), payload);
  });
}

test('ingress wire golden: channel request header ordering and binary body with tracing Off', () => {
  const body = Buffer.from('00ff80', 'hex');
  const parts = envelope.encodeChannelEnvelopePartsAtDeadline(1, 'echo', 'Echo', body, deadline, undefined, undefined, correlation, false, undefined, allocateRecordBuffer);
  try {
    const [head, payload] = channelFields(parts);
    assert.deepEqual(head, requestHeader);
    assert.deepEqual(payload, body);
    const header = envelope.decodeChannelHeader(messageParts(parts), false, true);
    assert.equal(header.correlationId, correlation);
    assert.equal(header.flowId, undefined);
  } finally {
    envelope.closeMessages(parts);
  }
});

test('ingress wire golden: traced request, reply, error, and metadata retain the existing field layout', () => {
  const parts = runWithFlow(flow, () => envelope.encodeChannelEnvelopePartsAtDeadline(
    1, 'echo', 'Echo', Buffer.from('00ff80', 'hex'), deadline,
    undefined, undefined, correlation, true, new Map([['trace', '가']]), allocateRecordBuffer
  ));
  let reply;
  let error;
  try {
    const expectedRequest = Buffer.from('080112046563686f1a044563686f22186170706c69636174696f6e2f6f637465742d73747265616d2a2030303131323233333434353536363737383839396161626263636464656566663218323032362d30392d31305430303a30303a30302e3030305a4a2430313939323137362d303030302d373030302d383030302d30303030303030303030303150036a0c0a0574726163651203eab080', 'hex');
    assert.deepEqual(channelFields(parts)[0], expectedRequest);
    assert.deepEqual(channelFields(parts)[1], Buffer.from('00ff80', 'hex'));
    const header = envelope.decodeChannelHeader(messageParts(parts), true, true);
    assert.equal(header.flowOrigin, 'Application');
    assert.equal(header.metadata.trace, '가');
    reply = envelope.encodeChannelReplyParts(header, Buffer.from('80ff00', 'hex'), undefined, allocateRecordBuffer);
    assert.deepEqual(channelFields(reply)[0], Buffer.from('080212046563686f1a044563686f22186170706c69636174696f6e2f6f637465742d73747265616d2a2030303131323233333434353536363737383839396161626263636464656566664a2430313939323137362d303030302d373030302d383030302d3030303030303030303030315003', 'hex'));
    assert.deepEqual(channelFields(reply)[1], Buffer.from('80ff00', 'hex'));
    error = envelope.encodeChannelErrorReplyParts(header, new Error('bad "value"'), undefined, allocateRecordBuffer);
    assert.deepEqual(channelFields(error)[0], Buffer.from('080512046563686f1a044563686f22106170706c69636174696f6e2f6a736f6e2a2030303131323233333434353536363737383839396161626263636464656566663a10696e7465726e616c5f6661696c757265420b626164202276616c7565224a2430313939323137362d303030302d373030302d383030302d3030303030303030303030315003', 'hex'));
    assert.deepEqual(channelFields(error)[1], Buffer.from('null'));
  } finally {
    envelope.closeMessages(parts);
    if (reply) envelope.closeMessages(reply);
    if (error) envelope.closeMessages(error);
  }
});
