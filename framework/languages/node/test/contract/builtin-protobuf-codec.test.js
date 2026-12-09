const assert = require('node:assert/strict');
const test = require('node:test');
const protobuf = require('protobufjs');
const { createCodecRegistry } = require('../../packages/framework/dist/contracts/Configuration/RegistrationCodecRegistry');
const payloadCodec = require('../../packages/framework/dist/runtime/messaging/payload-codec');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');

const { root, type } = protobuf.parse(`
  syntax = "proto3";
  package zlink.codec.test;
  message Probe { string text = 1; uint32 number = 2; }
`);
root.resolveAll();
const ProbeType = root.lookupType('zlink.codec.test.Probe');
const Probe = ProbeType.ctor;
const registry = createCodecRegistry(undefined).registeredSerializers;

test('root registry selects generated protobuf classes and matches the protobuf wire golden', () => {
  const value = Probe.create({ text: 'hi', number: 7 });
  const encoded = payloadCodec.encodeFrameworkPayload(value, registry);

  assert.equal(encoded.contentType, 'application/x-protobuf');
  assert.deepEqual([...encoded.message.data()], [0x0a, 0x02, 0x68, 0x69, 0x10, 0x07]);
  assert.deepEqual([...ProbeType.encode(value).finish()], [...encoded.message.data()]);
  const decoded = payloadCodec.decodeFrameworkPayloadMessage(
    encoded.message,
    registry,
    Probe,
    encoded.contentType
  );
  assert.ok(decoded instanceof Probe);
  assert.deepEqual(Probe.toObject(decoded), { text: 'hi', number: 7 });
});

test('plain objects use JSON while protobuf is a default receive content type', () => {
  const encoded = payloadCodec.encodeFrameworkPayload({ text: 'hi', number: 7 }, registry);
  assert.equal(encoded.contentType, 'application/json');
  assert.equal(encoded.message.getString('utf8'), '{"text":"hi","number":7}');

  const protobufBytes = ProbeType.encode({ text: 'reply', number: 2 }).finish();
  const incoming = ZLinkBufferMessage.from(protobufBytes);
  const decoded = payloadCodec.decodeFrameworkPayloadMessage(
    incoming,
    registry,
    Probe,
    'application/x-protobuf'
  );
  assert.ok(decoded instanceof Probe);
  assert.deepEqual(Probe.toObject(decoded), { text: 'reply', number: 2 });
});

test('generated protobuf request, send, and reply payloads round-trip without application codec registration', () => {
  for (const part of ['payload', 'reply']) {
    const outgoing = Probe.create({ text: part, number: 9 });
    const encoded = payloadCodec.encodeFrameworkPayload(outgoing, registry, undefined, part);
    const received = payloadCodec.decodeFrameworkPayloadMessage(
      encoded.message,
      registry,
      Probe,
      encoded.contentType,
      undefined,
      part
    );
    assert.ok(received instanceof Probe);
    assert.deepEqual(Probe.toObject(received), { text: part, number: 9 });
  }
});

test('protobufjs reflection Type declarations resolve their generated message constructor', () => {
  const encoded = payloadCodec.encodeFrameworkPayload(
    Probe.create({ text: 'reflection', number: 1 }),
    registry,
    undefined,
    'payload'
  );
  const decoded = payloadCodec.decodeFrameworkPayloadMessage(
    encoded.message,
    registry,
    ProbeType,
    encoded.contentType
  );
  assert.ok(decoded instanceof Probe);
  assert.equal(decoded.text, 'reflection');
});
