const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const test = require('node:test');
const protobuf = require('protobufjs');
const protobufCli = require.resolve('protobufjs-cli/bin/pbjs');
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

test('Reflection Types from a second protobufjs installation are recognized structurally', () => {
  const otherProtobuf = require('../../node_modules/protobufjs-alt');
  const otherRoot = otherProtobuf.parse(`
    syntax = "proto3";
    package zlink.codec.test;
    message Probe { string text = 1; uint32 number = 2; }
  `).root;
  otherRoot.resolveAll();
  const otherType = otherRoot.lookupType('zlink.codec.test.Probe');
  const value = otherType.ctor.create({ text: 'second-copy', number: 3 });

  const encoded = payloadCodec.encodeFrameworkPayload(value, registry);
  assert.equal(encoded.contentType, 'application/x-protobuf');
  const decoded = payloadCodec.decodeFrameworkPayloadMessage(
    encoded.message,
    registry,
    otherType,
    encoded.contentType
  );
  assert.ok(decoded instanceof otherType.ctor);
  assert.equal(decoded.text, 'second-copy');
});

test('pbjs classes with the four supported generation option sets use the built-in codec', (t) => {
  const directory = fs.mkdtempSync(path.join(__dirname, '../../node_modules/.protobufjs-pbjs-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const schema = path.join(directory, 'probe.proto');
  fs.writeFileSync(schema, `
    syntax = "proto3";
    package zlink.codec.generated;
    message Probe { string text = 1; uint32 number = 2; }
  `);

  const optionSets = [
    [],
    ['--no-verify'],
    ['--no-convert'],
    ['--no-create']
  ];
  for (const [index, options] of optionSets.entries()) {
    const output = path.join(directory, `probe-${index}.js`);
    execFileSync(process.execPath, [protobufCli, '-t', 'static-module', '-w', 'commonjs', ...options, '-o', output, schema]);
    const generated = require(output).zlink.codec.generated.Probe;
    const value = typeof generated.create === 'function'
      ? generated.create({ text: `option-${index}`, number: index })
      : new generated({ text: `option-${index}`, number: index });
    const encoded = payloadCodec.encodeFrameworkPayload(value, registry);

    assert.equal(encoded.contentType, 'application/x-protobuf', options.join(' ') || 'default pbjs output');
    const decoded = payloadCodec.decodeFrameworkPayloadMessage(
      encoded.message,
      registry,
      generated,
      encoded.contentType
    );
    assert.ok(decoded instanceof generated);
    assert.equal(decoded.text, `option-${index}`);
  }
});

test('ordinary classes with static encode and decode stay on the JSON fallback', () => {
  class OrdinaryMessage {
    static encode() {
      throw new Error('codec selection must not call application encode');
    }

    static decode() {
      throw new Error('codec selection must not call application decode');
    }

    constructor() {
      this.text = 'ordinary';
    }
  }

  const value = new OrdinaryMessage();
  const encoded = payloadCodec.encodeFrameworkPayload(value, registry);
  assert.equal(encoded.contentType, 'application/json');
  assert.equal(encoded.message.getString('utf8'), '{"text":"ordinary"}');
});
