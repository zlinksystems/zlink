const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const test = require('node:test');
const { logs, SeverityNumber } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const esbuild = require('esbuild');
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

test('payload codec round-trips generated protobuf payload and reply parts without application codec registration', () => {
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

test('decoded protobuf byte fields own exactly their bytes after the input is released', () => {
  const type = protobuf.parse(`
    syntax = "proto3";
    message Nested { bytes data = 1; }
    message BytesProbe {
      bytes data = 1;
      Nested nested = 2;
      repeated bytes repeated = 3;
      map<string, bytes> mapped = 4;
    }
  `).root.lookupType('BytesProbe');
  const wire = type.encode({
    data: [1, 2], nested: { data: [3] }, repeated: [[4, 5, 6]], mapped: { key: [7] }
  }).finish();
  const receiveStorage = Buffer.alloc(wire.length + 32, 0xff);
  const input = receiveStorage.subarray(16, 16 + wire.length);
  input.set(wire);
  const message = ZLinkBufferMessage.fromOwned(input);

  const decoded = payloadCodec.decodeFrameworkPayloadMessage(
    message, registry, type.ctor, 'application/x-protobuf'
  );
  assert.ok(decoded instanceof type.ctor);
  const fields = [decoded.data, decoded.nested.data, decoded.repeated[0], decoded.mapped.key];
  assert.deepEqual(fields.map((field) => field.buffer === receiveStorage.buffer), [false, false, false, false]);
  assert.deepEqual(fields.map((field) => field.buffer.byteLength), [2, 1, 3, 1]);
  assert.deepEqual(fields.map((field) => field.byteOffset), [0, 0, 0, 0]);
  decoded.data[0] = 9;
  assert.deepEqual([...input], [...wire]);
  message.close();
  input.fill(0);
  assert.deepEqual(fields.map((field) => [...field]), [[9, 2], [3], [4, 5, 6], [7]]);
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

function createPbjsFixture(t) {
  const directory = fs.mkdtempSync(path.join(__dirname, '../../node_modules/.protobufjs-pbjs-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const schema = path.join(directory, 'probe.proto');
  fs.writeFileSync(schema, `
    syntax = "proto3";
    package zlink.codec.generated;
    message Probe { string text = 1; uint32 number = 2; }
    message GetStatusRequest {}
  `);
  return (filename, options = []) => {
    const output = path.join(directory, filename);
    execFileSync(process.execPath, [protobufCli, '-t', 'static-module', '-w', 'commonjs', ...options, '-o', output, schema]);
    return output;
  };
}

test('pbjs classes with the four supported generation option sets use the built-in codec', (t) => {
  const generate = createPbjsFixture(t);
  const optionSets = [
    [],
    ['--no-verify'],
    ['--no-convert'],
    ['--no-create']
  ];
  for (const [index, options] of optionSets.entries()) {
    const output = generate(`probe-${index}.js`, options);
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

test('an empty pbjs static-module message selects Protobuf and emits zero wire bytes', (t) => {
  const output = createPbjsFixture(t)('empty.js');
  const { GetStatusRequest } = require(output).zlink.codec.generated;
  const encoded = payloadCodec.encodeFrameworkPayload(new GetStatusRequest(), registry);

  assert.equal(encoded.contentType, 'application/x-protobuf');
  assert.deepEqual([...encoded.message.data()], []);
});

test('a bundled and minified pbjs static-module class uses the built-in codec', (t) => {
  const output = createPbjsFixture(t)('unminified.js');
  const minified = path.join(path.dirname(output), 'minified.js');
  esbuild.buildSync({
    entryPoints: [output],
    outfile: minified,
    bundle: true,
    minify: true,
    platform: 'node',
    format: 'cjs'
  });
  const { Probe: MinifiedProbe, GetStatusRequest } = require(minified).zlink.codec.generated;
  const encoded = payloadCodec.encodeFrameworkPayload(new MinifiedProbe({ text: 'hi', number: 7 }), registry);

  assert.equal(encoded.contentType, 'application/x-protobuf');
  assert.deepEqual([...encoded.message.data()], [0x0a, 0x02, 0x68, 0x69, 0x10, 0x07]);
  const decoded = payloadCodec.decodeFrameworkPayloadMessage(encoded.message, registry, MinifiedProbe, encoded.contentType);
  assert.ok(decoded instanceof MinifiedProbe);
  assert.equal(decoded.text, 'hi');
  assert.equal(decoded.number, 7);

  const empty = payloadCodec.encodeFrameworkPayload(new GetStatusRequest(), registry);
  assert.equal(empty.contentType, 'application/x-protobuf');
  assert.deepEqual([...empty.message.data()], []);
});

test('ordinary classes with static encode and decode stay on the JSON fallback', () => {
  const probedValues = [];
  class OrdinaryMessage {
    static encode(value) {
      probedValues.push(value);
      throw new Error('ordinary encode cannot handle an empty instance');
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
  assert.equal(probedValues.length, 1);
  assert.ok(probedValues[0] instanceof OrdinaryMessage);
  assert.deepEqual(Object.keys(probedValues[0]), []);
});

test('a failed Writer probe warns once per class across repeated selections and registries', (t) => {
  const warnings = [];
  const provider = new LoggerProvider({ processors: [{
    onEmit(record) { warnings.push(record); },
    forceFlush() { return Promise.resolve(); },
    shutdown() { return Promise.resolve(); }
  }] });
  logs.setGlobalLoggerProvider(provider);
  t.after(async () => {
    logs.disable();
    await provider.shutdown();
  });

  let encodeCalls = 0;
  function encode() {
    encodeCalls += 1;
    return { finish: () => new Uint8Array() };
  }
  function decode() {
    assert.fail('codec selection must not call application decode');
  }
  class FirstDto {
    static encode = encode;
    static decode = decode;
  }
  class SecondDto {
    static encode = encode;
    static decode = decode;
  }
  const anotherRegistry = createCodecRegistry(undefined).registeredSerializers;
  const fullRegistry = createCodecRegistry(undefined).registeredSerializers;
  for (let index = 0; index < 1024; index++) {
    assert.equal(payloadCodec.selectSerializer(undefined, fullRegistry, class {}), undefined);
  }
  for (const messageRegistry of [fullRegistry, fullRegistry, registry, registry, anotherRegistry]) {
    for (const value of [new FirstDto(), new SecondDto()]) {
      const encoded = payloadCodec.encodeFrameworkPayload(value, messageRegistry);
      assert.equal(encoded.contentType, 'application/json');
      assert.equal(encoded.message.getString('utf8'), '{}');
    }
  }

  assert.equal(encodeCalls, 2);
  assert.deepEqual(warnings.map(record => [
    record.instrumentationScope.name,
    record.eventName,
    record.severityNumber,
    record.attributes.declared_type
  ]), [
    ['@zlink-systems/framework', 'zlink.runtime.codec.protobuf_detection_failed', SeverityNumber.WARN, 'FirstDto'],
    ['@zlink-systems/framework', 'zlink.runtime.codec.protobuf_detection_failed', SeverityNumber.WARN, 'SecondDto']
  ]);
});
