'use strict';

const { goldenPath } = require('../../scripts/wire-paths');
const assert = require('node:assert/strict');
const test = require('node:test');
const fs = require('node:fs');
const path = require('node:path');

const framework = require('../../packages/framework/dist/internal');
const envelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const payloadCodec = require('../../packages/framework/dist/runtime/messaging/payload-codec');
const creationPayloadCodec = require('../../packages/framework/dist/runtime/messaging/creation-payload-codec');
const frameworkJson = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const { ZLinkStreamFrameMessageFactory } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
const encodedPayloadStorage = require('../../packages/framework/dist/contracts/Common/encoded-payload-storage');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { Message } = require('@zlink-systems/zlink');
const { encodeChannelHeader, decodeChannelHeader: decodeProtobufChannelHeader } = require('./helpers/protobuf-channel-header');

const codecSelectionFixture = JSON.parse(fs.readFileSync(path.resolve(
  __dirname,
  '../../../../runtime/conformance/codec-selection-v1.json'
), 'utf8'));

function fixtureSerializer(name) {
  return {
    serialize(value) {
      return framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify({ name, value })));
    },
    deserialize() {
      return name;
    }
  };
}

test('codec registry normalization consumes the shared conformance fixture', () => {
  assert.equal(codecSelectionFixture.fixture, 'zlink.framework.codec-selection');
  assert.equal(codecSelectionFixture.version, 1);

  for (const scenario of codecSelectionFixture.normalizationScenarios) {
    const builder = new framework.DefaultZLinkCodecRegistryBuilder();
    if (scenario.expectedError !== undefined) {
      assert.throws(
        () => builder.addSerializer(scenario.input, fixtureSerializer(scenario.name)),
        (error) => error instanceof framework.ZLinkConfigurationException
      );
      continue;
    }
    builder.addSerializer(scenario.input, fixtureSerializer(scenario.name));
    assert.deepEqual([...builder.registeredSerializers.keys()], [scenario.expected]);
  }

  const duplicate = codecSelectionFixture.normalizedDuplicateScenario;
  const selected = fixtureSerializer('selected');
  const builder = new framework.DefaultZLinkCodecRegistryBuilder()
    .addSerializer(duplicate.registrationInputs[0], fixtureSerializer('replaced'))
    .addSerializer(duplicate.registrationInputs[1], selected);
  assert.equal(builder.registeredSerializers.size, duplicate.finalEntryCount);
  assert.equal(builder.registeredSerializers.get('application/x-base'), selected);

  let capturedCodecs;
  const registrationOptions = framework.createFrameworkOptions((options) => {
    capturedCodecs = options.codecs();
    capturedCodecs.addSerializer('application/x-startup', fixtureSerializer('startup'));
  });
  const registration = framework.createFrameworkRegistration(registrationOptions);
  capturedCodecs.addSerializer('application/x-late', fixtureSerializer('late'));
  assert.deepEqual([...registration.messageSerializers.keys()], ['application/x-protobuf', 'application/x-startup']);
});

test('codec selection consumes declared-type, priority, fallback, and cache fixture rules', () => {
  class BaseMessage {}
  class DerivedMessage extends BaseMessage {}
  class OtherMessage {}
  class UnregisteredMessage {}
  const messageTypes = { BaseMessage, DerivedMessage, OtherMessage, UnregisteredMessage };
  const extensions = new Map(codecSelectionFixture.extensions.map((extension) => [
    extension.name,
    {
      ...extension,
      serializer: fixtureSerializer(extension.name)
    }
  ]));

  for (const scenario of codecSelectionFixture.sendScenarios) {
    const builder = new framework.DefaultZLinkCodecRegistryBuilder();
    for (const extensionName of scenario.registrationOrder) {
      const extension = extensions.get(extensionName);
      builder.addSerializer(
        extension.contentType,
        extension.serializer,
        (declaredType) => extension.matchesDeclaredTypes.includes(declaredType.name)
      );
    }
    const declaredType = messageTypes[scenario.declaredType];
    const runtimeType = messageTypes[scenario.runtimeType];
    const encoded = payloadCodec.encodeFrameworkPayload(
      framework.ZLinkMessage.from(new runtimeType(), declaredType),
      builder.registeredSerializers
    );
    try {
      assert.equal(encoded.contentType, scenario.expectedContentType);
    } finally {
      encoded.message.close();
    }
  }

  const cache = codecSelectionFixture.cacheScenarios[0];
  const selectorCalls = new Map();
  const cacheBuilder = new framework.DefaultZLinkCodecRegistryBuilder()
    .addSerializer('application/x-cache', fixtureSerializer('cache'), (declaredType) => {
      selectorCalls.set(declaredType, (selectorCalls.get(declaredType) ?? 0) + 1);
      return false;
    });
  const types = Array.from(
    { length: cache.distinctDeclaredTypes },
    (_, index) => ({ [`CacheType${index}`]: class {} })[`CacheType${index}`]
  );
  for (const type of types) {
    assert.equal(payloadCodec.selectSerializer(undefined, cacheBuilder.registeredSerializers, type), undefined);
  }
  assert.equal(payloadCodec.selectSerializer(
    undefined,
    cacheBuilder.registeredSerializers,
    types[0]
  ), undefined);
  assert.equal(payloadCodec.selectSerializer(
    undefined,
    cacheBuilder.registeredSerializers,
    types.at(-1)
  ), undefined);
  assert.equal(selectorCalls.get(types[0]), 1);
  assert.equal(selectorCalls.get(types.at(-1)), 2);
});

test('codec selection keeps the content type attached to the matching registration', () => {
  class FirstMessage {}
  class SecondMessage {}
  const sharedSerializer = fixtureSerializer('shared');
  const builder = new framework.DefaultZLinkCodecRegistryBuilder()
    .addSerializer(
      'application/x-first',
      sharedSerializer,
      (declaredType) => declaredType === FirstMessage
    )
    .addSerializer(
      'application/x-second',
      sharedSerializer,
      (declaredType) => declaredType === SecondMessage
    );

  const encoded = payloadCodec.encodeFrameworkPayload(
    framework.ZLinkMessage.from(new FirstMessage(), FirstMessage),
    builder.registeredSerializers
  );
  try {
    assert.equal(encoded.contentType, 'application/x-first');
  } finally {
    encoded.message.close();
  }
});

test('channel receive accepts only canonical registered content types from the shared fixture', () => {
  const baseSerializer = fixtureSerializer('baseCodec');
  const codecs = {
    serializers: new Map([['application/x-base', baseSerializer]])
  };
  for (const scenario of codecSelectionFixture.receiveScenarios) {
    const incoming = {
      header: {
        kind: 1,
        channelName: 'codec',
        messageName: scenario.name,
        contentType: scenario.wireContentType,
        correlationId: null,
        deadline: null,
        topic: null,
        metadata: {}
      },
      payload: Buffer.from([1])
    };
    if (scenario.expectedTerminal === 'success') {
      assert.equal(envelope.decodeChannelPayload(incoming, codecs), scenario.expectedCodec);
    } else {
      assert.throws(
        () => envelope.decodeChannelPayload(incoming, codecs),
        (error) => error instanceof framework.ZLinkFrameworkException
          && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
      );
    }
  }
});

test('default payload codec enforces schema-independent framework-json-v1 rules', () => {
  assert.equal(frameworkJson.FRAMEWORK_JSON_V1_PROFILE, 'framework-json-v1');

  const encoded = payloadCodec.encodeFrameworkPayload({
    signed64: -9223372036854775808n,
    unsigned64: 18446744073709551615n,
    bytes: Uint8Array.from([1, 2]),
    ratio: 1.25
  });
  try {
    assert.equal(
      encoded.message.getString('utf8'),
      '{"signed64":"-9223372036854775808","unsigned64":"18446744073709551615","bytes":"AQI=","ratio":1.25}'
    );
  } finally {
    encoded.message.close();
  }

  assert.throws(
    () => payloadCodec.encodeFrameworkPayload({ value: -9223372036854775809n }),
    /outside the supported range/
  );
  assert.throws(
    () => payloadCodec.encodeFrameworkPayload({ value: 18446744073709551616n }),
    /outside the supported range/
  );
  assert.throws(
    () => payloadCodec.encodeFrameworkPayload({ value: Number.NaN }),
    /only accepts finite JSON numbers/
  );
  assert.throws(
    () => payloadCodec.encodeFrameworkPayload({ value: new Date(0) }),
    /does not implicitly encode Date/
  );
  assert.throws(
    () => payloadCodec.encodeFrameworkPayload({ value: { toJSON: () => 'hidden' } }),
    /does not implicitly invoke custom toJSON/
  );
});

test('default payload decode rejects BOM and duplicate properties at every depth', () => {
  for (const json of [
    '\ufeff{"value":1}',
    '{"value":1,"value":2}',
    '{"nested":{"value":1,"value":2}}'
  ]) {
    const message = Message.from(Buffer.from(json));
    try {
      assert.throws(
        () => payloadCodec.decodeFrameworkPayloadMessage(message),
        /PayloadDecodeFailed: framework payload is not valid JSON/
      );
    } finally {
      message.close();
    }
  }
});

test('typed JSON failures identify the message, property path and wire representation', () => {
  class DiagnosticPacket {}
  framework.ZLinkPacket('DiagnosticPacket', {
    payload: {
      type: 'object',
      properties: {
        child: {
          type: 'object',
          properties: { sequence: { type: 'int64' } },
          required: ['sequence']
        }
      },
      required: ['child']
    }
  })(DiagnosticPacket);
  const invalid = Message.from(Buffer.from('{"child":{"sequence":1}}'));
  try {
    assert.throws(
      () => payloadCodec.decodeFrameworkPayloadMessage(invalid, undefined, DiagnosticPacket),
      /DiagnosticPacket.*\$\.child\.sequence.*int64 decimal string/
    );
  } finally {
    invalid.close();
  }
});

test('typed decode reattaches a DTO prototype without invoking its constructor', () => {
  class RequiredDto {
    constructor(required) {
      if (required === undefined) throw new Error('constructor must not run during decode');
      this.required = required;
    }

    marker() {
      return 'dto';
    }
  }

  const encoded = framework.ZLinkEncodedPayload.from(Buffer.from('{"required":7,"__proto__":{"polluted":true}}'));
  const message = framework.ZLinkMessage.fromEncoded(encoded);
  const decoded = message.decode(RequiredDto);

  assert.ok(decoded instanceof RequiredDto);
  assert.equal(decoded.required, 7);
  assert.equal(decoded.marker(), 'dto');
  assert.equal(Object.prototype.hasOwnProperty.call(decoded, '__proto__'), true);
  assert.equal(({}).polluted, undefined);
});

test('typed framework payload decode returns the requested DTO type after schema validation', () => {
  class ContractDto {
    constructor(required) {
      if (required === undefined) throw new Error('constructor must not run during decode');
      this.required = required;
    }
  }
  framework.ZLinkPacket('ContractDto', {
    payload: {
      type: 'object',
      required: ['required'],
      properties: { required: { type: 'int32' } }
    }
  })(ContractDto);

  const message = Message.from(Buffer.from('{"required":7}'));
  try {
    const decoded = payloadCodec.decodeFrameworkPayloadMessage(
      message,
      undefined,
      ContractDto,
      'application/json',
      'ContractDto'
    );
    assert.ok(decoded instanceof ContractDto);
    assert.equal(decoded.required, 7);
  } finally {
    message.close();
  }
});

test('typed framework-json-v1 schema consumes every shared golden vector', () => {
  const fixture = JSON.parse(fs.readFileSync(goldenPath('framework-json-v1.json'), 'utf8'));
  const schema = {
    type: 'object',
    required: fixture.contract.requiredProperties,
    properties: {
      signed64: { type: 'int64' },
      unsigned64: { type: 'uint64' },
      int32: { type: 'int32' },
      ratio: { type: 'number' },
      state: { type: 'enum', names: fixture.contract.enumNames },
      bytes: { type: 'bytes' },
      nullable: { type: 'nullable', value: { type: 'string' } },
      labels: { type: 'record', values: { type: 'int32' } }
    }
  };

  class GoldenPayload {}
  framework.ZLinkPacket('GoldenPayload', { payload: schema })(GoldenPayload);

  for (const vector of fixture.valid) {
    const message = Message.from(Buffer.from(vector.jsonUtf8));
    try {
      const decoded = payloadCodec.decodeFrameworkPayloadMessage(
        message,
        undefined,
        GoldenPayload
      );
      assert.equal(typeof decoded.signed64, 'bigint', vector.name);
      assert.equal(typeof decoded.unsigned64, 'bigint', vector.name);
      assert.deepEqual([...decoded.bytes], [1, 2], vector.name);
      assert.equal(Object.hasOwn(decoded, 'unknownFuture'), false, vector.name);
    } finally {
      message.close();
    }
  }

  for (const vector of fixture.invalid) {
    const message = Message.from(Buffer.from(vector.jsonUtf8));
    try {
      assert.throws(
        () => payloadCodec.decodeFrameworkPayloadMessage(message, undefined, GoldenPayload),
        /PayloadDecodeFailed/,
        vector.name
      );
    } finally {
      message.close();
    }
  }
});

test('typed server payload decode requires enum names and rejects ordinal representations', () => {
  class ProfileReportReq {}
  framework.ZLinkPacket('profile.report', {
    payload: {
      type: 'object',
      properties: {
        reasonId: { type: 'enum', names: ['nickname', 'profile', 'harassment', 'other'] }
      },
      required: ['reasonId']
    }
  })(ProfileReportReq);

  const valid = Message.from(Buffer.from('{"reasonId":"profile"}'));
  try {
    assert.equal(
      payloadCodec.decodeFrameworkPayloadMessage(valid, undefined, ProfileReportReq).reasonId,
      'profile'
    );
  } finally {
    valid.close();
  }

  for (const reasonId of [1, '1']) {
    const message = Message.from(Buffer.from(JSON.stringify({ reasonId })));
    try {
      assert.throws(
        () => payloadCodec.decodeFrameworkPayloadMessage(message, undefined, ProfileReportReq),
        /PayloadDecodeFailed/
      );
    } finally {
      message.close();
    }
  }
});

test('Channel request and reply apply the packet JSON contract without a codec registration', () => {
  const contract = {
    payload: {
      type: 'object',
      required: ['count'],
      properties: { count: { type: 'int32' } }
    },
    reply: {
      type: 'object',
      required: ['generation', 'bytes'],
      properties: {
        generation: { type: 'uint64' },
        bytes: { type: 'bytes' }
      }
    }
  };
  class ContractRequest {
    constructor(count) { this.count = count; }
  }
  framework.ZLinkPacket('ContractRequest', contract)(ContractRequest);

  const requestParts = envelope.encodeChannelEnvelopeParts(
    1,
    'contract',
    undefined,
    new ContractRequest(7)
  );
  try {
    assert.deepEqual(
      envelope.decodeChannelPayload(envelope.decodeChannelEnvelope(readable(requestParts))),
      { count: 7 }
    );
  } finally {
    envelope.closeMessages(requestParts);
  }

  const headerParts = envelope.encodeChannelEnvelopeParts(
      1,
      'contract',
      undefined,
      new ContractRequest(7)
    );
  const requestHeader = envelope.decodeChannelHeader(readable(headerParts));
  envelope.closeMessages(headerParts);
  const replyParts = envelope.encodeChannelReplyParts(requestHeader, {
    generation: 9n,
    bytes: Uint8Array.from([1, 2])
  });
  try {
    const reply = envelope.decodeChannelReply(readable(replyParts));
    assert.equal(reply.generation, 9n);
    assert.deepEqual([...reply.bytes], [1, 2]);
  } finally {
    envelope.closeMessages(replyParts);
  }

  const invalidParts = [
    encodeChannelHeader({
      kind: 1,
      channelName: 'contract',
      messageName: 'ContractRequest',
      contentType: 'application/json',
      correlationId: 'c',
      deadline: null,
      topic: null,
      metadata: {}
    }),
    Buffer.from('{}')
  ];
  assert.throws(
    () => envelope.decodeChannelPayload(envelope.decodeChannelEnvelope(readable(invalidParts))),
    /PayloadDecodeFailed/
  );
});

test('packet JSON contracts are validated and frozen when the packet class is defined', () => {
  class InvalidPacket {}
  assert.throws(
    () => framework.ZLinkPacket('InvalidPacket', {
      payload: {
        type: 'object',
        required: ['missing'],
        properties: {}
      }
    })(InvalidPacket),
    /required property 'missing' has no property schema/
  );
  class InvalidAdditionalProperties {}
  assert.throws(
    () => framework.ZLinkPacket('InvalidAdditionalProperties', {
      payload: {
        type: 'object',
        required: [],
        properties: {},
        additionalProperties: 'no'
      }
    })(InvalidAdditionalProperties),
    /additionalProperties must be boolean/
  );

  const mutableNames = ['Open'];
  class FrozenPacket {}
  framework.ZLinkPacket('FrozenPacket', {
    payload: { type: 'enum', names: mutableNames }
  })(FrozenPacket);
  mutableNames.push('Closed');
  const message = Message.from(Buffer.from('"Closed"'));
  try {
    assert.throws(
      () => payloadCodec.decodeFrameworkPayloadMessage(message, undefined, FrozenPacket),
      /PayloadDecodeFailed/
    );
  } finally {
    message.close();
  }
});

test('STREAM default JSON encoding uses the same framework-json-v1 profile', () => {
  let wire;
  const factory = new ZLinkStreamFrameMessageFactory({
    flowCreationEnabled: () => false,
    messageFactory: {
      createTextMessage() { throw new Error('binary frame expected'); },
      createBinaryMessage(payload) {
        wire = payload;
        return {};
      }
    }
  });

  factory.createJsonFrameMessage(
    streamProtocol.ZLinkStreamMessageKind.Send,
    'Profile',
    new Map(),
    false,
    undefined,
    { generation: 18446744073709551615n, bytes: Uint8Array.from([1, 2]) }
  );
  assert.equal(
    Buffer.from(streamProtocol.decodeStreamFrame(wire).payload).toString('utf8'),
    '{"generation":"18446744073709551615","bytes":"AQI="}'
  );
  assert.throws(
    () => factory.createJsonFrameMessage(
      streamProtocol.ZLinkStreamMessageKind.Send,
      'Profile',
      new Map(),
      false,
      undefined,
      { ratio: Number.POSITIVE_INFINITY }
    ),
    /only accepts finite JSON numbers/
  );
});

function readable(parts) {
  return parts.map((part) => typeof part.data === 'function'
    ? part
    : { data: () => Buffer.from(part) });
}

test('lazy framework payload adopts runtime-owned bytes and JSON decode avoids data copies', () => {
  const bytes = Buffer.from('{"value":1}');
  const message = ZLinkBufferMessage.fromOwned(bytes);
  const wrapped = payloadCodec.wrapFrameworkPayloadMessage(message);
  const encoded = wrapped.toEncodedPayload();

  assert.equal(encodedPayloadStorage.borrowEncodedPayload(encoded), bytes);
  encoded.data = () => { throw new Error('JSON decode must not request a defensive byte copy'); };
  assert.deepEqual(wrapped.decode(), { value: 1 });
});

test('public encoded payload keeps defensive input and output copies', () => {
  const source = Buffer.from('stable');
  const payload = framework.ZLinkEncodedPayload.from(source);
  source.fill(0);

  const exposed = payload.data();
  const secondCopy = payload.data();
  exposed.fill(0);

  assert.equal(payload.getString(), 'stable');
  assert.equal(Buffer.from(secondCopy).toString(), 'stable');
  assert.equal(Buffer.from(payload.toBytes()).toString(), 'stable');
});

test('public encoded payload retains an owned view and exposes it without copying', () => {
  const backing = Uint8Array.from([0, 10, 20, 30, 40]);
  const input = backing.subarray(1, 4);
  const payload = framework.ZLinkEncodedPayload.fromOwned(input);
  const view = payload.view();

  assert.equal(view.buffer, input.buffer);
  assert.equal(view.byteOffset, input.byteOffset);
  assert.equal(view.byteLength, input.byteLength);
  assert.deepEqual([...view], [10, 20, 30]);
  backing[2] = 21;
  assert.deepEqual([...payload.view()], [10, 21, 30]);
  const copied = payload.data();
  copied[0] = 99;
  assert.equal(payload.view()[0], 10);
});

test('selective application serializer leaves framework payload encoding on JSON', () => {
  class FrameworkPayload {}
  class ApplicationPayload {}
  let selectionCalls = 0;
  const serializer = {
    serialize() {
      throw new Error('serializer must not encode framework-owned payloads');
    },
    deserialize() {
      return { decoded: true };
    }
  };
  const registry = new framework.DefaultZLinkCodecRegistryBuilder()
    .addSerializer('application/x-test', serializer, (declaredType) => {
      selectionCalls += 1;
      return declaredType === ApplicationPayload;
    })
    .registeredSerializers;

  assert.equal(payloadCodec.selectSerializer(new FrameworkPayload(), registry), undefined);
  assert.equal(payloadCodec.selectSerializer(new FrameworkPayload(), registry), undefined);
  assert.equal(payloadCodec.selectSerializer(new ApplicationPayload(), registry), serializer);
  assert.equal(payloadCodec.selectSerializer(new ApplicationPayload(), registry), serializer);
  assert.equal(selectionCalls, 2);
  assert.equal(payloadCodec.selectDefaultSerializer(registry), undefined);
});

test('wire content type selects the exact serializer without parsing payload bytes', () => {
  let deserializeCalls = 0;
  const serializer = {
    canSerialize(value) {
      return value?.kind === 'application';
    },
    serialize(value) {
      return framework.ZLinkEncodedPayload.from(Buffer.from(`wire:${value.kind}`));
    },
    deserialize(payload) {
      deserializeCalls += 1;
      assert.equal(payload.getString('utf8'), 'wire:application');
      return { kind: 'application', decoded: true };
    }
  };
  const registry = new framework.DefaultZLinkCodecRegistryBuilder()
    .addSerializer('application/x-test', serializer)
    .registeredSerializers;
  const jsonMessage = Message.from(Buffer.from('{"kind":"framework"}'));
  const applicationMessage = Message.from(Buffer.from('wire:application'));
  try {
    assert.deepEqual(
      payloadCodec.decodeFrameworkPayloadMessage(jsonMessage, registry),
      { kind: 'framework' }
    );
    assert.deepEqual(
      payloadCodec.decodeFrameworkPayloadMessage(
        applicationMessage,
        registry,
        undefined,
        'application/x-test'
      ),
      { kind: 'application', decoded: true }
    );
    assert.equal(deserializeCalls, 1);
    assert.throws(
      () => payloadCodec.decodeFrameworkPayloadMessage(
        applicationMessage,
        registry,
        undefined,
        'application/x-unknown'
      ),
      /PayloadDecodeFailed: unsupported framework content type/
    );
  } finally {
    jsonMessage.close();
    applicationMessage.close();
  }
});

test('creation payload preserves the selected serializer across the durable envelope', () => {
  let deserializations = 0;
  const serializer = {
    canSerialize(value) {
      return value?.kind === 'application';
    },
    serialize(value) {
      return framework.ZLinkEncodedPayload.from(Buffer.from(`wire:${value.kind}`));
    },
    deserialize(payload) {
      deserializations++;
      assert.equal(payload.getString('utf8'), 'wire:application');
      return { kind: 'application', decoded: true };
    }
  };
  const registry = new Map([['application/x-test', serializer]]);
  const encoded = creationPayloadCodec.encodeFrameworkCreationPayload(
    { kind: 'application' },
    registry
  );

  const request = creationPayloadCodec.readFrameworkCreationPayload(encoded, registry);
  assert.equal(deserializations, 0);
  assert.deepEqual(request.decode(), { kind: 'application', decoded: true });
  assert.equal(deserializations, 1);
  assert.throws(
    () => creationPayloadCodec.readFrameworkCreationPayload(Buffer.from('invalid'), registry),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
  );
});

test('creation payload represents an omitted request as JSON null', () => {
  const encoded = creationPayloadCodec.encodeFrameworkCreationPayload(undefined);

  assert.equal(creationPayloadCodec.readFrameworkCreationPayload(encoded).decode(), null);
});

test('channel correlation follows the request versus one-way contract', () => {
  const sendParts = envelope.encodeChannelEnvelopeParts(3, 'api', 'Notice', { value: 'one-way' });
  const requestParts = envelope.encodeChannelEnvelopeParts(1, 'api', 'Lookup', { id: 'a' });
  const publishParts = envelope.encodeChannelPublishEnvelopeParts(
    'events',
    'updates',
    'Changed',
    { value: 'published' }
  );
  try {
    assert.equal(envelope.decodeChannelHeader(readable(sendParts)).correlationId, null);
    const requestCorrelation = envelope.decodeChannelHeader(readable(requestParts)).correlationId;
    assert.match(requestCorrelation, /^[\x00-\x7f]{1,64}$/);
    assert.equal(envelope.decodeChannelHeader(readable(publishParts)).correlationId, null);
    assert.throws(
      () => envelope.encodeChannelEnvelopeParts(3, 'api', 'Notice', { value: 'bad' }, undefined, undefined, undefined, 'corr'),
      /must not contain correlationId/
    );
  } finally {
    envelope.closeMessages(sendParts);
    envelope.closeMessages(requestParts);
    envelope.closeMessages(publishParts);
  }
});

test('channel envelope keeps an absolute deadline established before payload encoding', () => {
  const deadlineUnixMs = Date.now() + 5_000;
  const parts = envelope.encodeChannelEnvelopePartsAtDeadline(
    1,
    'api',
    'Lookup',
    { id: 'a' },
    deadlineUnixMs
  );
  try {
    assert.equal(
      Date.parse(envelope.decodeChannelHeader(readable(parts)).deadline),
      deadlineUnixMs
    );
  } finally {
    envelope.closeMessages(parts);
  }
});

test('channel header decodes correlation independently of message kind', () => {
  const commandWithCorrelation = readable([
    encodeChannelHeader({
      kind: 3,
      channelName: 'api',
      messageName: 'Notice',
      contentType: 'application/json',
      correlationId: 'unexpected',
      deadline: null,
      topic: null,
      metadata: {}
    }),
    Buffer.from('{}')
  ]);
  const requestWithoutCorrelation = readable([
    encodeChannelHeader({
      kind: 1,
      channelName: 'api',
      messageName: 'Lookup',
      contentType: 'application/json',
      correlationId: null,
      deadline: null,
      topic: null,
      metadata: {}
    }),
    Buffer.from('{}')
  ]);
  assert.equal(envelope.decodeChannelHeader(commandWithCorrelation).correlationId, 'unexpected');
  assert.equal(envelope.decodeChannelHeader(requestWithoutCorrelation).correlationId, null);
});

test('decoded metadata is an immutable snapshot of protobuf header entries', () => {
  const bytes = encodeChannelHeader({
    kind: 3,
    channelName: 'api',
    messageName: 'Notice',
    contentType: 'application/json',
    metadata: { tenant: 'north', zone: 'west' }
  });
  const decoded = envelope.decodeChannelHeader(readable([bytes]));
  bytes.fill(0);
  assert.deepEqual({ ...decoded.metadata }, { tenant: 'north', zone: 'west' });
  assert.equal(Object.isFrozen(decoded.metadata), true);
  assert.throws(() => { decoded.metadata.tenant = 'south'; }, TypeError);
});

test('channel header treats nullable flow fields as absent', () => {
  const header = readable([
    encodeChannelHeader({
      kind: 1,
      channelName: 'api',
      messageName: 'Lookup',
      contentType: 'application/json',
      correlationId: 'cross-language-request',
      deadline: null,
      topic: null,
      errorCode: null,
      errorMessage: null,
      source: null,
      metadata: {},
      flowId: null,
      flowOrigin: null
    })
  ]);

  assert.equal(envelope.decodeChannelHeader(header).flowId, undefined);
  assert.equal(envelope.decodeChannelHeader(header).flowOrigin, undefined);
});

test('channel envelope borrows the received payload until dispatch closes it', () => {
  const payload = Buffer.from('{"value":"borrowed"}');
  const parts = [
    { data: () => encodeChannelHeader({
      kind: 3,
      channelName: 'api',
      messageName: 'Notice',
      contentType: 'application/json',
      correlationId: null,
      deadline: null,
      topic: null,
      metadata: {}
    }) },
    { data: () => payload }
  ];

  const decoded = envelope.decodeChannelEnvelope(parts);

  assert.strictEqual(decoded.payload, payload);
  assert.deepEqual(JSON.parse(decoded.payload.toString()), { value: 'borrowed' });
});

test('IMP-ND-03 channel Error preserves the public framework kind without retry hints', () => {
  const requestParts = envelope.encodeChannelEnvelopeParts(1, 'api', 'Lookup', { id: 'a' });
  const request = envelope.decodeChannelEnvelope(readable(requestParts));
  const replyParts = envelope.encodeChannelErrorReplyParts(
    request.header,
    new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.Unavailable,
      'route is converging'
    )
  );
  try {
    assert.throws(
      () => envelope.decodeChannelReply(readable(replyParts)),
      (error) => error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
        && !('isRetriable' in error)
        && error.message === 'route is converging'
    );
  } finally {
    envelope.closeMessages(requestParts);
    envelope.closeMessages(replyParts);
  }
});

test('IMP-ND-03 channel Error maps a non-framework error to InternalFailure', () => {
  const requestParts = envelope.encodeChannelEnvelopeParts(1, 'api', 'Lookup', { id: 'a' });
  const request = envelope.decodeChannelEnvelope(readable(requestParts));
  const failure = new TypeError('bad handler input');
  const replyParts = envelope.encodeChannelErrorReplyParts(request.header, failure);
  try {
    assert.throws(
      () => envelope.decodeChannelReply(readable(replyParts)),
      (error) => error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure
        && error.message === 'The request failed.'
    );
  } finally {
    envelope.closeMessages(requestParts);
    envelope.closeMessages(replyParts);
  }
});

// Canonical cross-language errorCode wire names, 1:1 with the C++ table in
// framework/languages/cpp/framework/src/runtime/channels/channel_reply_writer.cpp.
const ERROR_CODE_WIRE_NAMES = Object.freeze({
  NotFound: 'not_found',
  AlreadyExists: 'already_exists',
  TypeMismatch: 'type_mismatch',
  NotConfigured: 'not_configured',
  Rejected: 'rejected',
  Unavailable: 'unavailable',
  DeadlineExceeded: 'deadline_exceeded',
  ShuttingDown: 'shutting_down',
  ProtocolError: 'protocol_error',
  InvalidOperation: 'invalid_operation',
  DataLost: 'data_lost',
  InternalFailure: 'internal_failure'
});

test('channel Error reply encodes every framework error kind as its snake_case wire name', () => {
  const kindNames = Object.keys(ERROR_CODE_WIRE_NAMES);
  assert.equal(kindNames.length, 12);
  const requestParts = envelope.encodeChannelEnvelopeParts(1, 'api', 'Lookup', { id: 'a' });
  const request = envelope.decodeChannelEnvelope(readable(requestParts));
  try {
    for (const kindName of kindNames) {
      const kind = framework.ZLinkFrameworkErrorKind[kindName];
      const replyParts = envelope.encodeChannelErrorReplyParts(
        request.header,
        new framework.ZLinkFrameworkException(kind, `${kindName} failed`)
      );
      try {
        const header = decodeProtobufChannelHeader(Buffer.from(replyParts[0]));
        assert.equal(header.errorCode, ERROR_CODE_WIRE_NAMES[kindName], kindName);
        assert.throws(
          () => envelope.decodeChannelReply(readable(replyParts)),
          (error) => error instanceof framework.ZLinkFrameworkException
            && error.kind === kind
            && error.message === `${kindName} failed`,
          kindName
        );
      } finally {
        envelope.closeMessages(replyParts);
      }
    }
  } finally {
    envelope.closeMessages(requestParts);
  }
});

test('channel Error decode consumes the canonical C++ error header verbatim', () => {
  // Golden: a fixed Error header exactly as the C++ channel_reply_writer
  // emits it (snake_case errorCode, zlink.origin marker in metadata).
  for (const [kindName, wireName] of Object.entries(ERROR_CODE_WIRE_NAMES)) {
    const parts = readable([
      encodeChannelHeader({
        kind: 5,
        channelName: 'profile',
        messageName: 'LookupReq',
        contentType: 'application/json',
        correlationId: 'cross-language-error',
        deadline: null,
        topic: null,
        errorCode: wireName,
        errorMessage: 'cross-language failure',
        metadata: { 'zlink.origin': 'framework' }
      }),
      Buffer.from('null')
    ]);
    assert.throws(
      () => envelope.decodeChannelReply(parts),
      (error) => error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind[kindName]
        && error.message === 'cross-language failure'
        && error.origin === 'framework',
      wireName
    );
  }
});

test('channel Error decode degrades unknown and numeric errorCode names to InternalFailure', () => {
  // Matches the C++ request_failure_mapper fallback for unrecognized codes.
  // Numeric codes are the retired Node-only wire form and must no longer be
  // understood as kinds.
  for (const errorCode of ['definitely_unknown', '3', '9', 'NotFound']) {
    const parts = readable([
      encodeChannelHeader({
        kind: 5,
        channelName: 'profile',
        messageName: 'LookupReq',
        contentType: 'application/json',
        correlationId: 'unknown-error-code',
        deadline: null,
        topic: null,
        errorCode,
        errorMessage: 'unknown failure',
        metadata: {}
      }),
      Buffer.from('null')
    ]);
    assert.throws(
      () => envelope.decodeChannelReply(parts),
      (error) => error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure
        && error.message === 'unknown failure'
        //  Cross-language contract (.NET ZLinkErrorOriginWire.RemoteReplyOrigin):
        //  every error decoded from a remote reply is classified -- no
        //  zlink.origin marker means the remote application handler
        //  produced it, never "unspecified".
        && error.origin === 'application',
      errorCode
    );
  }
});

test('channel Error decode exposes the zlink.origin metadata on the decoded error', () => {
  const requestParts = envelope.encodeChannelEnvelopeParts(1, 'api', 'Lookup', { id: 'a' });
  const request = envelope.decodeChannelEnvelope(readable(requestParts));
  const markedParts = envelope.encodeChannelErrorReplyParts(
    request.header,
    new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.NotFound,
      'stale route'
    ),
    { [envelope.ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY]: envelope.ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE }
  );
  const unmarkedParts = envelope.encodeChannelErrorReplyParts(
    request.header,
    new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.NotFound,
      'application not found'
    )
  );
  try {
    assert.throws(
      () => envelope.decodeChannelReply(readable(markedParts)),
      (error) => error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind.NotFound
        && error.origin === 'framework'
    );
    assert.throws(
      () => envelope.decodeChannelReply(readable(unmarkedParts)),
      //  No zlink.origin marker: the remote application handler produced
      //  this error, so it is classified 'application' (never left
      //  unspecified for a decoded remote reply -- matches .NET
      //  ZLinkErrorOriginWire.RemoteReplyOrigin).
      (error) => error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind.NotFound
        && error.origin === 'application'
    );
  } finally {
    envelope.closeMessages(requestParts);
    envelope.closeMessages(markedParts);
    envelope.closeMessages(unmarkedParts);
  }
});

test('IMP-ND-03 unknown channel content type fails before handler payload delivery', () => {
  const envelopeValue = {
    header: {
      kind: 1,
      channelName: 'api',
      messageName: 'Lookup',
      contentType: 'application/x-unknown',
      correlationId: 'unknown-content-type',
      deadline: null,
      topic: null,
      metadata: {}
    },
    payload: Buffer.from([0x01, 0x02, 0x03])
  };

  assert.throws(
      () => envelope.decodeChannelPayload(envelopeValue),
    (error) => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
      && /unsupported channel content type/.test(error.message)
  );
});

test('malformed JSON Channel reply is a ProtocolError', () => {
  const parts = readable([
    encodeChannelHeader({
      kind: 2,
      channelName: 'api',
      messageName: 'Lookup',
      contentType: 'application/json',
      correlationId: 'malformed-json-reply',
      deadline: null,
      topic: null,
      metadata: {}
    }),
    Buffer.from('{')
  ]);
  assert.throws(
    () => envelope.decodeChannelReply(parts),
    (error) => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
  );
});

test('IMP-ND-03 unknown channel content type in a reply does not fall back to JSON', () => {
  const replyParts = readable([
    encodeChannelHeader({
      kind: 2,
      channelName: 'api',
      messageName: 'Lookup',
      contentType: 'application/x-unknown',
      correlationId: 'unknown-reply-content-type',
      deadline: null,
      topic: null,
      metadata: {}
    }),
    Buffer.from('{"id":"a"}')
  ]);

  assert.throws(
    () => envelope.decodeChannelReply(replyParts),
    (error) => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
      && /unsupported channel content type/.test(error.message)
  );
});

test('IMP-ND-03 unknown channel content type in an empty reply is still a ProtocolError', () => {
  const replyParts = readable([
    encodeChannelHeader({
      kind: 2,
      channelName: 'api',
      messageName: 'Lookup',
      contentType: 'application/x-unknown-empty',
      correlationId: 'unknown-empty-reply-content-type',
      deadline: null,
      topic: null,
      metadata: {}
    }),
    Buffer.alloc(0)
  ]);

  assert.throws(
    () => envelope.decodeChannelReply(replyParts),
    (error) => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
      && /unsupported channel content type/.test(error.message)
  );
});

test('protobuf metadata uses repeated entries, encoded byte limits, and duplicate rejection', () => {
  const generated = require('../../packages/framework/dist/runtime/channels/generated/channel-header-v1');
  const MetadataHeader = generated.zlink.framework.channel.v1.ChannelHeader;
  const exactly1024 = [{ key: 'k', value: 'v'.repeat(1015) }];
  assert.equal(MetadataHeader.encode({ metadata: exactly1024 }).finish().length, 1024);
  const parts = envelope.encodeChannelEnvelopeParts(
    3, 'api', 'Notice', {}, undefined, undefined, undefined, undefined, false,
    new Map([['k', 'v'.repeat(1015)]])
  );
  try {
    const decoded = envelope.decodeChannelHeader(readable(parts));
    assert.equal(decoded.metadata.k.length, 1015);
  } finally {
    envelope.closeMessages(parts);
  }
  assert.throws(
    () => envelope.encodeChannelEnvelopeParts(
      3, 'api', 'Notice', {}, undefined, undefined, undefined, undefined, false,
      new Map([['k', 'v'.repeat(1016)]])
    ),
    /1024-byte limit/
  );
  assert.throws(() => envelope.decodeChannelHeader(readable([
    encodeChannelHeader({
      kind: 3, channelName: 'api', messageName: 'Notice', contentType: 'application/json',
      metadata: [{ key: 'x', value: 'first' }, { key: 'x', value: 'last' }]
    })
  ])), /duplicate/);
});

test('protobuf channel string fields reject invalid UTF-8 and unpaired metadata surrogates', () => {
  const invalid = encodeChannelHeader({
    kind: 3, channelName: 'api', messageName: 'Notice', contentType: 'application/json'
  });
  invalid[invalid.indexOf(Buffer.from('api'))] = 0xff;
  assert.throws(
    () => envelope.decodeChannelHeader(readable([invalid])),
    error => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
  );
  for (const entry of [['k', '\ud800'], ['\udfff', 'v']]) {
    assert.throws(
      () => envelope.encodeChannelEnvelopeParts(
        3, 'api', 'Notice', {}, undefined, undefined, undefined, undefined, false,
        new Map([entry])
      ),
      /valid Unicode/
    );
  }
});
