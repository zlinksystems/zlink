const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');
const { logs, SeverityNumber } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const esbuild = require('esbuild');
const protobuf = require('protobufjs');
const { createCodecRegistry } = require('../../packages/framework/dist/contracts/Configuration/RegistrationCodecRegistry');
const payloadCodec = require('../../packages/framework/dist/runtime/messaging/payload-codec');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { createPbjsFixture } = require('./helpers/pbjs-fixture');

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

test('protobuf decode calculates byte paths once per constructor, including through recursive messages', () => {
  const root = protobuf.parse(`
    syntax = "proto3";
    message Scalar { uint32 value = 1; Scalar next = 2; }
    message Branch { Tree tree = 1; bytes data = 2; }
    message Tree {
      repeated Branch branches = 1;
      map<string, Branch> mapped = 2;
      Scalar scalar = 3;
    }
  `).root;
  const tree = root.lookupType('Tree');
  const scalar = root.lookupType('Scalar');
  const cases = [
    [tree, {
      branches: [{ tree: { mapped: { child: { data: [3] } } } }],
      mapped: { root: { data: [5] } },
      scalar: { next: { value: 7 } }
    }, (decoded, input) => {
      const nested = decoded.branches[0].tree.mapped.child.data;
      const mapped = decoded.mapped.root.data;
      assert.notEqual(nested.buffer, input.buffer);
      assert.notEqual(mapped.buffer, input.buffer);
      assert.deepEqual([...nested, ...mapped], [3, 5]);
      assert.equal(decoded.scalar.next.value, 7);
    }],
    [scalar, { next: { value: 11 } }, (decoded) => assert.equal(decoded.next.value, 11)]
  ];
  // Set up protobufjs's own codecs before counting Framework schema reads.
  const fixtures = cases.map(([reflection, value, check]) => {
    const wire = reflection.encode(value).finish();
    const Constructor = reflection.ctor;
    const fields = reflection.fieldsArray;
    return { reflection, Constructor, fields, wire, check };
  }).map(({ reflection, Constructor, fields, wire, check }) => {
    let pathCalculations = 0;
    Object.defineProperty(reflection, 'fieldsArray', {
      get() {
        pathCalculations++;
        return fields;
      }
    });
    const input = Buffer.alloc(wire.length);
    input.set(wire);
    return { reflection, Constructor, input, check, assertCalculatedOnce: () => assert.equal(pathCalculations, 1) };
  });
  for (const { reflection, Constructor, input, check, assertCalculatedOnce } of fixtures) {
    for (const declaration of [Constructor, reflection]) {
      const message = ZLinkBufferMessage.fromOwned(input);
      check(payloadCodec.decodeFrameworkPayloadMessage(
        message, registry, declaration, 'application/x-protobuf'
      ), input);
      message.close();
      assertCalculatedOnce();
    }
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

test('preserved unknown protobuf fields own their wire bytes across protobufjs installations', () => {
  const otherProtobuf = require('../../node_modules/protobufjs-alt');
  for (const library of [protobuf, otherProtobuf]) {
    const reflection = library.parse(`
      syntax = "proto3";
      message Nested { uint32 id = 1; }
      message Probe { Nested nested = 1; }
    `).root.lookupType('Probe');
    const wire = [0x0a, 0x04, 0x08, 0x01, 0x10, 0x07];
    const receiveStorage = Buffer.alloc(32, 0xff);
    const input = receiveStorage.subarray(4, 4 + wire.length);
    input.set(wire);
    const message = ZLinkBufferMessage.fromOwned(input);
    const discardUnknown = library.Reader.discardUnknown;
    let decoded;
    try {
      library.Reader.discardUnknown = false;
      decoded = payloadCodec.decodeFrameworkPayloadMessage(message, registry, reflection.ctor, 'application/x-protobuf');
    } finally {
      library.Reader.discardUnknown = discardUnknown;
      message.close();
    }
    const unknown = decoded.nested.$unknowns[0];
    assert.notEqual(unknown.buffer, receiveStorage.buffer);
    assert.deepEqual([...new Uint8Array(unknown.buffer)], wire);
    assert.equal(unknown.byteOffset, 4);
    unknown[1] = 0x09;
    assert.deepEqual([...input], wire);
    input.fill(0);
    assert.deepEqual([...unknown], [0x10, 0x09]);
  }
});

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

test('STREAM replies select the generated message serializer before falling back', async (t) => {
  const { Probe, GetStatusRequest } =
    require(createPbjsFixture(t)('stream-reply.js', ['--no-convert'])).zlink.codec.generated;
  const { ZLinkEncodedPayload, ZLinkMessage } = require('../../packages/framework/dist');
  const { ZLinkStreamFrameMessageFactory } =
    require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
  const {
    decodeStreamFrame, decodeStreamHeader, ZLinkStreamCodec, ZLinkStreamMessageKind
  } = require('../../packages/framework/dist/runtime/streams/protocol');
  const request = { name: 'ProbeRequest', requestSeq: 7n, metadata: new Map() };

  function reply(payload, messageSerializers, streamPayloadCodec) {
    const factory = new ZLinkStreamFrameMessageFactory({ messageSerializers, streamPayloadCodec });
    const message = factory.createJsonReplyFrameMessage(
      request, ZLinkStreamMessageKind.Response, new Map(), false, payload
    );
    try {
      const frame = decodeStreamFrame(message.data());
      const header = decodeStreamHeader(frame.header);
      assert.equal(header.kind, ZLinkStreamMessageKind.Response);
      assert.equal(header.requestSeq, request.requestSeq);
      return { codec: header.codec, body: [...frame.payload] };
    } finally {
      message.close();
    }
  }

  const payload = Probe.create({ text: 'reply', number: 7 });
  const wire = Probe.encode(payload).finish();
  await t.test('built-in Protobuf keeps the header and body in sync, including empty messages', () => {
    const response = reply(payload, registry);
    assert.equal(response.codec, ZLinkStreamCodec.Protobuf);
    assert.deepEqual(response.body, [...wire]);
    assert.deepEqual(reply(new GetStatusRequest(), registry), {
      codec: ZLinkStreamCodec.Protobuf, body: []
    });
  });

  const serializer = { serialize: () => ZLinkEncodedPayload.from(Uint8Array.of(42)) };
  await t.test('a later matching serializer supplies both the wire codec and body', () => {
    const codecs = createCodecRegistry(undefined);
    codecs.addSerializer('application/x-msgpack', serializer, (type) => type === Probe);
    assert.deepEqual(reply(payload, codecs.registeredSerializers), {
      codec: ZLinkStreamCodec.MessagePack, body: [42]
    });
    assert.deepEqual(reply(ZLinkMessage.from({ text: 'reply' }, Probe), codecs.registeredSerializers), {
      codec: ZLinkStreamCodec.MessagePack, body: [42]
    });
  });

  await t.test('an unmapped serializer uses the configured STREAM codec or JSON', () => {
    const codecs = createCodecRegistry(undefined);
    codecs.addSerializer('application/x-probe', {
      serialize: () => assert.fail('An unmapped serializer must not encode the STREAM body')
    }, (type) => type === Probe);
    const streamCodec = {
      encode: () => ({ codec: ZLinkStreamCodec.Raw, payload: Uint8Array.of(17) })
    };
    assert.deepEqual(reply(payload, codecs.registeredSerializers, streamCodec), {
      codec: ZLinkStreamCodec.Raw, body: [17]
    });
    const plain = reply({ text: 'reply' }, codecs.registeredSerializers);
    assert.equal(plain.codec, ZLinkStreamCodec.Json);
    assert.equal(Buffer.from(plain.body).toString(), '{"text":"reply"}');
    assert.throws(
      () => reply(payload, codecs.registeredSerializers),
      /does not accept Protobuf message 'zlink\.codec\.generated\.Probe'.*Protobuf codec/
    );
  });
});

test('a routed Spot request handler replies with a top-level Protobuf message', async (t) => {
  const { ZLinkSpotRoutePacketDispatch } =
    require('../../packages/framework/dist/runtime/spots/spot-route-packet-dispatch');
  const { decodeChannelReply, encodeChannelEnvelopeParts, ZLinkChannelMessageKind } =
    require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const generated =
    require(createPbjsFixture(t)('spot-reply.js', ['--no-convert'])).zlink.codec.generated.Probe;
  const part = (bytes) => ({ data: () => Buffer.from(bytes), size: () => bytes.length, close() {} });
  for (const Reply of [Probe, generated]) {
    class AskHandler {
      handle() {
        return new Reply({ text: 'spot reply', number: 7 });
      }
    }
    const dispatch = new ZLinkSpotRoutePacketDispatch({
      packetHandlers: new Map([['Ask', [{ handlerType: AskHandler }]]]),
      nativeSpotId: 'spot',
      serial: { execute: async (work) => work() },
      getTarget: () => ({}),
      messageSerializers: registry
    });
    const replies = [];
    const reply = {
      message(value) {
        replies.push(part(Buffer.isBuffer(value) ? value : value.data()));
        return reply;
      },
      submit() {}
    };
    assert.equal(await dispatch.dispatch({
      parts: encodeChannelEnvelopeParts(ZLinkChannelMessageKind.Request, 'mesh', 'Ask', {}).map(
        (value) => part(Buffer.isBuffer(value) ? value : Buffer.from(value.data?.() ?? value))
      ),
      routingId: 'requester',
      requestSeq: 7n,
      replyToken: 7n,
      reply: () => reply
    }), true);

    const received = decodeChannelReply(replies, { serializers: registry }, Reply, 'Ask');
    assert.ok(received instanceof Reply);
    assert.equal(received.text, 'spot reply');
    assert.equal(received.number, 7);
  }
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
  const { Probe: MinifiedProbe, GetStatusRequest, BytesProbe } = require(minified).zlink.codec.generated;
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

  const wire = [0x0a, 0x02, 0x08, 0x09, 0x12, 0x01, 0x0a];
  const receiveStorage = Buffer.alloc(32, 0xff);
  const input = receiveStorage.subarray(4, 4 + wire.length);
  input.set(wire);
  const incoming = ZLinkBufferMessage.fromOwned(input);
  const withBytes = payloadCodec.decodeFrameworkPayloadMessage(incoming, registry, BytesProbe, encoded.contentType);
  assert.notEqual(withBytes.data.buffer, receiveStorage.buffer);
  assert.equal(withBytes.data.buffer, withBytes.extra.buffer);
  assert.deepEqual([...new Uint8Array(withBytes.data.buffer)], wire);
  assert.equal(withBytes.data.byteOffset, 2);
  assert.equal(withBytes.extra.byteOffset, 6);
  withBytes.data[0] = 11;
  assert.deepEqual([...input], wire);
  incoming.close();
  input.fill(0);
  assert.deepEqual([...withBytes.data], [11, 9]);
  assert.deepEqual([...withBytes.extra], [10]);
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

test('remote Actor replies and pushes preserve generated Protobuf across two MeshNodes', { timeout: 30000 }, async (t) => {
  const { Probe } = require(createPbjsFixture(t)('remote-reply.js', ['--no-convert', '--root', 'remote_bound_session'])).zlink.codec.generated;
  const framework = require('../../packages/framework/dist/internal');
  const { ZLinkBoundSessionRelay } =
    require('../../packages/framework/dist/runtime/host/bound-session-relay');
  const { ZLinkNativeFallbackBoundSession } =
    require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
  const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
  const {
    decodeStreamFrame, decodeStreamHeader, ZLinkStreamCodec, ZLinkStreamMessageKind
  } = require('../../packages/framework/dist/runtime/streams/protocol');
  const clock = fixedRidHostClock(t);
  const store = new framework.ZLinkInMemoryProviderLocationStore();
  const meshName = 'protobuf-relay';
  const actorId = 'remote-protobuf-actor';

  async function start(nodeRid) {
    const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
      builder.addLocationStore(store);
      builder.configureLocations().ownerLeaseFencingMarginMs(1).pollingIntervalMs(20);
      builder.configureDispatch().messageFlow('normal');
      builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').routingId(nodeRid);
    });
    let relay;
    let routedTransport;
    const host = new framework.ZLinkFrameworkRuntimeHost({ registration }, {
      createBoundSessionRelay(options) {
        routedTransport = options.routeTransport;
        relay = new ZLinkBoundSessionRelay(options);
        return relay;
      }
    });
    t.after(() => host.stop());
    await host.start();
    await finishFixedRidHostStartup(host, clock, framework.ZLinkFrameworkRuntimeState.Preparing);
    assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
    return { host, node: host.requirePrimaryMeshNode(), relay, routedTransport };
  }

  const sessionOwner = await start('session-owner');
  const actorOwner = await start('actor-owner');
  const readinessBudget = framework.DEFAULT_REQUEST_TIMEOUT_MS;
  await actorOwner.node.waitForPeerRoute(
    'session-owner',
    sessionOwner.node.status().lifecycleGeneration,
    BigInt(Date.now() + readinessBudget),
    AbortSignal.timeout(readinessBudget)
  );

  const expected = [];
  const actorRuntime = actorOwner.host.streamBindingRuntime;
  const createFrame = actorRuntime.createJsonFrameMessage.bind(actorRuntime);
  t.mock.method(actorRuntime, 'createJsonFrameMessage', (...args) => {
    const frame = createFrame(...args);
    expected.push(Buffer.from(frame.data()));
    return frame;
  });
  const submitted = [];
  let receive;
  const received = new Promise((resolve) => {
    receive = resolve;
  });
  const streamRuntime = sessionOwner.host.streamBindingRuntime;
  const context = streamRuntime.createSessionContext({
    sessionId: 'protobuf-session',
    routingId: 'protobuf-session',
    async submitRaw(message) {
      submitted.push(Buffer.from(message.data()));
      if (submitted.length === 3) receive();
      return { status: 'submitted' };
    }
  });
  const ownerRef = actorOwner.node.createActor(actorId);
  const actorRef = { actorId, nodeRid: ownerRef.nodeRid, objectGeneration: ownerRef.generation, meshName };
  // Supply the bind acknowledgement that Message Follow returns to the Session.
  // The pushes below use the real transport peer for the current Actor owner.
  t.mock.method(sessionOwner.relay.actorPackets, 'confirmRemoteSessionBinding', async (actor) => {
    assert.equal(String(actor.nodeRid), 'former-actor-owner');
  });
  const relay = sessionOwner.relay.boundSessions;
  const receivePush = relay.receiveRemoteBoundSessionSend.bind(relay);
  let firstAdmission;
  const admitted = new Promise((resolve) => { firstAdmission = resolve; });
  t.mock.method(relay, 'receiveRemoteBoundSessionSend', async (...args) => {
    try {
      const result = await receivePush(...args);
      firstAdmission(result.ok);
      return result;
    } catch (error) {
      // Settle the wait so a relay failure fails the assertion instead of hanging.
      firstAdmission(false);
      throw error;
    }
  });
  const boundActor = await context.actors.bind({ ...actorRef, nodeRid: 'former-actor-owner' });
  assert.equal(String(boundActor.ref.nodeRid), 'former-actor-owner');

  const target = { routerChannelId: meshName, targetNodeRid: 'session-owner', spotId: 'session-owner' };
  const boundSession = new ZLinkNativeFallbackBoundSession({
    runtime: actorRuntime,
    routedTransport: actorOwner.routedTransport,
    targetProvider: () => ({ actorRef, remoteTarget: target }),
    nativeActorNodeProvider: () => undefined,
    remoteActorPacketTargetProvider: () => undefined,
    actorId,
    reportError: assert.fail
  });
  const first = new Probe({ text: 'first push' });
  const last = new Probe();
  await boundSession.send(first).packetName('ProbeNotify').metadata('push-index', 'first').submit();
  const response = new Probe({ text: 'remote reply', number: 7 });
  await actorOwner.relay.boundSessions.sendActorResponse(
    { context: { actorId } },
    'ProbeRequest',
    73n,
    response,
    { metadata: new Map([['reply-origin', 'actor-owner']]), compressPayload: false },
    target
  );
  await boundSession.send(last).packetName('ProbeNotify').metadata('push-index', 'last').submit();

  assert.equal(await admitted, true, 'Current Actor owner push after stale-ref bind');
  await received;
  const [firstPush, reply, lastPush] = submitted.map(decodeStreamFrame);
  const header = decodeStreamHeader(reply.header);
  assert.equal(header.kind, ZLinkStreamMessageKind.Response);
  assert.equal(header.requestSeq, 73n);
  assert.equal(header.metadata.get('reply-origin'), 'actor-owner');
  assert.equal(header.codec, ZLinkStreamCodec.Protobuf);
  assert.deepEqual([...reply.payload], [...Probe.encode(response).finish()]);
  for (const [push, value, index] of [[firstPush, first, 'first'], [lastPush, last, 'last']]) {
    const pushHeader = decodeStreamHeader(push.header);
    assert.equal(pushHeader.kind, ZLinkStreamMessageKind.Send);
    assert.equal(pushHeader.name, 'ProbeNotify');
    assert.equal(pushHeader.metadata.get('push-index'), index);
    assert.equal(pushHeader.codec, ZLinkStreamCodec.Protobuf);
    assert.deepEqual([...push.payload], [...Probe.encode(value).finish()]);
    assert.equal(Probe.decode(push.payload).number, 0);
  }
  assert.equal(lastPush.payload.length, 0);
  assert.equal(Probe.decode(lastPush.payload).text, '');
  assert.deepEqual(submitted, expected);
});
