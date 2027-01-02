const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');
require('reflect-metadata');

const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const protobuf = require('protobufjs');
const framework = require('../../packages/framework/dist/internal');
const payloadCodec = require('../../packages/framework/dist/runtime/messaging/payload-codec');
const nodeJson = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
const {
  createCodecRegistry
} = require('../../packages/framework/dist/contracts/Configuration/RegistrationCodecRegistry');
const nestjs = require('../../packages/nestjs/dist');
const {
  decodeChannelReply
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkSourceSpotRouter
} = require('../../packages/framework/dist/runtime/channels/source-spot-router');
const {
  SPOT_DIRECT_ENVELOPE
} = require('../../packages/framework/dist/runtime/channels/spot-direct-envelope');
const {
  ZLinkSpotRoutePacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-route-packet-dispatch');
const connector = require('../../packages/stream-connector/dist');
const portableJson = require('@zlink-systems/stream-wire/internal/json');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const { waitForClientServerStatus } = require('./helpers/client-server-readiness');
const { createPbjsFixture } = require('./helpers/pbjs-fixture');

const registry = createCodecRegistry(undefined).registeredSerializers;
const ReflectionKept = protobuf
  .parse(
    `
    syntax = "proto3";
    message Kept {
      repeated uint32 ids = 1;
      oneof choice { string text = 2; uint32 number = 3; }
    }
  `
  )
  .root.lookupType('Kept').ctor;
const fields = { ids: [1, 2], text: 'kept' };
const refusal =
  /framework-json-v1 does not accept Protobuf message '(?:zlink\.codec\.generated\.)?Kept'\. If it is inside another value, send it as the message itself\. If it is the whole value, send it with the Protobuf codec\./;
const decodeRefusal =
  /framework-json-v1 cannot decode Protobuf message 'Kept'\. The payload or reply arrived as JSON; its sender must send the message itself with the Protobuf codec\./;

const shapes = {
  'value itself': (message) => message,
  field: (message) => ({ body: message }),
  'list value': (message) => [message],
  'list field': (message) => ({ items: [null, message] }),
  map: (message) => ({ items: { key: message } }),
  'Map value': (message) => ({ items: new Map([['key', message]]) }),
  'Map key': (message) => ({ items: new Map([[message, 'value']]) }),
  'Set value': (message) => ({ items: new Set([message]) }),
  'object inside Map': (message) => ({ items: new Map([['key', { body: message }]]) }),
  'Map field': (message) => ({ items: Object.assign(new Map(), { body: message }) }),
  'Set field': (message) => ({ items: Object.assign(new Set(), { body: message }) }),
  'two levels deep': (message) => ({ outer: { inner: { body: message } } })
};

test('Framework and Connector JSON refuse every generated class in every position', (t) => {
  const generate = createPbjsFixture(t);
  const staticKept = (name, options) => require(generate(name, options)).zlink.codec.generated.Kept;
  const classes = {
    reflection: ReflectionKept,
    'static with toJSON': staticKept('kept.js', []),
    'static without toJSON': staticKept('kept-no-convert.js', ['--no-convert'])
  };
  const encoders = {
    'Framework payload': (value) => payloadCodec.encodeFrameworkPayload(value, new Map()),
    'Framework JSON': (value) => nodeJson.stringifyFrameworkJsonV1(value),
    'Framework JSON with a replacer': (value) =>
      nodeJson.stringifyFrameworkJsonV1(value, undefined, (_key, item) => item),
    'Connector JSON': (value) => connector.toJson(value),
    'Connector JSON with a replacer': (value) =>
      portableJson.stringifyFrameworkJsonV1(value, undefined, (_key, item) => item)
  };

  for (const [className, Kept] of Object.entries(classes)) {
    for (const [shape, wrap] of Object.entries(shapes)) {
      for (const [encoder, encode] of Object.entries(encoders)) {
        assert.throws(
          () => encode(wrap(new Kept(fields))),
          (error) => error instanceof TypeError && refusal.test(error.message),
          `${className} / ${shape} / ${encoder}`
        );
      }
    }
  }
});

test('a schema does not hide a Protobuf message from the encoder', () => {
  const schema = {
    type: 'object',
    properties: { body: { type: 'object', properties: {}, required: [] } },
    required: ['body']
  };
  const collectionSchema = {
    type: 'object',
    properties: { items: { type: 'object', properties: {}, required: [] } },
    required: ['items']
  };
  for (const json of [nodeJson, portableJson]) {
    assert.throws(
      () => json.stringifyFrameworkJsonV1({ body: new ReflectionKept(fields) }, schema),
      refusal
    );
    assert.throws(
      () =>
        json.stringifyFrameworkJsonV1(
          { items: new Map([['key', new ReflectionKept(fields)]]) },
          collectionSchema
        ),
      refusal
    );
  }
});

test('plain objects and explicit conversions keep their JSON', () => {
  const plain = { body: fields, items: [fields] };
  const expected = JSON.stringify(plain);
  assert.equal(nodeJson.stringifyFrameworkJsonV1(plain), expected);
  assert.equal(portableJson.stringifyFrameworkJsonV1(plain), expected);
  const cyclicMap = new Map();
  cyclicMap.set(cyclicMap, cyclicMap);
  const cyclicSet = new Set();
  cyclicSet.add(cyclicSet);
  for (const value of [
    new Map([['key', { nested: 1 }]]),
    new Set(['value']),
    { map: new Map([['key', 'value']]), set: new Set([1, 2]) },
    cyclicMap,
    cyclicSet
  ]) {
    const expectedJson = JSON.stringify(value);
    assert.equal(nodeJson.stringifyFrameworkJsonV1(value), expectedJson);
    assert.equal(portableJson.stringifyFrameworkJsonV1(value), expectedJson);
  }

  class Ordinary {
    constructor() {
      this.text = 'ordinary';
    }
  }
  assert.equal(
    nodeJson.stringifyFrameworkJsonV1({ body: new Ordinary() }),
    '{"body":{"text":"ordinary"}}'
  );

  function convert(key, item) {
    return this[key] instanceof ReflectionKept ? { ...fields } : item;
  }
  const converted = { body: new ReflectionKept(fields) };
  assert.equal(
    portableJson.stringifyFrameworkJsonV1(converted, undefined, convert),
    JSON.stringify({ body: fields })
  );
});

test('JSON decode refuses a Protobuf class for payloads, replies and the Connector', () => {
  const json = Buffer.from('{"ids":[1]}');
  for (const [part, source] of [
    ['payload', undefined],
    ['reply', 'channel'],
    ['reply', 'actor']
  ]) {
    assert.throws(
      () =>
        payloadCodec.decodeFrameworkPayloadMessage(
          json,
          registry,
          ReflectionKept,
          'application/json',
          'Kept',
          part,
          source
        ),
      decodeRefusal
    );
  }
  assert.throws(
    () =>
      connector.fromJson({
        codec: connector.ZlinkStreamCodec.Json,
        payload: json,
        messageType: ReflectionKept
      }),
    decodeRefusal
  );
});

test('a top-level Protobuf message keeps the Protobuf codec', () => {
  const encoded = payloadCodec.encodeFrameworkPayload(new ReflectionKept(fields), registry);
  assert.equal(encoded.contentType, 'application/x-protobuf');
  assert.deepEqual([...encoded.message.data()], [...ReflectionKept.encode(fields).finish()]);
});

test('Connector send and request end with ValidationFailed and write nothing', async () => {
  const frames = [];
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://127.0.0.1:19000',
    transportFactory: {
      async connect() {
        return {
          async write(frame) {
            frames.push(frame);
          },
          async read() {},
          async close() {}
        };
      }
    }
  });
  try {
    await client.connect();
    for (const wrap of Object.values(shapes)) {
      for (const operation of ['send', 'request']) {
        assert.throws(
          () => client[operation](wrap(new ReflectionKept(fields))),
          (failure) =>
            failure instanceof connector.ZlinkStreamException &&
            failure.error.code === connector.ZlinkStreamErrorCode.ValidationFailed &&
            refusal.test(failure.message)
        );
      }
    }
    assert.equal(frames.length, 0);
  } finally {
    await client.close();
  }
});

test('channel send and request reach nobody and a refused reply ends as an error reply', async () => {
  const received = [];
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      work: {
        server: { bind: 'tcp://127.0.0.1:0' },
        sendHandlers: [
          { packetName: 'Carrier', handler: { handle: (value) => received.push(value) } }
        ],
        requestHandlers: [
          {
            packetName: 'Carrier',
            handler: {
              handle(value) {
                received.push(value);
                return value.text === 'refused reply'
                  ? { body: new ReflectionKept(fields) }
                  : { text: value.text };
              }
            }
          }
        ]
      }
    }
  });
  const server = new framework.ZLinkFrameworkRuntimeHost({ registration: serverRegistration });
  await server.start();
  const clientRegistration = framework.createFrameworkRegistration({
    channels: {
      work: {
        client: { manualConnections: [server.getListenerStatus('clientServer', 'work').endpoint] }
      }
    }
  });
  const client = new framework.ZLinkFrameworkRuntimeHost({ registration: clientRegistration });
  try {
    await client.start();
    const channel = new framework.DefaultZLinkChannelClient(
      clientRegistration,
      client.channelTransport
    );
    await waitForClientServerStatus(
      client.clientServerRuntime,
      'work',
      (status) => status.readyTargetCount === 1,
      5000
    );
    const refused = new Carrier('refused', new ReflectionKept(fields));

    await assert.rejects(async () => channel.sendToChannel('work', refused).submit(), refusal);
    await assert.rejects(async () => channel.requestToChannel('work', refused).submit(), refusal);
    for (const collection of [
      new Map([['key', new ReflectionKept(fields)]]),
      new Map([[new ReflectionKept(fields), 'value']]),
      new Set([new ReflectionKept(fields)]),
      new Map([['key', { body: new ReflectionKept(fields) }]])
    ]) {
      await assert.rejects(
        async () => channel.requestToChannel('work', new Carrier('refused', collection)).submit(),
        refusal
      );
    }
    await assert.rejects(
      async () => channel.requestToChannel('work', new Carrier('refused reply')).submit(),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure &&
        error.message === 'The request failed.'
    );
    assert.deepEqual(await channel.requestToChannel('work', new Carrier('valid')).submit(), {
      text: 'valid'
    });
    assert.deepEqual(
      received.map((value) => value.text),
      ['refused reply', 'valid']
    );
  } finally {
    await client.stop();
    await server.stop();
  }
});

test('Node direct send and request fail the caller before submission', async () => {
  let submissions = 0;
  const node = {
    isObjectClientNodeDirectTarget: () => false,
    routingId: 'self',
    sendToNode: () => submissions++,
    requestToNode: () => submissions++
  };
  const transport = new framework.ZLinkRuntimeRouteTransport(
    () => undefined,
    undefined,
    () => ({ meshNode: () => node, meshCompletionTable: () => undefined })
  );
  const client = new framework.DefaultZLinkRouteClient(
    framework.createFrameworkRegistration({
      spotNodes: { mesh: { router: { bind: 'inproc://protobuf-in-json' } } }
    }),
    transport
  );
  const refused = new Carrier('refused', new ReflectionKept(fields));
  await assert.rejects(async () => client.sendToNode('mesh', 'peer', refused).submit(), refusal);
  await assert.rejects(async () => client.requestToNode('mesh', 'peer', refused).submit(), refusal);
  assert.equal(submissions, 0);
});

test(
  'Logical Multicast refuses a nested Protobuf message and delivers a top-level one',
  { timeout: 30000 },
  async (t) => {
    // A reflection class has no name to use as the packet name.
    const { Kept } = require(createPbjsFixture(t)('multicast.js', ['--no-convert'])).zlink.codec
      .generated;
    const hostClock = fixedRidHostClock(t);
    const received = [];
    let deliver;
    const delivered = new Promise((resolve) => (deliver = resolve));
    class Subscription {
      static messageType = () => Kept;
      handle(_spot, event) {
        received.push(event);
        deliver();
      }
    }
    class Room {
      configure() {
        this.context.handlers.addSubscribe(Subscription, 'events', 'changed');
      }
    }
    Injectable({ scope: Scope.TRANSIENT })(Subscription);
    Injectable({ scope: Scope.TRANSIENT })(Room);
    const builder = nestjs.zlinkFramework().options({
      locations: { storeInstance: new ZLinkInMemoryLocationStore(), options: { ownerLeaseFencingMarginMs: 1_100 } }
    });
    const mesh = builder
      .addRouteMesh('protobuf-multicast')
      .listen('tcp://127.0.0.1:0')
      .routingId('protobuf-multicast-node');
    mesh.channel('events').server();
    mesh
      .objects()
      .server()
      .addSpotFactory('room', Room, (factory) => factory.disableRelocation());
    class App {}
    Module({
      imports: [nestjs.ZLinkModule.forRoot(builder.build())],
      providers: [Room, Subscription]
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    try {
      await finishFixedRidHostStartup(
        app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
        hostClock,
        framework.ZLinkFrameworkRuntimeState.Preparing
      );
      await app.get(nestjs.ZLINK_SPOT_MANAGER).create('room').inMesh('protobuf-multicast').submit();
      const publisher = app.get(nestjs.ZLINK_SPOT_PUBLISHER_CLIENT);
      const publish = async (event) =>
        publisher.publish('protobuf-multicast', 'events', 'changed', event).submit();

      await assert.rejects(publish(new Carrier('refused', new Kept(fields))), refusal);
      await publish(new Kept(fields));
      await Promise.race([
        delivered,
        require('node:timers/promises')
          .setTimeout(5000, undefined, { ref: false })
          .then(() => {
            throw new Error('Multicast delivery timed out');
          })
      ]);
      assert.equal(received.length, 1);
      assert.ok(received[0] instanceof Kept);
      assert.deepEqual([...received[0].ids], fields.ids);
      assert.equal(received[0].text, fields.text);
    } finally {
      await app.close();
    }
  }
);

test('source Spot send and request keep their JSON bytes and carry Protobuf by its codec', async () => {
  const codecs = { serializers: registry };
  const target = { routerChannelId: 'mesh', targetNodeRid: 'peer', spotId: 'target' };
  const router = new ZLinkSourceSpotRouter(1000);
  const submitted = [];
  const part = (bytes) => ({
    data: () => Buffer.from(bytes),
    size: () => bytes.length,
    close() {}
  });
  const copy = (parts) => parts.map((value) => part(value.data?.() ?? value));
  const sourceSpot = {
    async sendToSpot(_node, _spot, parts) {
      submitted.push(copy(parts));
    },
    requestToSpot(_node, _spot, parts) {
      submitted.push(copy(parts));
      throw new Error('captured');
    }
  };
  const call = {
    send: (value, metadata) => router.send(sourceSpot, target, 'Ask', value, metadata, codecs),
    request: (value) =>
      router.request(
        sourceSpot,
        target,
        'Ask',
        value,
        1000,
        undefined,
        undefined,
        undefined,
        undefined,
        codecs
      )
  };

  const value = { text: 'é"\n', list: [1, null, { deep: true }], omitted: undefined };
  const metadata = new Map([['trace', 'a"b']]);
  await call.send(value, metadata);
  await assert.rejects(call.request(value), /captured/);
  for (const [index, kind, sent] of [
    [0, 3 /* ZLinkChannelMessageKind.Command */, metadata],
    [1, 1 /* ZLinkChannelMessageKind.Request */, new Map()]
  ]) {
    assert.equal(submitted[index].length, 1);
    const bytes = submitted[index][0].data();
    const { correlationId, deadline } = JSON.parse(bytes.toString());
    if (index === 1) {
      assert.equal(typeof deadline, 'string');
      assert.equal(new Date(deadline).toISOString(), deadline);
    } else {
      assert.equal(deadline, undefined);
    }
    // Compare every byte, including field order, using the captured UTC instant.
    assert.equal(
      bytes.toString(),
      JSON.stringify({
        marker: SPOT_DIRECT_ENVELOPE,
        deadline,
        kind,
        channelName: 'mesh',
        packetName: 'Ask',
        correlationId,
        payload: value,
        metadata: Object.fromEntries(sent)
      })
    );
    assert.equal(typeof correlationId, index === 0 ? 'undefined' : 'string');
  }

  submitted.length = 0;
  const refused = new Carrier('refused', new ReflectionKept(fields));
  await assert.rejects(async () => call.send(refused), refusal);
  await assert.rejects(async () => call.request(refused), refusal);
  assert.equal(submitted.length, 0);

  const message = new ReflectionKept(fields);
  await call.send(message);
  await assert.rejects(call.request(message), /captured/);
  assert.equal(submitted.length, 2);
  for (const [index, parts] of submitted.entries()) {
    const received = [];
    class AskHandler {
      handle(_spot, payload) {
        received.push(payload);
        return new ReflectionKept({ ids: [3], text: 'reply' });
      }
    }
    const replies = [];
    const reply = {
      message(replied) {
        replies.push(...copy([replied]));
        return reply;
      },
      submit() {}
    };
    const dispatch = new ZLinkSpotRoutePacketDispatch({
      packetHandlers: new Map([
        ['Ask', [{ handlerType: AskHandler, messageType: { type: ReflectionKept } }]]
      ]),
      nativeSpotId: 'target',
      serial: { execute: async (work) => work() },
      getTarget: () => ({}),
      messageSerializers: registry
    });
    const request = index === 1;
    assert.equal(
      await dispatch.dispatch({
        parts,
        routingId: 'source',
        requestSeq: request ? 7n : undefined,
        replyToken: request ? 7n : null,
        reply: () => reply
      }),
      true
    );
    assert.equal(received.length, 1);
    assert.ok(received[0] instanceof ReflectionKept);
    assert.deepEqual([...received[0].ids], fields.ids);
    if (request) {
      const answer = decodeChannelReply(replies, codecs, ReflectionKept, 'Ask');
      assert.ok(answer instanceof ReflectionKept);
      assert.equal(answer.text, 'reply');
    } else assert.equal(replies.length, 0);
  }
});

test(
  'session push sends nothing and a refused session reply ends as an error reply',
  { timeout: 30000 },
  async () => {
    const pushFailures = [];
    class SessionFactory {
      async create(context) {
        return {
          context,
          async onDispatch() {
            try {
              await context.client
                .send(new Carrier('refused', new ReflectionKept(fields)))
                .submit();
              pushFailures.push(undefined);
            } catch (error) {
              pushFailures.push(error);
            }
            await context.client.send(new Carrier('valid')).submit();
            await context.client.reply(new Carrier('refused', new ReflectionKept(fields))).submit();
          }
        };
      }
    }
    const builder = nestjs.zlinkFramework();
    builder.addStreamNode('protobuf-json').bind('ws://127.0.0.1:*').registerSession(SessionFactory);
    class App {}
    Module({
      imports: [nestjs.ZLinkModule.forRoot(builder.build())],
      providers: [SessionFactory]
    })(App);
    const app = await createBrowserSafeStreamApp(
      () => NestFactory.createApplicationContext(App, { logger: false, abortOnError: false }),
      'protobuf-json'
    );
    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint: app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).getListenerStatus('stream', 'protobuf-json')
        .endpoint,
      reconnect: { enabled: false },
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
    });
    try {
      const pushes = [];
      client.on(
        'Carrier',
        (message) => {
          pushes.push(message.payload);
        },
        Carrier
      );
      await client.connect();
      await assert.rejects(
        client.request(new Carrier('request')).timeout(10000).submit(),
        (error) => error.error?.code === connector.ZlinkStreamErrorCode.RemoteError
      );
      assert.equal(pushFailures.length, 1);
      assert.match(pushFailures[0]?.message ?? 'push succeeded', refusal);
      assert.deepEqual(pushes, [{ text: 'valid' }]);
    } finally {
      await client.close();
      await app.close();
    }
  }
);

class Carrier {
  constructor(text, body) {
    this.text = text;
    if (body !== undefined) this.body = body;
  }
}

function asMessage(part) {
  const bytes = Buffer.from(part.data?.() ?? part);
  return { data: () => bytes, size: () => bytes.length, close() {} };
}

test('Channel JSON request rejects a declared Protobuf handler before invocation', async () => {
  const wire = require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const {
    ZLinkChannelDispatchPipeline
  } = require('../../packages/framework/dist/runtime/channels/channel-dispatch-pipeline');
  const pipeline = new ZLinkChannelDispatchPipeline({
    dispatchErrors: { flow: { begin() {}, flowCreationEnabled: () => false }, report() {} }
  });
  const parts = wire.encodeChannelEnvelopeParts(
    1,
    'work',
    'Ask',
    { text: 'json' },
    1000,
    undefined,
    undefined,
    wire.newChannelCorrelationId()
  );
  const envelope = wire.decodeChannelEnvelope(parts.map(asMessage));
  let calls = 0;
  let failure;
  await pipeline.dispatchRequest({
    fields: { packetName: 'Ask' },
    envelope,
    context: {},
    messageType: { type: ReflectionKept },
    handler: {
      handle() {
        calls++;
      }
    },
    writeError(error) {
      failure = error;
    }
  });
  assert.equal(calls, 0);
  assert.equal(failure.kind, framework.ZLinkFrameworkErrorKind.ProtocolError);
  assert.match(failure.cause.message, decodeRefusal);
});

test('direct Spot JSON request rejects a declared Protobuf handler before invocation', async () => {
  let calls = 0;
  class AskHandler {
    handle() {
      calls++;
    }
  }
  const dispatch = new ZLinkSpotRoutePacketDispatch({
    packetHandlers: new Map([
      ['Ask', [{ handlerType: AskHandler, messageType: { type: ReflectionKept } }]]
    ]),
    nativeSpotId: 'target',
    serial: { execute: async (work) => work() },
    getTarget: () => ({})
  });
  const replies = [];
  const reply = {
    message(part) {
      replies.push(asMessage(part));
      return reply;
    },
    submit() {}
  };
  const wire = require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const bytes = Buffer.from(
    JSON.stringify({
      marker: SPOT_DIRECT_ENVELOPE,
      kind: 1,
      channelName: 'mesh',
      packetName: 'Ask',
      correlationId: wire.newChannelCorrelationId(),
      payload: fields
    })
  );
  await dispatch.dispatch({
    parts: [{ data: () => bytes }],
    routingId: 'source',
    replyToken: 7n,
    requestSeq: 7n,
    reply: () => reply
  });
  assert.equal(calls, 0);
  assert.throws(
    () => decodeChannelReply(replies),
    (error) => error.message === 'The request failed.'
  );
});

for (const errorFirst of [true, false]) {
  const winner = errorFirst ? 'error' : 'response';
  const options = { timeout: 5000 };
  test('session overlapping replies write one frame when ' + winner + ' wins', options, async (t) => {
    const {
      ZLinkStreamSessionRuntime
    } = require('../../packages/framework/dist/runtime/streams/stream-session-runtime');
    const {
      ZLinkStreamBindingRuntime
    } = require('../../packages/framework/dist/runtime/streams/index');
    const {
      ZLinkBufferMessage
    } = require('../../packages/framework/dist/runtime/backend/runtime-message');
    const {
      zlinkStreamLz4CompressionCodec
    } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
    const {
      decodeStreamFrame,
      decodeStreamHeader,
      ZLinkStreamMessageKind,
      ZLinkStreamCodec
    } = require('../../packages/framework/dist/runtime/streams/protocol');
    const header = {
      requestSeq: 7n,
      name: 'Ask',
      kind: ZLinkStreamMessageKind.Request,
      codec: ZLinkStreamCodec.Json,
      flags: 0,
      metadata: new Map()
    };
    const frames = [];
    const errors = [];
    let release;
    const sending = new Promise((resolve) => (release = resolve));
    let sent;
    const submitted = new Promise((resolve) => (sent = resolve));
    let complete;
    const finished = new Promise((resolve) => (complete = resolve));
    let second;
    let failure;
    let respond;
    let compressed = 0;
    const bindingRuntime = new ZLinkStreamBindingRuntime({
      flowCreationEnabled: () => false,
      streamCompression: {
        codec: {
          compress(bytes) {
            compressed++;
            return zlinkStreamLz4CompressionCodec.compress(bytes);
          }
        }
      },
      messageFactory: {
        createBinaryMessage(bytes) {
          const decoded = decodeStreamHeader(decodeStreamFrame(bytes).header);
          if (!errorFirst && decoded.kind === ZLinkStreamMessageKind.Error) {
            second = respond();
          }
          return ZLinkBufferMessage.from(Buffer.from(bytes));
        }
      }
    });
    const runtimeOptions = {
      bindingRuntime,
      socket: {
        async submit(_route, frame) {
          frames.push(decodeStreamHeader(decodeStreamFrame(frame.data()).header));
          sent();
          await sending;
        }
      },
      onError: (error) => errors.push(error),
      sessionFactory: (context) => ({
        context,
        async onDispatch() {
          respond = () => context.client.reply({ ok: true }).compress().submit();
          try {
            await context.client.reply({ body: new ReflectionKept(fields) }).submit();
          } catch (error) {
            failure = error;
            throw error;
          }
        }
      })
    };
    const session = new ZLinkStreamSessionRuntime(runtimeOptions, 'session');
    t.after(() => session.dispose());
    session.enqueueConnected('tcp://local', 'tcp://peer');
    await session.session;
    session.enqueuePacket(ZLinkBufferMessage.from(Buffer.from('{}')), header, { close: complete });
    try {
      await submitted;
      assert.match(failure.message, refusal);
      if (errorFirst) {
        second = respond();
        release();
        await assert.rejects(second, /already has a reply submission/);
      }
    } finally {
      release();
    }
    await finished;
    if (!errorFirst) await second;
    assert.equal(compressed, 1);
    assert.equal(errors.length, 1);
    assert.equal(errors[0], failure);
    assert.equal(frames.length, 1);
    assert.equal(frames[0].requestSeq, header.requestSeq);
    assert.equal(
      frames[0].kind,
      errorFirst ? ZLinkStreamMessageKind.Error : ZLinkStreamMessageKind.Response
    );
  });
}

// Dispatches one request and returns what its handler's reply left on the reply path.
async function dispatchReply(path, value, accepted) {
  const wire = require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const {
    ZLinkChannelRequestDispatcher,
    ZLinkRoutePacketDispatcher
  } = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
  const clientServer = path === 'ClientServer';
  const result = { calls: 0, submissions: [], reports: [] };
  const dispatchErrors = {
    flow: { begin() {}, flowCreationEnabled: () => false },
    report: (event) => result.reports.push(event)
  };
  const handler = {
    handle() {
      result.calls++;
      return value;
    }
  };
  const dispatcher =
    clientServer || path === 'Mesh Channel'
      ? new ZLinkChannelRequestDispatcher({
          channelName: 'work',
          handlers: new Map([['Ask', { handler }]]),
          dispatchErrors
        })
      : new ZLinkRoutePacketDispatcher({
          routerChannelId: 'work',
          handlers: [{ kind: 'request', packetName: 'Ask', handler }],
          dispatchErrors
        });
  const router = {
    reply() {
      const parts = [];
      const operation = {
        message(part) {
          parts.push(asMessage(part));
          return operation;
        },
        submit() {
          result.submissions.push(parts);
          return accepted;
        }
      };
      return operation;
    }
  };
  const received = {
    parts: wire
      .encodeChannelEnvelopeParts(
        1, // ZLinkChannelMessageKind.Request
        'work',
        'Ask',
        { ok: true },
        1000,
        undefined,
        undefined,
        wire.newChannelCorrelationId(),
        false,
        new Map(),
        clientServer ? 'record' : false
      )
      .map(asMessage),
    sourceNodeRid: 'peer',
    routingId: 'peer',
    replyToken: 7n,
    receivedAt: new Date(),
    reply(parts) {
      result.submissions.push(parts.map(asMessage));
      return accepted ? 0 : 1; // SubmitResult.Ok or a refusal
    }
  };
  if (clientServer || path === 'routed') await dispatcher.dispatch(received, router);
  else await dispatcher.dispatchMesh(received);
  result.decode = () =>
    decodeChannelReply(result.submissions[0], undefined, undefined, 'Ask', clientServer);
  return result;
}

for (const path of ['ClientServer', 'Mesh Channel', 'Node direct', 'routed']) {
  test(path + ' reply that cannot be encoded ends as one error reply', async () => {
    for (const [value, message] of [
      [{ body: new ReflectionKept(fields) }, refusal],
      [{ count: 1n << 100n }, /64-bit integer is outside/]
    ]) {
      const { calls, submissions, reports, decode } = await dispatchReply(path, value, true);
      assert.equal(calls, 1);
      assert.equal(submissions.length, 1);
      assert.throws(
        decode,
        (error) =>
          error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure &&
          error.message === 'The request failed.'
      );
      assert.equal(reports.length, 1);
      assert.equal(reports[0].reason, 'handler_exception');
      assert.equal(reports[0].action, 'reply_error');
      assert.match(reports[0].error.message, message);
    }
  });

  test(path + ' reply that is not accepted gets no second reply', async () => {
    const { calls, submissions, reports, decode } = await dispatchReply(path, { ok: true }, false);
    assert.equal(calls, 1);
    assert.equal(submissions.length, 1);
    assert.deepEqual(decode(), { ok: true });
    assert.equal(reports.length, 1);
    assert.equal(reports[0].reason, 'reply_path_missing');
    assert.equal(reports[0].action, 'drop');
  });
}

test(
  'Mesh Channel and Node direct requesters receive the reply encoding failure',
  { timeout: 30000 },
  async (t) => {
    const hostClock = fixedRidHostClock(t);
    const received = [];
    class CarrierHandler {
      handle(value) {
        received.push(value.text);
        return value.text === 'valid' ? { text: 'valid' } : { body: new ReflectionKept(fields) };
      }
    }
    const requestHandlers = [{ packetName: 'Carrier', handlerType: CarrierHandler }];
    const locations = { options: { ownerLeaseFencingMarginMs: 1_100 } };
    const hosts = [];
    const start = async (mesh) => {
      const registration = framework.createFrameworkRegistration({
        locations,
        spotNodes: { mesh }
      });
      const host = new framework.ZLinkFrameworkRuntimeHost({
        registration,
        providerResolver: { resolve: (type) => new type() }
      });
      hosts.unshift(host);
      await host.start();
      await finishFixedRidHostStartup(
        host,
        hostClock,
        framework.ZLinkFrameworkRuntimeState.Preparing
      );
      return { host, registration };
    };
    try {
      const target = await start({
        router: { routingId: 'target', bind: 'tcp://127.0.0.1:*' },
        routeRequestHandlers: requestHandlers,
        meshChannels: { work: { server: true, requestHandlers } }
      });
      const endpoint = target.host.requireMeshNode(undefined).status().localEndpoint;
      const { host, registration } = await start({
        router: {
          routingId: 'caller',
          bind: 'tcp://127.0.0.1:*',
          manualPeerConnections: [{ peerRid: 'target', endpoint }]
        },
        meshChannels: { work: { client: true } }
      });
      const deadline = Date.now() + 10000;
      while (
        !host.routeMeshRuntime
          .snapshot('mesh')
          .peers.some(
            (peer) =>
              String(peer.nodeRid) === 'target' && peer.state === framework.ZLinkPeerState.Ready
          )
      ) {
        assert.ok(Date.now() < deadline, 'the target peer did not become Ready');
        await new Promise((resolve) => setImmediate(resolve));
      }
      const client = new framework.DefaultZLinkRouteClient(
        registration,
        host.routeTransport,
        host.spotRouterChannelIdForMesh
      );
      for (const request of [
        (packet) => client.requestToChannel('work', packet),
        (packet) => client.requestToNode('mesh', 'target', packet)
      ]) {
        received.length = 0;
        await assert.rejects(
          async () => request(new Carrier('refused reply')).timeout(5000).submit(),
          (error) =>
            error instanceof framework.ZLinkFrameworkException &&
            error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure &&
            error.message === 'The request failed.'
        );
        assert.deepEqual(await request(new Carrier('valid')).timeout(5000).submit(), {
          text: 'valid'
        });
        assert.deepEqual(received, ['refused reply', 'valid']);
      }
    } finally {
      for (const host of hosts) await host.stop();
    }
  }
);
