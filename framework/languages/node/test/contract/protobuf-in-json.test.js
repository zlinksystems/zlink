require('reflect-metadata');

const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const protobuf = require('protobufjs');
const framework = require('../../packages/framework/dist/internal');
const payloadCodec = require('../../packages/framework/dist/runtime/messaging/payload-codec');
const nodeJson = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
const {
  createCodecRegistry
} = require('../../packages/framework/dist/contracts/Configuration/RegistrationCodecRegistry');
const nestjs = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const portableJson = require('@zlink-systems/stream-wire/internal/json');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const { waitForClientServerTargets } = require('./helpers/client-server-readiness');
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
  /framework-json-v1 does not accept Protobuf message 'Kept'\. If it is inside another value, send it as the message itself\. If it is the whole value, send it with the Protobuf codec\./;

const shapes = {
  'value itself': (message) => message,
  field: (message) => ({ body: message }),
  'list value': (message) => [message],
  'list field': (message) => ({ items: [null, message] }),
  map: (message) => ({ items: { key: message } }),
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
  for (const json of [nodeJson, portableJson]) {
    assert.throws(
      () => json.stringifyFrameworkJsonV1({ body: new ReflectionKept(fields) }, schema),
      refusal
    );
  }
});

test('plain objects and explicit conversions keep their JSON', () => {
  const plain = { body: fields, items: [fields] };
  const expected = JSON.stringify(plain);
  assert.equal(nodeJson.stringifyFrameworkJsonV1(plain), expected);
  assert.equal(portableJson.stringifyFrameworkJsonV1(plain), expected);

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
      refusal
    );
  }
  assert.throws(
    () =>
      connector.fromJson({
        codec: connector.ZlinkStreamCodec.Json,
        payload: json,
        messageType: ReflectionKept
      }),
    refusal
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
  await client.close();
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
    await waitForClientServerTargets(client.clientServerRuntime, 'work', 1);
    const refused = new Carrier('refused', new ReflectionKept(fields));

    await assert.rejects(async () => channel.sendToChannel('work', refused).submit(), refusal);
    await assert.rejects(async () => channel.requestToChannel('work', refused).submit(), refusal);
    await assert.rejects(
      async () => channel.requestToChannel('work', new Carrier('refused reply')).submit(),
      (error) => error instanceof framework.ZLinkFrameworkException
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
