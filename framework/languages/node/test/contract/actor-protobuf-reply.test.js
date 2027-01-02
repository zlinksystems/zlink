'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const protobuf = require('protobufjs');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist');
const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');
const {
  createCodecRegistry
} = require('../../packages/framework/dist/contracts/Configuration/RegistrationCodecRegistry');
const { encodeActorReply } = require('../../packages/framework/dist/runtime/actors/actor-reply');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');

const { root } = protobuf.parse(`
  syntax = "proto3";
  package zlink.actor.reply;
  message Probe { string text = 1; uint32 number = 2; bytes data = 3; }
  message Empty {}
`);
root.resolveAll();
const Probe = root.lookupType('zlink.actor.reply.Probe').ctor;
const Empty = root.lookupType('zlink.actor.reply.Empty').ctor;
const errorMessage = 'The requested record does not exist.';

const replies = {
  Protobuf: () => new Probe({ text: 'typed', number: 7, data: Buffer.from([1, 2, 3]) }),
  EmptyProtobuf: () => new Empty(),
  Json: () => ({ text: 'plain', items: [1, null, { nested: true }] }),
  Failure: () => {
    throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NotFound, errorMessage);
  }
};

class Yield {
  constructor(actorId, packetName) {
    this.actorId = actorId;
    this.packetName = packetName;
  }
}

function assertTyped(reply) {
  assert.ok(reply instanceof Probe, `expected a Probe, received ${JSON.stringify(reply)}`);
  assert.deepEqual(
    { text: reply.text, number: reply.number, data: [...reply.data] },
    { text: 'typed', number: 7, data: [1, 2, 3] }
  );
}

// The connector codec of an application that sends JSON and receives both formats.
const clientCodec = {
  encode: (value, type) => connector.zlinkStreamJsonCodec.encode(value, type),
  decode: (value, type) =>
    value.codec === connector.ZlinkStreamCodec.Protobuf
      ? type.decode(value.payload)
      : connector.zlinkStreamJsonCodec.decode(value, type)
};

async function until(read, description) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (await read()) return;
    await wait(10);
  }
  assert.fail(description);
}

/** `gateway` owns the Session, the calling Spot and one Actor; `play` owns the other Actor. */
async function startHosts(t) {
  const mesh = `actor-reply-${randomUUID()}`;
  const store = createEmptyInMemoryLocationStoreForTesting();
  const closing = [];
  t.after(async () => {
    for (const close of closing.reverse()) await close();
  });
  let gatewayApp;

  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      return new Player(context);
    }
  }
  class Entry {
    onCreateActor() {
      return { accepted: true };
    }
  }
  class Room {
    onCreate() {
      return { accepted: true };
    }
  }
  class YieldHandler {
    async handle(_spot, { actorId, packetName }) {
      const call = gatewayApp
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, {})
        .packetName(packetName);
      try {
        const reply = await (packetName === 'Json' ? call.yield() : call.yield(Probe));
        if (packetName === 'Protobuf') assertTyped(reply);
        return { reply: packetName === 'Json' ? reply : 'typed' };
      } catch (error) {
        return { kind: error.kind, message: error.message };
      }
    }
  }
  class SessionFactory {
    create(context) {
      return {
        context,
        async onDispatch(dispatch, payload) {
          if (dispatch.packetName !== 'Bind') return await dispatch.actor.relay(payload);
          const { actorId } = payload.decode();
          await context.actors.bind(await gatewayApp.get(nest.ZLINK_ACTOR_MANAGER).find(actorId));
          await context.client.reply({ bound: true }).submit();
        }
      };
    }
  }
  const handlers = Object.entries(replies).map(([packetName, reply]) => {
    class ReplyHandler {
      handle() {
        return reply();
      }
    }
    nest.zlinkEntrySpotActorRequestHandler({
      actor: () => Player,
      entrySpot: () => Entry,
      packetName
    })(ReplyHandler);
    return ReplyHandler;
  });
  nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Yield' })(YieldHandler);
  const shared = [PlayerFactory, Entry, SessionFactory, ...handlers];
  const callers = [Room, YieldHandler];
  for (const type of [...shared, ...callers]) Injectable()(type);

  async function start(role) {
    const builder = nest.zlinkFramework().addLocationStore(store);
    builder.configureLocations().pollingIntervalMs(20);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
    route.channel(mesh).server();
    const objects = route.objects().server();
    objects.addEntrySpot(Entry, `${role}-player`);
    objects.addActorFactory(`${role}-player`, PlayerFactory, (factory) =>
      factory.disableRelocation()
    );
    if (role === 'gateway') {
      objects.addSpotFactory('room', Room, (factory) => factory.disableRelocation());
      builder
        .addStreamNode('clients')
        .bind('ws://127.0.0.1:0')
        .enableActorDispatch()
        .registerSession(SessionFactory);
    }
    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: role === 'gateway' ? [...shared, ...callers] : shared
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    closing.push(() => app.close());
    await until(() => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, `${role} is not ready`);
    return app;
  }

  gatewayApp = await start('gateway');
  const playApp = await start('play');
  await until(
    () =>
      [gatewayApp, playApp].every(
        (app) => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount > 0
      ),
    'the hosts did not admit each other'
  );
  const owners = {};
  for (const [actorId, role, app] of [
    ['same-node', 'gateway', gatewayApp],
    ['other-node', 'play', playApp]
  ]) {
    const actors = app.get(nest.ZLINK_ACTOR_MANAGER);
    const { status } = await actors.getOrCreate(actorId, `${role}-player`).inMesh(mesh).submit();
    assert.equal(status, 'created');
    owners[actorId] = String(
      (await gatewayApp.get(nest.ZLINK_ACTOR_MANAGER).find(actorId)).nodeRid
    );
  }
  assert.notEqual(owners['same-node'], owners['other-node']);
  await gatewayApp.get(nest.ZLINK_SPOT_MANAGER).getOrCreate('caller', 'room').inMesh(mesh).submit();

  return {
    actorClient: gatewayApp.get(nest.ZLINK_ACTOR_CLIENT),
    yieldFromSpot: (actorId, packetName) =>
      gatewayApp
        .get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot('caller', new Yield(actorId, packetName))
        .submit(),
    async connect(actorId) {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint: gatewayApp
          .get(nest.ZLINK_FRAMEWORK_RUNTIME)
          .getListenerStatus('stream', 'clients').endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
        codec: clientCodec
      });
      closing.push(() => client.close());
      await client.connect();
      assert.deepEqual(await client.request({ actorId }).packetName('Bind').submit(), {
        bound: true
      });
      return client.actor(actorId);
    }
  };
}

test('an Actor reply reaches its caller in the format and class the caller asked for', async (t) => {
  const hosts = await startHosts(t);

  for (const actorId of ['same-node', 'other-node']) {
    const session = await hosts.connect(actorId);
    const paths = {
      'Session request': (packetName) => session.request({}).packetName(packetName),
      'Actor client submit': (packetName) =>
        hosts.actorClient.requestToActor(actorId, {}).packetName(packetName)
    };
    for (const [path, call] of Object.entries(paths)) {
      await t.test(`${actorId} / ${path} / Protobuf`, async () => {
        assertTyped(await call('Protobuf').submit(Probe));
      });
      await t.test(`${actorId} / ${path} / empty Protobuf`, async () => {
        assert.ok((await call('EmptyProtobuf').submit(Empty)) instanceof Empty);
      });
      await t.test(`${actorId} / ${path} / JSON`, async () => {
        assert.deepEqual(await call('Json').submit(), replies.Json());
      });
    }
    await t.test(`${actorId} / Session request / error`, async () => {
      await assert.rejects(paths['Session request']('Failure').submit(Probe), (error) => {
        assert.equal(error.message, errorMessage);
        assert.equal(error.error.code, connector.ZlinkStreamErrorCode.RemoteError);
        return true;
      });
    });
    await t.test(`${actorId} / Actor client submit / error`, async () => {
      await assert.rejects(paths['Actor client submit']('Failure').submit(Probe), {
        kind: ZLinkFrameworkErrorKind.NotFound,
        message: errorMessage
      });
    });
    await t.test(`${actorId} / Actor client submit / Protobuf without a class`, async () => {
      await assert.rejects(paths['Actor client submit']('Protobuf').submit(), {
        kind: ZLinkFrameworkErrorKind.TypeMismatch
      });
    });
    await t.test(`${actorId} / Actor client yield / Protobuf`, async () => {
      assert.deepEqual(await hosts.yieldFromSpot(actorId, 'Protobuf'), { reply: 'typed' });
    });
    await t.test(`${actorId} / Actor client yield / JSON`, async () => {
      assert.deepEqual(await hosts.yieldFromSpot(actorId, 'Json'), { reply: replies.Json() });
    });
    await t.test(`${actorId} / Actor client yield / error`, async () => {
      assert.deepEqual(await hosts.yieldFromSpot(actorId, 'Failure'), {
        kind: ZLinkFrameworkErrorKind.NotFound,
        message: errorMessage
      });
    });
  }
});

for (const [format, reply, codec] of [
  ['Protobuf', replies.Protobuf(), protocol.ZLinkStreamCodec.Protobuf],
  ['JSON', replies.Json(), protocol.ZLinkStreamCodec.Json]
]) {
  test(`a followed request returns the ${format} reply of the current owner unchanged`, async () => {
    const request = protocol.encodeStreamHeader({
      kind: protocol.ZLinkStreamMessageKind.Request,
      codec: protocol.ZLinkStreamCodec.Json,
      flags: protocol.ZLinkStreamHeaderFlags.None,
      requestSeq: 9n,
      name: 'Ask',
      metadata: new Map()
    });
    const serializers = createCodecRegistry(undefined).registeredSerializers;
    const encode = (value) =>
      encodeActorReply(
        request,
        protocol.ZLinkStreamMessageKind.Response,
        value,
        serializers,
        false
      );
    const node = {
      requestToActor(_target, _parts, _options, complete) {
        complete({
          terminalResult: 0,
          failureCode: 0,
          parts: encode(reply).map((part) => ZLinkBufferMessage.from(part))
        });
      }
    };
    const relay = new ZLinkActorPacketRelay({
      meshRouters: {},
      spotNodeRuntime: () => ({
        meshNode: () => node,
        meshCompletionTable: () => ({ submit: (start) => new Promise(start) })
      })
    });
    const response = await relay.relayMessageFollow(
      { actorId: 'player', objectGeneration: 1n, nodeRid: 'current', meshName: 'mesh' },
      { actor: { actorId: 'player', generation: 1n, nodeRid: 'current' } },
      [request, Buffer.from('{}')],
      { kind: 'actorRequest', operation: { high: 1n, low: 9n }, hopCount: 1 }
    );
    const [followed] = encode(response);
    assert.deepEqual(followed, encode(reply)[0]);
    const header = protocol.decodeStreamHeader(protocol.decodeStreamFrame(followed).header);
    assert.equal(header.codec, codec);
    assert.equal(header.requestSeq, 9n);
  });
}
