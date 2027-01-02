'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { ZLinkMessage } = require('../../packages/framework/dist');
const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');
const {
  decodeStreamHeader,
  ZLinkStreamHeaderFlags
} = require('../../packages/framework/dist/runtime/streams/protocol');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');

const text = 'a'.repeat(256);
const newText = 'written by the Session handler';

async function until(read, description) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (await read()) return;
    await wait(10);
  }
  assert.fail(description);
}

/** `gateway` owns the Session and one Actor; `play` owns the other Actor. */
async function startHosts(t) {
  const mesh = `compressed-relay-${randomUUID()}`;
  const store = createEmptyInMemoryLocationStoreForTesting();
  const received = [];
  const packets = [];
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
  class AskHandler {
    handle(_entry, _actor, _context, message) {
      received.push(message.text);
      return { text: message.text };
    }
  }
  class NoteHandler {
    handle(_entry, _actor, _context, message) {
      received.push(message.text);
    }
  }
  class SessionFactory {
    create(context) {
      return {
        context,
        async onDispatch(dispatch, payload) {
          const message = payload.decode();
          if (dispatch.packetName === 'Bind') {
            await context.actors.bind(
              await gatewayApp.get(nest.ZLINK_ACTOR_MANAGER).find(message.actorId)
            );
            await context.client.reply({ bound: true }).submit();
          } else {
            await dispatch.actor.relay(
              message.newPayload ? ZLinkMessage.from({ text: newText }) : payload
            );
          }
        }
      };
    }
  }
  const target = { entrySpot: () => Entry, actor: () => Player };
  nest.zlinkEntrySpotActorRequestHandler({ ...target, packetName: 'Ask' })(AskHandler);
  nest.zlinkEntrySpotActorSendHandler({ ...target, packetName: 'Note' })(NoteHandler);
  const providers = [PlayerFactory, Entry, AskHandler, NoteHandler, SessionFactory];
  for (const type of providers) Injectable()(type);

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
      builder
        .addStreamNode('clients')
        .bind('ws://127.0.0.1:0')
        .enableActorDispatch()
        .registerSession(SessionFactory);
    }
    class App {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(App);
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
  const owners = [];
  for (const [actorId, role, app] of [
    ['same-node', 'gateway', gatewayApp],
    ['other-node', 'play', playApp]
  ]) {
    const actors = app.get(nest.ZLINK_ACTOR_MANAGER);
    const { status } = await actors.getOrCreate(actorId, `${role}-player`).inMesh(mesh).submit();
    assert.equal(status, 'created');
    owners.push(
      String((await gatewayApp.get(nest.ZLINK_ACTOR_MANAGER).find(actorId)).nodeRid)
    );
    // A Node Actor does not look at the compression flag, so read the packet that its host got.
    const entry = app.get(nest.ZLINK_FRAMEWORK_RUNTIME).spotNodeRuntime.entryActivations.get(mesh);
    const dispatch = entry.dispatchActorPacket.bind(entry);
    t.mock.method(entry, 'dispatchActorPacket', (delivery, ...args) => {
      const [header, payload] = delivery.parts.map((part) => part.data());
      const { name, flags } = decodeStreamHeader(header);
      if (name === 'Ask' || name === 'Note') {
        packets.push({
          name,
          compressed: (flags & ZLinkStreamHeaderFlags.PayloadCompressed) !== 0,
          text: JSON.parse(Buffer.from(payload).toString('utf8')).text
        });
      }
      return dispatch(delivery, ...args);
    });
  }
  assert.notEqual(owners[0], owners[1]);

  return {
    received,
    packets,
    async connect(actorId) {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint: gatewayApp
          .get(nest.ZLINK_FRAMEWORK_RUNTIME)
          .getListenerStatus('stream', 'clients').endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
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

test('a relayed packet is the same with and without compression', async (t) => {
  const { received, packets, connect } = await startHosts(t);

  for (const actorId of ['same-node', 'other-node']) {
    const actor = await connect(actorId);
    for (const newPayload of [false, true]) {
      const expected = newPayload ? newText : text;
      for (const compressed of [false, true]) {
        const name = [
          actorId,
          newPayload ? 'new payload' : 'received payload',
          compressed ? 'compressed' : 'plain'
        ].join(' / ');
        const prepare = (call, packetName) =>
          compressed ? call.packetName(packetName).compress() : call.packetName(packetName);

        await t.test(`${name} / request`, async () => {
          received.length = packets.length = 0;
          const reply = await prepare(actor.request({ text, newPayload }), 'Ask').submit();
          assert.deepEqual(reply, { text: expected });
          assert.deepEqual(received, [expected]);
          assert.deepEqual(packets, [{ name: 'Ask', compressed: false, text: expected }]);
        });
        await t.test(`${name} / send`, async () => {
          received.length = packets.length = 0;
          await prepare(actor.send({ text, newPayload }), 'Note').submit();
          await until(() => received.length > 0, 'the Actor received nothing');
          assert.deepEqual(received, [expected]);
          assert.deepEqual(packets, [{ name: 'Note', compressed: false, text: expected }]);
        });
      }
    }
  }
});
