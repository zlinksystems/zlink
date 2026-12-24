'use strict';

// Spot Actor membership §4: the completion carries the optional reply that OnActorJoin returned.
// A Protobuf reply whose fields all have default values encodes to an empty body and is still a reply.
const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const protobuf = require('protobufjs');
const nest = require('../../packages/nestjs/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');

const MESH = 'join-protobuf-reply';
const { root } = protobuf.parse('syntax = "proto3"; message Reply { string text = 1; }');
const Reply = root.lookupType('Reply').ctor;
class Notice {
  constructor(text) {
    this.text = text;
  }
}

const replies = {
  'empty Protobuf': { create: () => new Reply(), type: Reply, text: '' },
  Protobuf: { create: () => new Reply({ text: 'typed' }), type: Reply, text: 'typed' },
  JSON: { create: () => new Notice('plain'), type: Notice, text: 'plain' },
  no: undefined
};
const cases = ['same-node', 'other-node'].flatMap((room) =>
  [true, false].flatMap((accepted) =>
    Object.keys(replies).map((name) => ({
      actorId: `${room}/${accepted ? 'accepted' : 'rejected'}/${name}`,
      room,
      accepted,
      reply: replies[name]
    }))
  )
);

async function waitFor(condition, description) {
  const deadline = performance.now() + 10_000;
  while (!condition()) {
    assert.ok(performance.now() < deadline, description);
    await delay(10);
  }
}

test('a Join completion carries the reply of OnActorJoin', { timeout: 120_000 }, async (t) => {
  const locations = new ZLinkInMemoryProviderLocationStore();
  const relocations = new MemoryRelocationStore();
  const completions = new Map();
  const apps = [];
  t.after(async () => {
    for (const app of apps.reverse()) await app.close();
  });

  class Join {
    constructor(room) {
      this.room = room;
    }
  }
  class Player {
    constructor(context) {
      this.context = context;
    }
    async onJoinCompleted(completion) {
      completions.set(this.context.actorId, completion);
    }
  }
  class Factory {
    create(context) {
      return new Player(context);
    }
  }
  class Entry {}
  class Room {
    onActorJoin(actorId) {
      const { accepted, reply } = cases.find((entry) => entry.actorId === actorId);
      return reply === undefined ? { accepted } : { accepted, reply: reply.create() };
    }
  }
  class JoinHandler {
    handle(_entry, actor, _context, { room }) {
      actor.context.joinSpot(room).defer();
    }
  }
  nest.zlinkEntrySpotActorSendHandler({
    entrySpot: () => Entry,
    actor: () => Player,
    packetName: 'Join'
  })(JoinHandler);

  async function start(room) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(locations)
      .addRelocationStore(relocations);
    builder.configureLocations().pollingIntervalMs(20);
    builder
      .addRouteMesh(MESH)
      .listen('tcp://127.0.0.1:0')
      .objects()
      .server()
      .addEntrySpot(Entry, 'Player')
      .addActorFactory('Player', Factory, (factory) => factory.recreateOnRelocation())
      .addSpotFactory(room, Room, (factory) => factory.disableRelocation());
    class Host {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers: [JoinHandler] })(
      Host
    );
    const app = await NestFactory.createApplicationContext(Host, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    await waitFor(() => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, `${room} is ready`);
    await app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(room, room).inMesh(MESH).submit();
    return app;
  }

  const source = await start('same-node');
  // The Actors are created while this is the only node that can own them.
  for (const { actorId } of cases)
    await source.get(nest.ZLINK_ACTOR_MANAGER).create(actorId, 'Player').inMesh(MESH).submit();
  await start('other-node');
  await waitFor(
    () =>
      apps.every(
        (app) => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount === 1
      ),
    'the nodes admitted each other'
  );

  for (const { actorId, room, accepted, reply } of cases) {
    await t.test(actorId, async () => {
      await source.get(nest.ZLINK_ACTOR_CLIENT).sendToActor(actorId, new Join(room)).submit();
      await waitFor(() => completions.has(actorId), `${actorId} completed`);
      const completion = completions.get(actorId);
      assert.equal(completion.status, accepted ? 'accepted' : 'rejected');
      if (reply === undefined) {
        assert.equal(completion.reply, undefined);
        return;
      }
      assert.notEqual(completion.reply, undefined, 'the reply is missing');
      const decoded = completion.reply.decode(reply.type);
      assert.ok(decoded instanceof reply.type, `decoded ${JSON.stringify(decoded)}`);
      assert.equal(decoded.text, reply.text);
    });
  }
});
