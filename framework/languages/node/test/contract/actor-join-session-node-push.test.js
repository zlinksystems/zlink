'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { inspect } = require('node:util');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const deferred = require('./helpers/deferred.cjs');

const timeout = 10_000;
const actorId = 'player';
const roomId = 'room';

class Push {
  static packetName = 'Push';
}

async function until(read, description) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await read()) return;
    await wait(10);
  }
  assert.fail(description);
}

test(
  'an Actor that joins a Spot on the node of its Session pushes to that Session',
  { timeout: 60_000 },
  async (t) => {
    const mesh = `session-node-${randomUUID()}`;
    const locations = new ZLinkInMemoryProviderLocationStore();
    const relocations = new MemoryRelocationStore();
    const completed = deferred();
    const closing = [];
    let sessionApp;
    t.after(async () => {
      for (const close of closing.reverse()) await close();
    });

    class Player {
      constructor(context, host) {
        this.context = context;
        this.host = host;
      }

      push(step) {
        return this.context.boundSession
          .send({ step, host: this.host })
          .packetName('Push')
          .submit();
      }

      async onJoinCompleted(result) {
        try {
          await this.push('completed');
          completed.resolve({ status: result.status });
        } catch (error) {
          completed.resolve({ error });
        }
      }
    }
    class PlayerState {
      capture() {
        return new Uint8Array();
      }

      restore() {}
    }
    class Entry {
      onCreateActor() {
        return { accepted: true };
      }

      onJoinedActor() {}

      onLeaveActor() {}
    }
    class Room {
      onCreate() {
        return { accepted: true };
      }

      onActorJoin() {
        return { accepted: true };
      }

      onJoinedActor() {}
    }
    class MoveHandler {
      handle(_spot, actor) {
        actor.context.joinSpot(roomId).timeout(timeout).defer();
        return { host: actor.host };
      }
    }
    class AskHandler {
      async handle(_spot, actor) {
        await actor.push('later');
        return { host: actor.host };
      }
    }
    class SessionFactory {
      create(context) {
        return {
          context,
          async onDispatch(dispatch, payload) {
            if (dispatch.packetName !== 'Bind') return await dispatch.actor.relay(payload);
            await context.actors.bind(await sessionApp.get(nest.ZLINK_ACTOR_MANAGER).find(actorId));
            await context.client.reply({ bound: true }).submit();
          }
        };
      }
    }
    nest.zlinkEntrySpotActorRequestHandler({
      actor: () => Player,
      entrySpot: () => Entry,
      packetName: 'Move'
    })(MoveHandler);
    nest.zlinkSpotActorRequestHandler({
      actor: () => Player,
      spot: () => Room,
      packetName: 'Ask'
    })(AskHandler);
    const shared = [PlayerState, Entry, MoveHandler];
    const sessionOnly = [Room, AskHandler, SessionFactory];
    for (const type of [...shared, ...sessionOnly]) Injectable()(type);

    async function start(host) {
      class PlayerFactory {
        create(context) {
          return new Player(context, host);
        }
      }
      Injectable()(PlayerFactory);
      const builder = nest
        .zlinkFramework()
        .addLocationStore(locations)
        .addRelocationStore(relocations);
      builder.configureLocations().pollingIntervalMs(20);
      const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
      route.channel(mesh).server();
      const objects = route
        .objects()
        .server()
        .addEntrySpot(Entry, 'player')
        .addActorFactory('player', PlayerFactory, (factory) =>
          factory.preserveStateWith(PlayerState)
        );
      if (host === 'session') {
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
        providers: [PlayerFactory, ...shared, ...(host === 'session' ? sessionOnly : [])]
      })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      closing.push(() => app.close());
      await until(() => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, `${host} not ready`);
      return app;
    }

    // The Actor starts on the only host there is; the Session and the room are on the other one.
    const actorApp = await start('actor');
    const created = await actorApp
      .get(nest.ZLINK_ACTOR_MANAGER)
      .getOrCreate(actorId, 'player')
      .inMesh(mesh)
      .submit();
    assert.equal(created.status, 'created');
    sessionApp = await start('session');
    await until(
      () =>
        [actorApp, sessionApp].every(
          (app) => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount > 0
        ),
      'the hosts did not admit each other'
    );
    const { spot: room } = await sessionApp
      .get(nest.ZLINK_SPOT_MANAGER)
      .getOrCreate(roomId, 'room')
      .inMesh(mesh)
      .submit();
    const owner = async () =>
      String((await sessionApp.get(nest.ZLINK_ACTOR_MANAGER).find(actorId)).nodeRid);
    assert.notEqual(await owner(), String(room.nodeRid));

    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint: sessionApp.get(nest.ZLINK_FRAMEWORK_RUNTIME).getListenerStatus('stream', 'clients')
        .endpoint,
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
    });
    closing.push(() => client.close());
    await client.connect();
    assert.deepEqual(await client.request({}).packetName('Bind').submit(), { bound: true });
    const actor = client.actor(actorId);
    const pushes = [];
    actor.on(Push, ({ payload }) => pushes.push(payload));

    assert.deepEqual(await actor.request({}).packetName('Move').timeout(timeout).submit(), {
      host: 'actor'
    });
    const completion = await completed.promise;
    assert.deepEqual(completion, { status: 'accepted' }, inspect(completion));
    // The room handles this request only after the Session route names the new owner.
    assert.deepEqual(await actor.request({}).packetName('Ask').timeout(timeout).submit(), {
      host: 'session'
    });
    assert.equal(await owner(), String(room.nodeRid));
    // One Session keeps the order of its frames, so both pushes precede the reply.
    assert.deepEqual(pushes, [
      { step: 'completed', host: 'session' },
      { step: 'later', host: 'session' }
    ]);
  }
);
