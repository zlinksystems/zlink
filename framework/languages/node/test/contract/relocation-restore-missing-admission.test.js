'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const {
  frameworkRelocationFailureCode
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const nest = require('../../packages/nestjs/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const deferred = require('./helpers/deferred.cjs');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

for (const [closeState, expectedKind, expectedName] of [
  ['closed', framework.ZLinkFrameworkErrorKind.Unavailable, 'Unavailable'],
  ['closing', framework.ZLinkFrameworkErrorKind.NotFound, 'NotFound']
]) {
  test(
    `remote Join fails with ${expectedName} when its Restore reaches a ${closeState} target Spot`,
    { timeout: 15_000 },
    async (t) => {
      const mesh = 'join-close-' + randomUUID();
      const actorId = 'player';
      const spotId = 'room';
      const locations = new ZLinkInMemoryProviderLocationStore();
      const relocations = new MemoryRelocationStore();
      const clock = fixedRidHostClock(t);
      const restoreEntered = deferred();
      const releaseRestore = deferred();
      const restoreReply = deferred();
      const closingEntered = deferred();
      const releaseClose = deferred();
      const joined = deferred();
      const apps = [];
      let closing;
      t.after(async () => {
        releaseClose.resolve();
        releaseRestore.resolve();
        try {
          await closing;
        } finally {
          for (const app of apps.reverse()) await app.close();
        }
      });

      class Player {
        constructor(context) {
          this.context = context;
        }
        onJoinCompleted(result) {
          joined.resolve(result);
        }
      }
      class Factory {
        create(context) {
          return new Player(context);
        }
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
        onLeaveActor() {}
        async onClosing() {
          closingEntered.resolve();
          await releaseClose.promise;
        }
      }
      class Move {
        handle(_spot, actor) {
          actor.context.joinSpot(spotId).defer();
          return { queued: true };
        }
      }
      for (const Type of [Factory, Entry, Room, Move]) Injectable()(Type);
      nest.zlinkEntrySpotActorRequestHandler({
        actor: () => Player,
        entrySpot: () => Entry,
        packetName: 'Move'
      })(Move);

      async function start(role) {
        const builder = nest
          .zlinkFramework()
          .addLocationStore(locations)
          .addRelocationStore(relocations);
        builder.configureDispatch().messageFlow('normal');
        builder.configureLocations().ownerLeaseFencingMarginMs(1_100).pollingIntervalMs(20);
        const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(role);
        route.channel(mesh).server();
        const objects = route.objects().server();
        objects.addEntrySpot(Entry, 'Player');
        objects.addActorFactory('Player', Factory, (factory) => factory.recreateOnRelocation());
        if (role === 'target')
          objects.addSpotFactory('Room', Room, (factory) => factory.disableRelocation());
        class App {}
        Module({
          imports: [nest.ZLinkModule.forRoot(builder.build())],
          providers: [Factory, Entry, Room, Move]
        })(App);
        const app = await NestFactory.createApplicationContext(App, {
          logger: false,
          abortOnError: false
        });
        apps.push(app);
        const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
        await finishFixedRidHostStartup(
          host,
          clock,
          framework.ZLinkFrameworkRuntimeState.Preparing
        );
        assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
        return { app, host };
      }

      const source = await start('source');
      const created = await source.app
        .get(nest.ZLINK_ACTOR_MANAGER)
        .getOrCreate(actorId, 'Player')
        .inMesh(mesh)
        .submit();
      assert.equal(created.status, 'created');
      const target = await start('target');
      for (const { app } of [source, target]) {
        for await (const snapshot of app
          .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
          .observe(mesh, 64, t.signal)) {
          if (snapshot.status.isReady && snapshot.status.readyPeerCount === 1) break;
        }
      }
      const spots = target.app.get(nest.ZLINK_SPOT_MANAGER);
      const room = await spots.getOrCreate(spotId, 'Room').inMesh(mesh).submit();
      assert.equal(String(room.spot.nodeRid), 'target');

      const runtime = target.host.serviceRelocation;
      const replyPrepare = runtime.replyPrepare.bind(runtime);
      t.mock.method(runtime, 'replyPrepare', (record, response) => {
        const submitted = replyPrepare(record, response);
        restoreReply.resolve(response);
        return submitted;
      });
      const prepare = runtime.handlePrepareControl.bind(runtime);
      // The target registers Restore after accepting the Join. Hold it before admission is claimed.
      t.mock.method(runtime, 'handlePrepareControl', async (...args) => {
        restoreEntered.resolve();
        await releaseRestore.promise;
        return prepare(...args);
      });

      const move = source.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, {})
        .packetName('Move')
        .submit();
      await Promise.race([
        restoreEntered.promise,
        move.then(() => restoreEntered.promise),
        joined.promise.then(() => assert.fail('Join ended before target Restore'))
      ]);
      closing = spots.close(room.spot);
      await Promise.race([
        closingEntered.promise,
        closing.then(() => assert.fail('Close ended before onClosing'))
      ]);
      if (closeState === 'closed') {
        releaseClose.resolve();
        assert.equal(await closing, true);
      }
      releaseRestore.resolve();
      const response = await restoreReply.promise;
      assert.equal(response.kind, 'failed', 'target Restore reply kind');
      assert.equal(
        response.failureCode,
        frameworkRelocationFailureCode(expectedKind),
        'target Restore failureCode'
      );
      assert.deepEqual(await move, { queued: true });
      const result = await joined.promise;
      assert.equal(result.status, 'failed');
      assert.equal(result.kind, expectedKind, 'Join terminal failure kind');
      releaseClose.resolve();
      assert.equal(await closing, true);
    }
  );
}
