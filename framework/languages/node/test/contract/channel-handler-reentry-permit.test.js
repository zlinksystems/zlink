'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
require('reflect-metadata');
const { Module, Injectable, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const nestjs = require('../../packages/nestjs/dist');
const {
  currentApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
const {
  fixedRidHostClock,
  finishFixedRidHostStartup
} = require('../helpers/fixed-rid-host-clock');

async function waitUntil(predicate, timeoutMs = 4_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('Timed out waiting for condition.');
}

async function runReentryScenario({ withFilter }) {
  const hostClock = fixedRidHostClock();
  const actorSentEvents = [];
  const spotJoinedActors = [];

  class ReentryRequest {
    constructor(preSpotId) {
      this.preSpotId = preSpotId;
    }
  }
  class ActorNotice {
    constructor(tag) {
      this.tag = tag;
    }
  }
  class ActorEcho {
    constructor(value) {
      this.value = value;
    }
  }
  class JoinRoom {
    constructor(spotId) {
      this.spotId = spotId;
    }
  }

  class EntrySpot {}
  class PlayerActor {
    constructor(context) {
      this.context = context;
    }
  }
  class PlayerActorFactory {
    create(context) {
      return new PlayerActor(context);
    }
  }
  class ActorNoticeHandler {
    handle(_spot, actor, _context, payload) {
      actorSentEvents.push(`${actor.context.actorId}:${payload.tag}`);
    }
  }
  class ActorEchoHandler {
    handle(_spot, actor, _context, payload) {
      return { actorId: actor.context.actorId, echoed: payload.value };
    }
  }
  class JoinRoomHandler {
    handle(_spot, actor, _context, payload) {
      actor.context.joinSpot(payload.spotId).defer();
      return { joinedSpotId: payload.spotId };
    }
  }
  class RoomSpot {
    onActorJoin(actorId) {
      spotJoinedActors.push(`${this.context.spotId}:${actorId}`);
    }
  }
  class PassThroughFilter {
    async invoke(_context, next) {
      await next();
    }
  }

  let spots;
  let actors;
  let actorClient;

  class ReentryChannelHandler {
    async handle(payload) {
      // Synchronous section (before any await): Actor send/request + Spot create + Spot join.
      const permitBeforeAwait = currentApplicationJobPermit();
      const syncSend = actorClient.sendToActor('actor-sync', new ActorNotice('sync')).submit();
      const syncEchoPromise = actorClient
        .requestToActor('actor-sync', new ActorEcho('sync'))
        .submit();
      const syncSpotPromise = spots.create('room').inMesh('game').submit();
      const syncJoinPromise = actorClient
        .requestToActor('actor-sync', new JoinRoom(payload.preSpotId))
        .submit();

      await new Promise((resolve) => setImmediate(resolve));

      // Post-await section: Actor send/request + Spot create + Spot join.
      const permitAfterAwait = currentApplicationJobPermit();
      const asyncSend = actorClient
        .sendToActor('actor-async', new ActorNotice('after-await'))
        .submit();
      const asyncEchoPromise = actorClient
        .requestToActor('actor-async', new ActorEcho('after-await'))
        .submit();
      const asyncSpot = await spots.create('room').inMesh('game').submit();
      const asyncJoin = await actorClient
        .requestToActor('actor-async', new JoinRoom(asyncSpot.spot.spotId))
        .submit();

      await syncSend.admitted;
      await asyncSend.admitted;
      const syncEcho = await syncEchoPromise;
      const syncSpot = await syncSpotPromise;
      const syncJoin = await syncJoinPromise;
      const asyncEcho = await asyncEchoPromise;

      return {
        hadPermitBeforeAwait: permitBeforeAwait !== undefined,
        hadPermitAfterAwait: permitAfterAwait !== undefined,
        syncEcho,
        syncSpotCreated: Boolean(syncSpot.spot?.spotId),
        syncJoined: syncJoin.joinedSpotId === payload.preSpotId,
        asyncEcho,
        asyncSpotCreated: Boolean(asyncSpot.spot?.spotId),
        asyncJoined: asyncJoin.joinedSpotId === asyncSpot.spot.spotId
      };
    }
  }

  for (const type of [
    EntrySpot,
    PlayerActor,
    PlayerActorFactory,
    ActorNoticeHandler,
    ActorEchoHandler,
    JoinRoomHandler,
    RoomSpot,
    ReentryChannelHandler,
    PassThroughFilter
  ]) {
    Injectable({ scope: Scope.TRANSIENT })(type);
  }
  nestjs.zlinkEntrySpotActorSendHandler({
    entrySpot: () => EntrySpot,
    actor: () => PlayerActor,
    packetName: 'ActorNotice'
  })(ActorNoticeHandler);
  nestjs.zlinkEntrySpotActorRequestHandler({
    entrySpot: () => EntrySpot,
    actor: () => PlayerActor,
    packetName: 'ActorEcho'
  })(ActorEchoHandler);
  nestjs.zlinkEntrySpotActorRequestHandler({
    entrySpot: () => EntrySpot,
    actor: () => PlayerActor,
    packetName: 'JoinRoom'
  })(JoinRoomHandler);

  const builder = nestjs.zlinkFramework().options({
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore(), options: { ownerLeaseFencingMarginMs: 1_100 } }
  });
  if (withFilter) builder.options({ filters: [PassThroughFilter] });
  builder
    .addRouteMesh('game')
    .listen('tcp://127.0.0.1:0')
    .routingId('game-node')
    .objects()
    .server()
    .addEntrySpot(EntrySpot, 'player')
    .addActorFactory('player', PlayerActorFactory, (factory) => factory.disableRelocation())
    .addSpotFactory('room', RoomSpot, (factory) => factory.disableRelocation());
  builder
    .addClientServerChannel('orders')
    .server()
    .listen(0)
    .setBindHost('127.0.0.1')
    .addRequestHandler('ReentryRequest', ReentryChannelHandler);

  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [
      EntrySpot,
      PlayerActor,
      PlayerActorFactory,
      ActorNoticeHandler,
      ActorEchoHandler,
      JoinRoomHandler,
      RoomSpot,
      ReentryChannelHandler,
      PassThroughFilter
    ]
  })(AppModule);

  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  await finishFixedRidHostStartup(
    runtime,
    hostClock,
    framework.ZLinkFrameworkRuntimeState.Preparing
  );
  spots = app.get(nestjs.ZLINK_SPOT_MANAGER);
  actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
  actorClient = app.get(nestjs.ZLINK_ACTOR_CLIENT);

  const ep = runtime.channelRuntime.clientServerServerSocket('orders').lastEndpoint;
  const cliReg = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [ep] } } }
  });
  const cliHost = new internal.ZLinkFrameworkRuntimeHost({ registration: cliReg });
  await cliHost.start();
  const client = new internal.DefaultZLinkRouteClient(
    cliReg,
    cliHost.routeTransport,
    undefined,
    cliHost.channelTransport
  );

  try {
    await waitUntil(() => cliHost.clientServerRuntime.snapshot('orders').isReady === true);
    assert.equal((await actors.create('actor-sync', 'player').inMesh('game').submit()).status, 'created');
    assert.equal((await actors.create('actor-async', 'player').inMesh('game').submit()).status, 'created');
    const preSpot = await spots.create('room').inMesh('game').submit();
    assert.ok(preSpot.spot?.spotId);

    const reply = await client
      .requestToChannel('orders', new ReentryRequest(preSpot.spot.spotId))
      .timeout(10_000)
      .submit();

    await waitUntil(() => actorSentEvents.length === 2);
    await waitUntil(() => spotJoinedActors.length === 2);
    const permitsInUse = runtime.applicationJobQueue.snapshot().permitsInUse;
    return {
      reply,
      actorSentEvents: [...actorSentEvents].sort(),
      joinedCount: spotJoinedActors.length,
      permitsInUse
    };
  } finally {
    await cliHost.stop();
    await app.close();
  }
}

test('filterless Channel handler matches filtered ALS behavior for sync and post-await Actor send/request and Spot create/join', async () => {
  const filterless = await runReentryScenario({ withFilter: false });
  const filtered = await runReentryScenario({ withFilter: true });

  assert.equal(filterless.reply.hadPermitBeforeAwait, false);
  assert.equal(filterless.reply.hadPermitAfterAwait, false);
  assert.equal(filtered.reply.hadPermitBeforeAwait, true);
  assert.equal(filtered.reply.hadPermitAfterAwait, true);

  const normalize = ({ reply, actorSentEvents, joinedCount, permitsInUse }) => ({
    syncEcho: reply.syncEcho,
    syncSpotCreated: reply.syncSpotCreated,
    syncJoined: reply.syncJoined,
    asyncEcho: reply.asyncEcho,
    asyncSpotCreated: reply.asyncSpotCreated,
    asyncJoined: reply.asyncJoined,
    actorSentEvents,
    joinedCount,
    permitsInUse
  });

  assert.deepEqual(normalize(filterless), normalize(filtered));
  assert.deepEqual(normalize(filterless), {
    syncEcho: { actorId: 'actor-sync', echoed: 'sync' },
    syncSpotCreated: true,
    syncJoined: true,
    asyncEcho: { actorId: 'actor-async', echoed: 'after-await' },
    asyncSpotCreated: true,
    asyncJoined: true,
    actorSentEvents: ['actor-async:after-await', 'actor-sync:sync'],
    joinedCount: 2,
    permitsInUse: 0n
  });
});
