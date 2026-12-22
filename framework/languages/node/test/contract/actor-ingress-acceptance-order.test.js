'use strict';
require('reflect-metadata');
const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkInMemoryProviderLocationStore,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const deferred = require('./helpers/deferred.cjs');

const MESH = 'ingress-order';
const ACTOR_ID = 'player';
const WITNESS_ID = 'witness';
const HOLD = 'hold';
const LAST = 'last';
const EARLIER = Array.from({ length: 20 }, (_, index) => index + 1);

class Join {
  constructor(spotId) {
    this.spotId = spotId;
  }
}
class Notice {
  constructor(value) {
    this.value = value;
  }
}
class Ask extends Notice {}
class Arrived {}

async function until(read, label) {
  const end = Date.now() + 10_000;
  while (!read()) {
    if (Date.now() > end) throw new Error(label);
    await new Promise((done) => setTimeout(done, 5));
  }
}

/**
 * One Actor with both public ingresses: `push` is the Actor client of the owner node or of another
 * node, and `client` is a STREAM connection whose Session relays to the Actor.
 */
async function startActor(t, { executionMode, pushFrom }) {
  const locations = new ZLinkInMemoryProviderLocationStore();
  const relocations = new MemoryRelocationStore();
  const executed = [];
  const held = deferred();
  const release = deferred();
  const allExecuted = deferred();
  const joined = deferred();
  const apps = [];
  let client;
  t.after(async () => {
    release.resolve();
    await client?.close();
    for (const app of apps.reverse()) await app.close();
  });

  class Player {
    constructor(context) {
      this.context = context;
    }
    async onJoinCompleted(result) {
      joined.resolve(result);
    }
  }
  class Factory {
    async create(context) {
      return new Player(context);
    }
  }
  class Entry {}
  class Room {
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor() {}
    async onLeaveActor() {}
  }
  const Placement = executionMode === undefined ? Entry : Room;

  class JoinHandler {
    async handle(_spot, actor, _context, message) {
      actor.context.joinSpot(message.spotId, {}).defer();
    }
  }
  async function execute(spot, message) {
    assert.ok(spot instanceof Placement);
    executed.push(message.value);
    if (message.value === HOLD) {
      held.resolve();
      await release.promise;
    }
    if (executed.length === EARLIER.length + 2) allExecuted.resolve();
  }
  class NoticeHandler {
    async handle(spot, _actor, _context, message) {
      await execute(spot, message);
    }
  }
  class AskHandler {
    async handle(spot, _actor, _context, message) {
      await execute(spot, message);
      return { value: message.value };
    }
  }
  class ArrivedHandler {
    async handle() {
      return {};
    }
  }
  const entry = { entrySpot: () => Entry, actor: () => Player };
  const room = { spot: () => Room, actor: () => Player };
  nest.zlinkEntrySpotActorSendHandler({ ...entry, packetName: 'Join' })(JoinHandler);
  nest.zlinkEntrySpotActorRequestHandler({ ...entry, packetName: 'Arrived' })(ArrivedHandler);
  if (Placement === Entry) {
    nest.zlinkEntrySpotActorSendHandler({ ...entry, packetName: 'Notice' })(NoticeHandler);
    nest.zlinkEntrySpotActorRequestHandler({ ...entry, packetName: 'Ask' })(AskHandler);
  } else {
    nest.zlinkSpotActorSendHandler({ ...room, packetName: 'Notice' })(NoticeHandler);
    nest.zlinkSpotActorRequestHandler({ ...room, packetName: 'Ask' })(AskHandler);
  }

  let actorRef;
  class SessionFactory {
    async create(context) {
      return {
        context,
        async onDispatch(dispatch, message) {
          if (dispatch.packetName === 'Notice' || dispatch.packetName === 'Ask') {
            await context.actors.find(ACTOR_ID).relay(dispatch, message);
            return;
          }
          await context.actors.bindOrGet(actorRef);
          await context.client.reply({}).submit();
        }
      };
    }
  }

  async function start(configure, providers) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(locations)
      .addRelocationStore(relocations);
    configure(
      builder,
      builder.addRouteMesh(MESH).listen('tcp://127.0.0.1:0').setRoutingIdPrefix(MESH).objects()
    );
    class Host {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(Host);
    return await NestFactory.createApplicationContext(Host, {
      logger: false,
      abortOnError: false
    });
  }

  const owner = await createBrowserSafeStreamApp(
    () =>
      start(
        (builder, objects) => {
          const server = objects
            .server()
            .addEntrySpot(Entry, 'player')
            .addActorFactory('player', Factory, (factory) => factory.recreateOnRelocation());
          if (executionMode !== undefined)
            server.addSpotFactory('room', Room, (factory) =>
              factory.executionMode(executionMode).recreateOnRelocation()
            );
          builder
            .addStreamNode('clients')
            .bind('ws://127.0.0.1:*')
            .enableActorDispatch()
            .registerSession(SessionFactory);
        },
        [Factory, SessionFactory, JoinHandler, NoticeHandler, AskHandler, ArrivedHandler]
      ),
    'clients'
  );
  apps.push(owner);
  const actors = owner.get(nest.ZLINK_ACTOR_MANAGER);
  for (const actorId of [ACTOR_ID, WITNESS_ID])
    await actors.getOrCreate(actorId, 'player').inMesh(MESH).submit();
  if (executionMode !== undefined) {
    const { spot } = await owner.get(nest.ZLINK_SPOT_MANAGER).create('room').inMesh(MESH).submit();
    await owner.get(nest.ZLINK_ACTOR_CLIENT).sendToActor(ACTOR_ID, new Join(spot.spotId)).submit();
    assert.equal((await joined.promise).status, 'accepted');
  }
  actorRef = await actors.find(ACTOR_ID);

  let pusher = owner;
  if (pushFrom === 'another node') {
    pusher = await start((_builder, objects) => objects.client(), []);
    apps.push(pusher);
    await until(
      () => pusher.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount > 0,
      'the pushing node did not connect to the Actor owner'
    );
  }

  const runtime = owner.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  client = connector.zlinkStreamConnectorFactory.create({
    endpoint: runtime.getListenerStatus('stream', 'clients').endpoint,
    connectTimeoutMs: 20_000,
    reconnect: { enabled: false },
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  await client.connect();
  // The Session handles packets in order and relay completes at admission, so this reply also
  // proves that every earlier STREAM packet has been handed to the Actor.
  const passSession = () => client.request({}).packetName('Bind').submit();
  await passSession();

  const pushes = pusher.get(nest.ZLINK_ACTOR_CLIENT);
  const push = (value) => pushes.sendToActor(ACTOR_ID, new Notice(value)).submit();
  await push(HOLD);
  await held.promise;
  return {
    client,
    push,
    passSession,
    // While only pushes wait, each one keeps its queued job permit until its handler starts.
    allPushesQueued: () =>
      until(
        () =>
          runtime.status.capacity.applicationJobQueue.queuedApplicationJobs ===
          BigInt(EARLIER.length),
        'the pushes were not queued behind the running handler'
      ),
    // Pushes behind STREAM work hold no permit. The same client's later request to an idle Actor
    // arrives after the push, so its reply shows that the push was dispatched.
    passMesh: () => pushes.requestToActor(WITNESS_ID, new Arrived()).submit(),
    async executionOrder() {
      assert.deepEqual(executed, [HOLD]);
      release.resolve();
      await allExecuted.promise;
      return executed;
    }
  };
}

for (const pushFrom of ['the owner node', 'another node'])
  for (const [placement, executionMode] of [
    ['Entry Spot'],
    ['PerActor user Spot', ZLinkUserSpotExecutionMode.PerActor],
    ['SpotWide user Spot', ZLinkUserSpotExecutionMode.SpotWide]
  ]) {
    test(
      `${placement}: a STREAM request runs after the pushes accepted before it from ${pushFrom}`,
      { timeout: 30_000 },
      async (t) => {
        const actor = await startActor(t, { executionMode, pushFrom });
        for (const value of EARLIER) await actor.push(value);
        await actor.allPushesQueued();
        const reply = actor.client.request(new Ask(LAST)).packetName('Ask').submit();
        await actor.passSession();
        assert.deepEqual(await actor.executionOrder(), [HOLD, ...EARLIER, LAST]);
        assert.deepEqual(await reply, { value: LAST });
      }
    );

    test(
      `${placement}: a push from ${pushFrom} runs after the STREAM sends accepted before it`,
      { timeout: 30_000 },
      async (t) => {
        const actor = await startActor(t, { executionMode, pushFrom });
        for (const value of EARLIER)
          await actor.client.send(new Notice(value)).packetName('Notice').submit();
        await actor.passSession();
        await actor.push(LAST);
        await actor.passMesh();
        assert.deepEqual(await actor.executionOrder(), [HOLD, ...EARLIER, LAST]);
      }
    );
  }
