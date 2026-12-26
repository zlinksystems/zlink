'use strict';

const assert = require('node:assert/strict');
const { fork } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');

const SHUTDOWN_DEADLINE_MS = 5_000;
const FAST_SHUTDOWN_BOUND_MS = 3_500;
const READY_TIMEOUT_MS = 10_000;
const ACTOR_ID = 'player';

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

async function until(predicate, description, timeoutMs = READY_TIMEOUT_MS) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await wait(10);
  }
  assert.fail(description);
}

function createRemoteLocationStore() {
  let nextId = 0;
  const pending = new Map();
  const call = (op, args) =>
    new Promise((resolve, reject) => {
      const id = ++nextId;
      pending.set(id, { resolve, reject });
      process.send({ type: 'store_req', id, op, args });
    });
  return {
    handleMessage(msg) {
      if (msg?.type !== 'store_res') return false;
      const entry = pending.get(msg.id);
      if (entry === undefined) return true;
      pending.delete(msg.id);
      if (msg.err !== undefined) entry.reject(new Error(msg.err));
      else entry.resolve(msg.val);
      return true;
    },
    read: (key) => call('read', [key]),
    write: (request) => call('write', [request]),
    scan: (request) => call('scan', [request])
  };
}

async function runActorChild() {
  const { mesh, holdDisconnect } = JSON.parse(process.env.ZLINK_LIVE_PEER_CONFIG);
  const store = createRemoteLocationStore();
  const releaseHold = deferred();
  let app;

  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class Entry {
    onCreateActor() {
      return { accepted: true };
    }
    onJoinedActor() {}
    onLeaveActor() {}
    async onDisconnectActor() {
      process.send({ type: 'event', name: 'disconnect' });
      if (holdDisconnect) {
        await releaseHold.promise;
      }
    }
  }
  class RelayHandler {
    handle(_spot, _actor, _ctx, message) {
      process.send({ type: 'event', name: `relay:${message.seq}` });
    }
  }
  class PlayerFactory {
    create(context) {
      return new Player(context);
    }
  }

  nest.zlinkEntrySpotActorSendHandler({
    actor: () => Player,
    entrySpot: () => Entry,
    packetName: 'Relay'
  })(RelayHandler);

  for (const type of [Entry, RelayHandler, PlayerFactory]) Injectable()(type);

  process.on('message', async (msg) => {
    if (store.handleMessage(msg)) return;
    if (msg?.type === 'check_peer') {
      const count = app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount;
      process.send({ type: 'peer_count', count });
      return;
    }
    if (msg?.type === 'find_actor') {
      const found = await app.get(nest.ZLINK_ACTOR_MANAGER).find(ACTOR_ID);
      process.send({ type: 'find_actor_res', id: msg.id, actorId: found.actorId });
      return;
    }
    if (msg?.type === 'release_disconnect') {
      releaseHold.resolve();
      return;
    }
    if (msg?.type === 'close') {
      releaseHold.resolve();
      await app?.close().catch(() => undefined);
      process.exit(0);
    }
  });

  const builder = nest.zlinkFramework().addLocationStore(store);
  builder.configureLocations().pollingIntervalMs(20);
  const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
  route.channel(mesh).server();
  route
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', PlayerFactory, (factory) => factory.disableRelocation());
  class ActorApp {}
  Module({
    imports: [nest.ZLinkModule.forRoot(builder.build())],
    providers: [PlayerFactory, Entry, RelayHandler]
  })(ActorApp);

  app = await NestFactory.createApplicationContext(ActorApp, {
    logger: false,
    abortOnError: false
  });
  await until(() => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, 'actor host not ready');
  const created = await app
    .get(nest.ZLINK_ACTOR_MANAGER)
    .getOrCreate(ACTOR_ID, 'player')
    .inMesh(mesh)
    .submit();
  assert.equal(created.status, 'created');
  process.send({ type: 'ready' });
}

if (process.env.ZLINK_LIVE_PEER_ROLE === 'actor') {
  runActorChild().catch((error) => {
    console.error(error);
    process.exit(1);
  });
} else {
  const test = require('node:test');
  const binding = require('@zlink-systems/zlink');
  const {
    ZLinkFrameworkTerminationOutcome,
    ZLinkFrameworkTerminationReason
  } = require('../../packages/framework/dist/contracts');
  const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
  const connector = require('../../packages/stream-connector/dist');

  async function startTwoHosts(t, { holdDisconnect = false, events, onRelayDispatch }) {
    const mesh = `session-disconnect-${randomUUID()}`;
    const locations = new ZLinkInMemoryProviderLocationStore();
    const closing = [];
    let actorReadyPeerCount = 0;
    let nextQueryId = 0;
    const queries = new Map();
    const childReady = deferred();

    const actorChild = fork(__filename, [], {
      env: {
        ...process.env,
        ZLINK_LIVE_PEER_ROLE: 'actor',
        ZLINK_LIVE_PEER_CONFIG: JSON.stringify({ mesh, holdDisconnect })
      },
      serialization: 'advanced',
      stdio: ['ignore', 'inherit', 'inherit', 'ipc']
    });

    const exitPromise = new Promise((resolve) => actorChild.once('exit', resolve));
    actorChild.once('exit', (code) => {
      if (code !== 0) {
        childReady.reject(new Error(`actor child exited with code ${code}`));
      }
    });
    actorChild.on('message', async (msg) => {
      if (msg?.type === 'ready') {
        childReady.resolve();
        return;
      }
      if (msg?.type === 'event') {
        events.push(msg.name);
        return;
      }
      if (msg?.type === 'peer_count') {
        actorReadyPeerCount = msg.count;
        return;
      }
      if (msg?.type === 'find_actor_res') {
        const entry = queries.get(msg.id);
        queries.delete(msg.id);
        entry?.resolve(msg.actorId);
        return;
      }
      if (msg?.type === 'store_req') {
        try {
          const val = await locations[msg.op](...msg.args);
          if (actorChild.connected) actorChild.send({ type: 'store_res', id: msg.id, val });
        } catch (error) {
          if (actorChild.connected) {
            actorChild.send({ type: 'store_res', id: msg.id, err: String(error) });
          }
        }
      }
    });

    t.after(async () => {
      for (const close of closing.reverse()) {
        await close().catch(() => undefined);
      }
      if (actorChild.connected) {
        actorChild.send({ type: 'release_disconnect' });
        actorChild.send({ type: 'close' });
      }
      const killTimer = setTimeout(() => {
        if (actorChild.exitCode === null) actorChild.kill();
      }, 5_000);
      killTimer.unref();
      await exitPromise;
      clearTimeout(killTimer);
    });

    await childReady.promise;

    let sessionApp;
    class SessionFactory {
      create(context) {
        return {
          context,
          async onDispatch(dispatch, payload) {
            if (dispatch.packetName === 'Bind') {
              const ref = await sessionApp.get(nest.ZLINK_ACTOR_MANAGER).find(ACTOR_ID);
              await context.actors.bind(ref);
              await context.client.reply({ bound: true }).submit();
              return;
            }
            if (dispatch.packetName === 'NotifyDisconnect') {
              const bound = context.actors.find(ACTOR_ID);
              await bound.notifyDisconnected();
              await context.client.reply({ notified: true }).submit();
              return;
            }
            if (onRelayDispatch !== undefined) {
              await onRelayDispatch(dispatch, payload);
              return;
            }
            await dispatch.actor.relay(payload);
          }
        };
      }
    }
    Injectable()(SessionFactory);

    const builder = nest.zlinkFramework().addLocationStore(locations);
    builder.configureLocations().pollingIntervalMs(20);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
    route.channel(mesh).server();
    route.objects().client();
    builder
      .addStreamNode('clients')
      .bind('ws://127.0.0.1:0')
      .enableActorDispatch()
      .registerSession(SessionFactory);
    class SessionApp {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [SessionFactory]
    })(SessionApp);

    sessionApp = await NestFactory.createApplicationContext(SessionApp, {
      logger: false,
      abortOnError: false
    });
    closing.push(() => sessionApp.close());
    await until(
      () => sessionApp.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady,
      'session host not ready'
    );
    await until(() => {
      if (actorChild.connected) actorChild.send({ type: 'check_peer' });
      return (
        sessionApp.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount > 0 &&
        actorReadyPeerCount > 0
      );
    }, 'hosts did not admit each other');

    const sessionHost = sessionApp.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    const endpoint = sessionHost.getListenerStatus('stream', 'clients').endpoint;
    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint,
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
      heartbeat: { enabled: false },
      reconnect: { enabled: false }
    });
    closing.push(() => client.close());
    await client.connect();
    assert.deepEqual(await client.request({}).packetName('Bind').submit(), { bound: true });

    const findRemoteActorId = () =>
      new Promise((resolve) => {
        const id = ++nextQueryId;
        queries.set(id, { resolve });
        actorChild.send({ type: 'find_actor', id });
      });

    return { sessionHost, client, findRemoteActorId };
  }

  test(
    'live remote actor receives disconnect while host shutdown completes before deadline when onDisconnectActor is blocked',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const { sessionHost, client } = await startTwoHosts(t, { holdDisconnect: true, events });

      await client.actor(ACTOR_ID).send({ seq: 0 }).packetName('Relay').submit();
      await until(() => events.includes('relay:0'), 'warmup relay was not received');

      const startedAt = performance.now();
      const result = await sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      const elapsedMs = performance.now() - startedAt;

      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      assert.ok(
        elapsedMs < FAST_SHUTDOWN_BOUND_MS,
        `expected shutdown well before ${SHUTDOWN_DEADLINE_MS}ms, took ${Math.round(elapsedMs)}ms`
      );
      await until(() => events.includes('disconnect'), 'remote actor did not receive disconnect');
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);
    }
  );

  test(
    'live remote actor receives preceding relay before exactly one disconnect notification during host shutdown',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const relayEntered = deferred();
      const releaseRelay = deferred();
      let heldFirst = false;
      const { sessionHost, client } = await startTwoHosts(t, {
        events,
        async onRelayDispatch(dispatch, payload) {
          if (!heldFirst) {
            heldFirst = true;
            relayEntered.resolve();
            await releaseRelay.promise;
          }
          await dispatch.actor.relay(payload);
        }
      });

      await client.actor(ACTOR_ID).send({ seq: 1 }).packetName('Relay').submit();
      await relayEntered.promise;
      const shutdown = sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      releaseRelay.resolve();
      const result = await shutdown;

      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      await until(
        () => events.includes('disconnect') && events.includes('relay:1'),
        `expected relay and disconnect, observed ${JSON.stringify(events)}`
      );
      assert.deepEqual(events, ['relay:1', 'disconnect']);
    }
  );

  test(
    'live remote actor receives exactly one disconnect notification and binding cleanup on explicit disconnect',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const { sessionHost, client, findRemoteActorId } = await startTwoHosts(t, { events });

      assert.deepEqual(await client.request({}).packetName('NotifyDisconnect').submit(), {
        notified: true
      });
      await until(() => events.includes('disconnect'), 'remote actor did not receive disconnect');
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);

      assert.equal(await findRemoteActorId(), ACTOR_ID);

      const endpoint = sessionHost.getListenerStatus('stream', 'clients').endpoint;
      const secondClient = connector.zlinkStreamConnectorFactory.create({
        endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
        heartbeat: { enabled: false },
        reconnect: { enabled: false }
      });
      t.after(() => secondClient.close().catch(() => undefined));
      await secondClient.connect();
      assert.deepEqual(await secondClient.request({}).packetName('Bind').submit(), { bound: true });

      assert.deepEqual(await sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS }), {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      await until(
        () => events.filter((entry) => entry === 'disconnect').length === 2,
        `expected disconnect for second binding, observed ${JSON.stringify(events)}`
      );
    }
  );

  test(
    'graceful host shutdown caps mesh router linger at 1000ms and delivers disconnect to live peer',
    { timeout: 30_000 },
    async (t) => {
      const createRouterSocket = binding.createRouterSocket;
      const closeObservations = [];
      t.mock.method(binding, 'createRouterSocket', function (...args) {
        const socket = createRouterSocket.apply(this, args);
        const origClose = socket.close;
        t.mock.method(socket, 'close', function () {
          closeObservations.push(socket.options.linger);
          return origClose.call(socket);
        });
        return socket;
      });

      const events = [];
      const { sessionHost, client } = await startTwoHosts(t, { events });
      await client.actor(ACTOR_ID).send({ seq: 0 }).packetName('Relay').submit();
      await until(() => events.includes('relay:0'), 'warmup relay was not received');

      const result = await sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      assert.ok(closeObservations.length > 0, 'expected router socket close observation');
      assert.ok(
        closeObservations[0] > 0 && closeObservations[0] <= 1_000,
        `expected bounded linger in (0, 1000], got ${closeObservations[0]}`
      );
      await until(() => events.includes('disconnect'), 'remote actor did not receive disconnect');
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);
    }
  );
}
