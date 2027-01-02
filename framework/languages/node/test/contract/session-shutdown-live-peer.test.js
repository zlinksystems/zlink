'use strict';

const assert = require('node:assert/strict');
const { fork } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');

const SHUTDOWN_DEADLINE_MS = 5_000;
const SHORT_SHUTDOWN_DEADLINE_MS = 700;
const SHORT_SHUTDOWN_MIN_REMAINING_MS = 200;
const SHORT_SHUTDOWN_LINGER_TOLERANCE_MS = 100;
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
  assert.fail(typeof description === 'function' ? description() : description);
}

function sendIpc(target, message) {
  return new Promise((resolve, reject) => {
    if (typeof target.send !== 'function' || target.connected === false) {
      reject(new Error('IPC channel is disconnected'));
      return;
    }
    try {
      target.send(message, (error) => {
        if (error) reject(error);
        else resolve();
      });
    } catch (error) {
      reject(error);
    }
  });
}

function createRemoteLocationStore() {
  let nextId = 0;
  const pending = new Map();
  const rejectAll = (reason) => {
    for (const entry of pending.values()) {
      entry.reject(reason);
    }
    pending.clear();
  };
  process.once('disconnect', () => rejectAll(new Error('Parent IPC channel disconnected')));
  const call = (op, args) =>
    new Promise((resolve, reject) => {
      const id = ++nextId;
      pending.set(id, { resolve, reject });
      sendIpc(process, { type: 'store_req', id, op, args }).catch((error) => {
        const entry = pending.get(id);
        if (entry !== undefined) {
          pending.delete(id);
          entry.reject(error);
        }
      });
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
  let duplicateBindCount = 0;
  let app;

  const safeSend = (payload) => {
    if (process.connected) {
      sendIpc(process, payload).catch(() => undefined);
    }
  };

  class Player {
    constructor(context) {
      this.context = context;
    }
    onDuplicateBind() {
      duplicateBindCount += 1;
      return undefined;
    }
  }
  class Entry {
    onCreateActor() {
      return { accepted: true };
    }
    onJoinedActor() {}
    onLeaveActor() {}
    async onDisconnectActor(actor) {
      if (actor.context.actorId === 'independent') {
        safeSend({ type: 'event', name: 'independent:done' });
        return;
      }
      safeSend({ type: 'event', name: 'disconnect' });
      if (holdDisconnect) {
        await releaseHold.promise;
      }
      safeSend({ type: 'event', name: 'disconnect:done' });
    }
  }
  class RelayHandler {
    handle(_spot, _actor, _ctx, message) {
      safeSend({ type: 'event', name: `relay:${message.seq}` });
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
      try {
        const count = app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount;
        safeSend({ type: 'peer_count', count });
      } catch (error) {
        safeSend({ type: 'peer_count', count: 0, err: String(error) });
      }
      return;
    }
    if (msg?.type === 'find_actor') {
      try {
        const found = await app.get(nest.ZLINK_ACTOR_MANAGER).find(ACTOR_ID);
        safeSend({
          type: 'query_res',
          id: msg.id,
          val: { actorId: found.actorId, duplicateBindCount }
        });
      } catch (error) {
        safeSend({ type: 'query_res', id: msg.id, err: String(error) });
      }
      return;
    }
    if (msg?.type === 'flush_actor') {
      try {
        const seq = msg.seq;
        await app
          .get(nest.ZLINK_ACTOR_CLIENT)
          .sendToActor(ACTOR_ID, { seq })
          .packetName('Relay')
          .submit();
        safeSend({ type: 'query_res', id: msg.id, val: true });
      } catch (error) {
        safeSend({ type: 'query_res', id: msg.id, err: String(error) });
      }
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
  await app
    .get(nest.ZLINK_ACTOR_MANAGER)
    .getOrCreate('independent', 'player')
    .inMesh(mesh)
    .submit();
  await sendIpc(process, { type: 'ready' });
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
  const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');
  const connector = require('../../packages/stream-connector/dist');

  async function startTwoHosts(
    t,
    {
      holdDisconnect = false,
      events,
      onRelayDispatch,
      secondMesh = false,
      disconnectTimeoutMs,
      onSessionStoreWrite,
      onSessionSpotClosing
    }
  ) {
    const mesh = `session-disconnect-${randomUUID()}`;
    const locations = createEmptyInMemoryLocationStoreForTesting();
    const closing = [];
    let actorReadyPeerCount = 0;
    let nextQueryId = 0;
    let expectedClose = false;
    let forcedKillRequested = false;
    let unexpectedChildExitError;
    const queries = new Map();
    const childReady = deferred();
    childReady.promise.catch(() => undefined);

    const rejectAllQueries = (reason) => {
      for (const entry of queries.values()) {
        entry.reject(reason);
      }
      queries.clear();
    };

    const actorChild = fork(__filename, [], {
      env: {
        ...process.env,
        ZLINK_LIVE_PEER_ROLE: 'actor',
        ZLINK_LIVE_PEER_CONFIG: JSON.stringify({ mesh, holdDisconnect })
      },
      serialization: 'advanced',
      stdio: ['ignore', 'inherit', 'inherit', 'ipc']
    });

    const exitPromise = new Promise((resolve) =>
      actorChild.once('exit', (code, signal) => resolve({ code, signal }))
    );
    actorChild.once('disconnect', () => {
      if (!expectedClose) {
        const error = new Error('actor child IPC channel disconnected unexpectedly');
        unexpectedChildExitError ??= error;
        childReady.reject(error);
        rejectAllQueries(error);
      }
    });
    actorChild.once('exit', (code, signal) => {
      const error = new Error(`actor child exited unexpectedly (code=${code}, signal=${signal})`);
      if (!expectedClose || (!forcedKillRequested && (code !== 0 || signal !== null))) {
        unexpectedChildExitError ??= error;
        childReady.reject(error);
      }
      rejectAllQueries(error);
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
        if (msg.err !== undefined) {
          unexpectedChildExitError ??= new Error(`actor child check_peer failed: ${msg.err}`);
          return;
        }
        actorReadyPeerCount = msg.count;
        return;
      }
      if (msg?.type === 'query_res') {
        const entry = queries.get(msg.id);
        queries.delete(msg.id);
        if (entry !== undefined) {
          if (msg.err !== undefined) entry.reject(new Error(msg.err));
          else entry.resolve(msg.val);
        }
        return;
      }
      if (msg?.type === 'store_req') {
        try {
          const val = await locations[msg.op](...msg.args);
          if (actorChild.connected) {
            await sendIpc(actorChild, { type: 'store_res', id: msg.id, val }).catch(
              () => undefined
            );
          }
        } catch (error) {
          if (actorChild.connected) {
            await sendIpc(actorChild, {
              type: 'store_res',
              id: msg.id,
              err: String(error)
            }).catch(() => undefined);
          }
        }
      }
    });

    t.after(async () => {
      expectedClose = true;
      const forceKillTimer = setTimeout(() => {
        if (actorChild.exitCode === null) {
          forcedKillRequested = true;
          actorChild.kill('SIGKILL');
        }
      }, 8_000);
      forceKillTimer.unref();
      let exitInfo;
      try {
        for (const close of closing.reverse()) {
          await close().catch(() => undefined);
        }
      } finally {
        try {
          if (actorChild.connected) {
            await sendIpc(actorChild, { type: 'release_disconnect' }).catch(() => undefined);
            await sendIpc(actorChild, { type: 'close' }).catch(() => undefined);
          } else if (actorChild.exitCode === null) {
            forcedKillRequested = true;
            actorChild.kill('SIGKILL');
          }
          const closeKillTimer = setTimeout(() => {
            if (actorChild.exitCode === null) {
              forcedKillRequested = true;
              actorChild.kill('SIGKILL');
            }
          }, 3_000);
          closeKillTimer.unref();
          try {
            exitInfo = await exitPromise;
          } finally {
            clearTimeout(closeKillTimer);
          }
        } finally {
          clearTimeout(forceKillTimer);
        }
      }
      if (unexpectedChildExitError !== undefined) {
        throw unexpectedChildExitError;
      }
      if (!forcedKillRequested && (exitInfo.code !== 0 || exitInfo.signal !== null)) {
        assert.fail(
          `actor child exited abnormally during cleanup (code=${exitInfo.code}, signal=${exitInfo.signal})`
        );
      }
    });

    await childReady.promise;

    let sessionApp;
    class SessionFactory {
      create(context) {
        return {
          context,
          async onDispatch(dispatch, payload) {
            if (dispatch.packetName === 'Bind' || dispatch.packetName === 'BindOther') {
              const id = dispatch.packetName === 'BindOther' ? 'independent' : ACTOR_ID;
              const ref = await sessionApp.get(nest.ZLINK_ACTOR_MANAGER).find(id);
              await context.actors.bind(ref);
              await context.client.reply({ bound: true }).submit();
              return;
            }
            if (dispatch.packetName === 'CheckBound') {
              await context.client
                .reply({ bound: context.actors.find(ACTOR_ID) !== undefined })
                .submit();
              return;
            }
            if (dispatch.packetName === 'NotifyDisconnect') {
              const bound = context.actors.find(ACTOR_ID);
              await bound.notifyDisconnected();
              await context.client.reply({ notified: true }).submit();
              return;
            }
            if (onRelayDispatch !== undefined) {
              await onRelayDispatch(dispatch, payload, context);
              return;
            }
            await dispatch.actor.relay(payload);
          }
        };
      }
    }
    Injectable()(SessionFactory);

    const sessionStore =
      onSessionStoreWrite === undefined
        ? locations
        : {
            read: (key, cancellation) => locations.read(key, cancellation),
            write: (request, cancellation) => {
              onSessionStoreWrite(request);
              return locations.write(request, cancellation);
            },
            scan: (request, cancellation) => locations.scan(request, cancellation)
          };
    const builder = nest.zlinkFramework().addLocationStore(sessionStore);
    if (disconnectTimeoutMs !== undefined)
      builder.options({ requestTimeoutMs: disconnectTimeoutMs });
    builder.configureLocations().pollingIntervalMs(20);
    const extraProviders = [];
    let sessionSpotMesh;
    if (onSessionSpotClosing !== undefined) {
      sessionSpotMesh = `session-spot-a-${randomUUID()}`;
      const sessionSpotMeshB = `session-spot-b-${randomUUID()}`;
      class SessionSpotA {
        onCreate() {}
        async onClosing() {
          await onSessionSpotClosing();
        }
      }
      class SessionSpotB {
        onCreate() {}
      }
      Injectable()(SessionSpotA);
      Injectable()(SessionSpotB);
      extraProviders.push(SessionSpotA, SessionSpotB);
      builder
        .addRouteMesh(sessionSpotMesh)
        .listen('tcp://127.0.0.1:0')
        .routingId('session-spot-a-node')
        .objects()
        .server()
        .addSpotFactory('session-room-a', SessionSpotA, (factory) => factory.disableRelocation());
      builder
        .addRouteMesh(sessionSpotMeshB)
        .listen('tcp://127.0.0.1:0')
        .routingId('session-spot-b-node')
        .objects()
        .server()
        .addSpotFactory('session-room-b', SessionSpotB, (factory) => factory.disableRelocation());
    } else if (secondMesh) {
      builder
        .addRouteMesh('other')
        .listen('tcp://127.0.0.1:0')
        .routingId('other-node')
        .objects()
        .client();
    }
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
      providers: [SessionFactory, ...extraProviders]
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
    if (sessionSpotMesh !== undefined) {
      const createdSpot = await sessionApp
        .get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate('session-room-a-1', 'session-room-a')
        .inMesh(sessionSpotMesh)
        .submit();
      assert.ok(createdSpot);
    }
    await until(() => {
      if (unexpectedChildExitError !== undefined) throw unexpectedChildExitError;
      if (actorChild.connected) {
        sendIpc(actorChild, { type: 'check_peer' }).catch(() => undefined);
      }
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

    const queryChild = (payload) =>
      new Promise((resolve, reject) => {
        if (unexpectedChildExitError !== undefined) {
          reject(unexpectedChildExitError);
          return;
        }
        const id = ++nextQueryId;
        queries.set(id, { resolve, reject });
        sendIpc(actorChild, { ...payload, id }).catch((error) => {
          const entry = queries.get(id);
          if (entry !== undefined) {
            queries.delete(id);
            entry.reject(error);
          }
        });
      });

    const findRemoteActor = () => queryChild({ type: 'find_actor' });
    const releaseRemoteDisconnect = () => sendIpc(actorChild, { type: 'release_disconnect' });
    const flushRemoteActor = async (seq) => {
      await queryChild({ type: 'flush_actor', seq });
      await until(
        () => {
          if (unexpectedChildExitError !== undefined) throw unexpectedChildExitError;
          return events.includes(`relay:${seq}`);
        },
        () => `actor queue did not drain follow-up marker relay:${seq}`
      );
    };
    const assertChildAlive = () => {
      assert.equal(
        unexpectedChildExitError,
        undefined,
        unexpectedChildExitError?.message ?? 'actor child exited unexpectedly'
      );
    };

    return {
      sessionHost,
      endpoint,
      client,
      locations,
      findRemoteActor,
      releaseRemoteDisconnect,
      flushRemoteActor,
      assertChildAlive
    };
  }

  test(
    'live remote actor receives disconnect while host shutdown completes before deadline when onDisconnectActor is blocked',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const { sessionHost, client, releaseRemoteDisconnect, flushRemoteActor, assertChildAlive } =
        await startTwoHosts(t, { holdDisconnect: true, events });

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

      await releaseRemoteDisconnect();
      await until(
        () => events.includes('disconnect:done'),
        'blocked onDisconnectActor did not finish after release'
      );
      await flushRemoteActor(99);
      assertChildAlive();
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);
    }
  );

  test('accepted relays reach the actor before one disconnect', { timeout: 30_000 }, async (t) => {
    const events = [];
    const accepted = deferred();
    let sequence = 0;
    const release = deferred();
    t.after(() => release.resolve());
    const { client, endpoint, flushRemoteActor } = await startTwoHosts(t, {
      events,
      async onRelayDispatch(dispatch, payload, context) {
        if (++sequence === 2) {
          await dispatch.actor.relay(payload);
          await dispatch.actor.relay(payload);
          accepted.resolve(context);
          await release.promise;
        }
        await dispatch.actor.relay(payload);
      }
    });
    for (const seq of [1, 2])
      await client.actor(ACTOR_ID).send({ seq }).packetName('Relay').submit();
    const context = await accepted.promise;
    await client.close();
    await until(() => context.transportClosed, 'transport did not close');
    const other = connector.zlinkStreamConnectorFactory.create({
      endpoint,
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
      reconnect: { enabled: false }
    });
    t.after(() => other.close());
    await other.connect();
    await other.request({}).packetName('BindOther').submit();
    await other.close();
    await until(
      () => events.includes('independent:done'),
      () => JSON.stringify(events)
    );
    await flushRemoteActor(99);
    assert.equal(events.includes('disconnect'), false);
    release.resolve();
    await until(
      () => events.includes('disconnect:done'),
      () => `disconnect did not finish, observed ${JSON.stringify(events)}`
    );
    assert.deepEqual(
      events.filter((event) => !['relay:99', 'independent:done'].includes(event)),
      ['relay:1', 'relay:2', 'relay:2', 'relay:2', 'disconnect', 'disconnect:done']
    );
  });

  test(
    'a terminal binding rejects a late relay after one disconnect',
    { timeout: 60_000 },
    async (t) => {
      const events = [];
      const entered = deferred();
      const release = deferred();
      const rejected = deferred();
      t.after(() => release.resolve());
      const { client, flushRemoteActor } = await startTwoHosts(t, {
        events,
        disconnectTimeoutMs: 2_000,
        async onRelayDispatch(dispatch, payload) {
          entered.resolve();
          await release.promise;
          try {
            await dispatch.actor.relay(payload);
            rejected.resolve(undefined);
          } catch (error) {
            rejected.resolve(error);
          }
        }
      });
      await client.actor(ACTOR_ID).send({ seq: 1 }).packetName('Relay').submit();
      await entered.promise;
      await client.close();
      await until(
        () => events.includes('disconnect:done'),
        () => `disconnect did not finish, observed ${JSON.stringify(events)}`,
        8_000
      );
      release.resolve();
      const error = await rejected.promise;
      assert.equal(error?.kind, ZLinkFrameworkErrorKind.Unavailable);
      await flushRemoteActor(99);
      assert.deepEqual(events, ['disconnect', 'disconnect:done', 'relay:99']);
    }
  );

  test(
    'host shutdown submits the preceding relay before one disconnect even if delivery is lost',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const routers = [];
      const createRouterSocket = binding.createRouterSocket;
      t.mock.method(binding, 'createRouterSocket', function (...args) {
        const socket = createRouterSocket.apply(this, args);
        routers.push(socket);
        return socket;
      });
      const submissions = [];
      const relayEntered = deferred();
      const releaseRelay = deferred();
      let heldFirst = false;
      const { sessionHost, client, flushRemoteActor, assertChildAlive } = await startTwoHosts(t, {
        events,
        async onRelayDispatch(dispatch, payload) {
          if (!heldFirst) {
            heldFirst = true;
            relayEntered.resolve();
            await releaseRelay.promise;
          }
          await dispatch.actor.relay(payload);
          submissions.push('relay');
        }
      });

      await client.actor(ACTOR_ID).send({ seq: 1 }).packetName('Relay').submit();
      await relayEntered.promise;
      // With binding setup complete, disconnect is the only remaining router request.
      // Shutdown may close transport before the remote actor receives it.
      for (const socket of routers) {
        const request = socket.request;
        t.mock.method(socket, 'request', function (...args) {
          const operation = request.apply(this, args);
          const submit = operation.submit;
          t.mock.method(operation, 'submit', function () {
            const submission = submit.call(this);
            submissions.push('disconnect');
            return submission;
          });
          return operation;
        });
      }
      const shutdown = sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      releaseRelay.resolve();
      const result = await shutdown;

      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      assert.deepEqual(submissions, ['relay', 'disconnect']);
      await flushRemoteActor(99);
      assertChildAlive();
      const expected = ['relay:1', 'disconnect', 'disconnect:done'];
      const observed = events.filter((event) => event !== 'relay:99');
      assert.deepEqual(observed, expected.slice(0, observed.length));
    }
  );

  test(
    'live remote actor receives exactly one disconnect notification and binding cleanup on explicit disconnect',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const { sessionHost, client, findRemoteActor, flushRemoteActor, assertChildAlive } =
        await startTwoHosts(t, { events, secondMesh: true });

      assert.deepEqual(await client.request({}).packetName('NotifyDisconnect').submit(), {
        notified: true
      });
      assert.deepEqual(await client.request({}).packetName('CheckBound').submit(), {
        bound: false
      });
      await until(
        () => events.includes('disconnect:done'),
        'remote actor did not receive disconnect'
      );
      await flushRemoteActor(91);
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);

      const actorAfterFirst = await findRemoteActor();
      assert.equal(actorAfterFirst.actorId, ACTOR_ID);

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
      const actorAfterRebind = await findRemoteActor();
      assert.equal(actorAfterRebind.duplicateBindCount, 0);

      assert.deepEqual(await secondClient.request({}).packetName('NotifyDisconnect').submit(), {
        notified: true
      });
      assert.deepEqual(await secondClient.request({}).packetName('CheckBound').submit(), {
        bound: false
      });
      await until(
        () => events.filter((entry) => entry === 'disconnect:done').length === 2,
        () => `expected disconnect for second binding, observed ${JSON.stringify(events)}`
      );
      await flushRemoteActor(92);
      assertChildAlive();
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 2);
      assert.equal(events.filter((entry) => entry === 'disconnect:done').length, 2);

      assert.deepEqual(await sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS }), {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      await flushRemoteActor(93);
      assert.deepEqual(events, [
        'disconnect',
        'disconnect:done',
        'relay:91',
        'disconnect',
        'disconnect:done',
        'relay:92',
        'relay:93'
      ]);
    }
  );

  test(
    'graceful host shutdown caps mesh router linger at min(1000ms, remaining) and delivers disconnect to live peer',
    { timeout: 30_000 },
    async (t) => {
      const createRouterSocket = binding.createRouterSocket;
      let closeObservations = [];
      t.mock.method(binding, 'createRouterSocket', function (...args) {
        const socket = createRouterSocket.apply(this, args);
        const origClose = socket.close;
        t.mock.method(socket, 'close', function () {
          closeObservations.push({ linger: socket.options.linger, closedAt: performance.now() });
          return origClose.call(socket);
        });
        return socket;
      });

      const eventsLong = [];
      const longHost = await startTwoHosts(t, { events: eventsLong });
      await longHost.client.actor(ACTOR_ID).send({ seq: 0 }).packetName('Relay').submit();
      await until(() => eventsLong.includes('relay:0'), 'warmup relay was not received');

      const longResult = await longHost.sessionHost.shutdown({
        deadlineMs: SHUTDOWN_DEADLINE_MS
      });
      assert.deepEqual(longResult, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      assert.ok(closeObservations.length > 0, 'expected router socket close observation');
      for (const obs of closeObservations) {
        assert.equal(
          obs.linger,
          1_000,
          `expected 5000ms shutdown deadline to cap router linger at 1000ms, got ${obs.linger}`
        );
      }
      await until(
        () => eventsLong.includes('disconnect:done'),
        'remote actor did not receive disconnect'
      );
      await longHost.flushRemoteActor(99);
      longHost.assertChildAlive();
      assert.equal(eventsLong.filter((entry) => entry === 'disconnect').length, 1);

      closeObservations = [];
      const eventsShort = [];
      const shortRelayEntered = deferred();
      const shortRelayRelease = deferred();
      const shortShutdownStarted = deferred();
      let shortShutdownRequested = false;
      let heldShortRelay = false;
      const shortHost = await startTwoHosts(t, {
        events: eventsShort,
        onSessionStoreWrite(request) {
          if (!shortShutdownRequested) return;
          const hasDrainingPublish = request.mutations?.some((mutation) => {
            if (mutation.kind !== 'put') return false;
            const raw = mutation.bytes;
            const text =
              raw !== undefined && (Buffer.isBuffer(raw) || ArrayBuffer.isView(raw))
                ? Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString('utf8')
                : '';
            return (
              text.includes('"draining":true') || text.toLowerCase().includes('"state":"draining"')
            );
          });
          if (hasDrainingPublish) {
            shortShutdownStarted.resolve();
          }
        },
        async onRelayDispatch(dispatch, payload) {
          if (!heldShortRelay) {
            heldShortRelay = true;
            shortRelayEntered.resolve();
            await shortRelayRelease.promise;
          }
          await dispatch.actor.relay(payload);
        }
      });
      t.after(() => shortRelayRelease.resolve());
      await shortHost.client.actor(ACTOR_ID).send({ seq: 0 }).packetName('Relay').submit();
      await shortRelayEntered.promise;

      const shortStartedAt = performance.now();
      shortShutdownRequested = true;
      const shortShutdown = shortHost.sessionHost.shutdown({
        deadlineMs: SHORT_SHUTDOWN_DEADLINE_MS
      });
      await shortShutdownStarted.promise;
      shortRelayRelease.resolve();
      const shortResult = await shortShutdown;
      const shortEndedAt = performance.now();
      const shortElapsedMs = Math.round(shortEndedAt - shortStartedAt);
      assert.ok(
        closeObservations.length > 0,
        'expected router socket close observation for short deadline'
      );
      const shortDeadlineAt = shortStartedAt + SHORT_SHUTDOWN_DEADLINE_MS;
      for (const obs of closeObservations) {
        assert.ok(
          obs.closedAt < shortDeadlineAt,
          `expected router socket close before short deadline (${Math.round(obs.closedAt - shortStartedAt)}ms >= ${SHORT_SHUTDOWN_DEADLINE_MS}ms)`
        );
        const expectedRemaining = shortDeadlineAt - obs.closedAt;
        assert.ok(
          expectedRemaining >= SHORT_SHUTDOWN_MIN_REMAINING_MS,
          `expected at least ${SHORT_SHUTDOWN_MIN_REMAINING_MS}ms remaining at router close to test dynamic linger, got ${Math.round(expectedRemaining)}ms`
        );
        assert.ok(
          obs.linger > 0 && obs.linger < SHORT_SHUTDOWN_DEADLINE_MS,
          `expected router linger strictly below initial deadline ${SHORT_SHUTDOWN_DEADLINE_MS}ms, got ${obs.linger}ms`
        );
        assert.ok(
          Math.abs(obs.linger - expectedRemaining) <= SHORT_SHUTDOWN_LINGER_TOLERANCE_MS,
          `expected router linger (${obs.linger}ms) within ${SHORT_SHUTDOWN_LINGER_TOLERANCE_MS}ms of remaining deadline (${Math.round(expectedRemaining)}ms)`
        );
      }
      // Every router socket closed before the deadline with remaining < 1000ms, so waiting out
      // min(1000ms, remaining) during context close against a live peer may reach the deadline.
      if (shortResult.outcome === ZLinkFrameworkTerminationOutcome.ForceStopped) {
        assert.equal(shortResult.reason, ZLinkFrameworkTerminationReason.DeadlineExceeded);
        assert.ok(
          shortEndedAt >= shortDeadlineAt - 20,
          `expected DeadlineExceeded only after deadline elapsed during post-close linger wait (elapsed=${shortElapsedMs}ms)`
        );
        shortHost.assertChildAlive();
      } else {
        assert.deepEqual(shortResult, {
          outcome: ZLinkFrameworkTerminationOutcome.Stopped,
          reason: ZLinkFrameworkTerminationReason.None
        });
        await until(
          () => eventsShort.includes('disconnect:done'),
          () =>
            `remote actor did not receive disconnect under short deadline (result=${JSON.stringify(shortResult)}, elapsedMs=${shortElapsedMs}, observations=${JSON.stringify(closeObservations)}, events=${JSON.stringify(eventsShort)})`
        );
        await shortHost.flushRemoteActor(98);
        shortHost.assertChildAlive();
        assert.equal(eventsShort.filter((entry) => entry === 'disconnect').length, 1);
      }
    }
  );

  test(
    'unscoped STREAM session drain keeps host owner lease until accepted relay completes',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const relayEntered = deferred();
      const relayRelease = deferred();
      const ownerDeleteObserved = deferred();
      let heldFirst = false;
      let relayReleased = false;
      let ownerDeletedBeforeRelayRelease = false;

      const { sessionHost, client, locations, flushRemoteActor, assertChildAlive } =
        await startTwoHosts(t, {
          events,
          secondMesh: true,
          onSessionStoreWrite(request) {
            const hasOwnerDelete = request.mutations?.some((mutation) => {
              const keyText =
                typeof mutation.key === 'string' ? mutation.key : (mutation.key?.value ?? '');
              return mutation.kind === 'delete' && keyText.includes('owner');
            });
            if (hasOwnerDelete) {
              if (!relayReleased) ownerDeletedBeforeRelayRelease = true;
              ownerDeleteObserved.resolve();
            }
          },
          async onRelayDispatch(dispatch, payload) {
            if (!heldFirst) {
              heldFirst = true;
              relayEntered.resolve();
              await relayRelease.promise;
            }
            await dispatch.actor.relay(payload);
          }
        });
      t.after(() => relayRelease.resolve());

      const scanOwners = async () => {
        const result = await locations.scan({ prefix: '', limit: 100 });
        return (result.value?.items ?? []).filter((entry) => {
          const keyText = typeof entry.key === 'string' ? entry.key : (entry.key?.value ?? '');
          return keyText.includes('owner');
        }).length;
      };
      const initialOwnerCount = await scanOwners();
      assert.ok(
        initialOwnerCount >= 2,
        `expected at least 2 owner leases, got ${initialOwnerCount}`
      );

      await client.actor(ACTOR_ID).send({ seq: 1 }).packetName('Relay').submit();
      await relayEntered.promise;

      const shutdownPromise = sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      await Promise.race([ownerDeleteObserved.promise, wait(150)]);
      assert.equal(
        ownerDeletedBeforeRelayRelease,
        false,
        'owner lease must remain active while an accepted unscoped STREAM relay is in flight'
      );
      assert.equal(
        await scanOwners(),
        initialOwnerCount,
        'owner lease must stay in Location Store until unscoped STREAM drain completes'
      );

      relayReleased = true;
      relayRelease.resolve();
      assert.deepEqual(await shutdownPromise, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      await until(
        () => events.includes('relay:1') && events.includes('disconnect:done'),
        () => `expected relay:1 and disconnect:done, got ${JSON.stringify(events)}`
      );
      await flushRemoteActor(95);
      assertChildAlive();
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);
    }
  );

  test(
    'unscoped STREAM session drain completes accepted relay and submits disconnect before Spot onClosing',
    { timeout: 30_000 },
    async (t) => {
      const events = [];
      const relayEntered = deferred();
      const relayRelease = deferred();
      const spotClosingEntered = deferred();
      let heldFirst = false;

      const createRouterSocket = binding.createRouterSocket;
      t.mock.method(binding, 'createRouterSocket', function (...args) {
        const socket = createRouterSocket.apply(this, args);
        const origRequest = socket.request;
        t.mock.method(socket, 'request', function (...reqArgs) {
          const op = origRequest.apply(this, reqArgs);
          let isDisconnectRequest = false;
          const wrappedOps = new WeakSet();
          const wrapOp = (target) => {
            if (
              target === null ||
              target === undefined ||
              typeof target !== 'object' ||
              wrappedOps.has(target)
            ) {
              return target;
            }
            wrappedOps.add(target);
            if (typeof target.message === 'function') {
              const origMessage = target.message.bind(target);
              target.message = (part) => {
                const bytes =
                  typeof part === 'string'
                    ? Buffer.from(part)
                    : Buffer.isBuffer(part) || ArrayBuffer.isView(part)
                      ? Buffer.from(part.buffer, part.byteOffset, part.byteLength)
                      : typeof part?.data === 'function'
                        ? Buffer.from(part.data())
                        : undefined;
                if (
                  bytes !== undefined &&
                  bytes.includes('zlink.framework.actor.session_disconnected')
                ) {
                  isDisconnectRequest = true;
                }
                return wrapOp(origMessage(part));
              };
            }
            if (typeof target.timeout === 'function') {
              const origTimeout = target.timeout.bind(target);
              target.timeout = (...timeoutArgs) => wrapOp(origTimeout(...timeoutArgs));
            }
            if (typeof target.submit === 'function') {
              const origSubmit = target.submit.bind(target);
              target.submit = (...submitArgs) => {
                const submission = origSubmit(...submitArgs);
                if (isDisconnectRequest) {
                  events.push('disconnect:submitted');
                }
                return submission;
              };
            }
            return target;
          };
          return wrapOp(op);
        });
        return socket;
      });

      const { sessionHost, client, flushRemoteActor, assertChildAlive } = await startTwoHosts(t, {
        events,
        onSessionSpotClosing() {
          events.push('spot:onClosing');
          spotClosingEntered.resolve();
        },
        async onRelayDispatch(dispatch, payload) {
          if (!heldFirst) {
            heldFirst = true;
            relayEntered.resolve();
            await relayRelease.promise;
          }
          await dispatch.actor.relay(payload);
          events.push('relay:completed');
        }
      });
      t.after(() => relayRelease.resolve());

      await client.actor(ACTOR_ID).send({ seq: 1 }).packetName('Relay').submit();
      await relayEntered.promise;

      const shutdownPromise = sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      await Promise.race([spotClosingEntered.promise, wait(150)]);
      assert.equal(
        events.includes('spot:onClosing'),
        false,
        `Spot onClosing must wait for accepted unscoped STREAM drain, got ${JSON.stringify(events)}`
      );

      relayRelease.resolve();
      assert.deepEqual(await shutdownPromise, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      await until(
        () =>
          events.includes('relay:1') &&
          events.includes('disconnect:done') &&
          events.includes('spot:onClosing'),
        () => `expected relay:1, disconnect:done, spot:onClosing, got ${JSON.stringify(events)}`
      );
      const relayCompletedIndex = events.indexOf('relay:completed');
      const disconnectSubmittedIndex = events.indexOf('disconnect:submitted');
      const closingIndex = events.indexOf('spot:onClosing');
      assert.ok(
        relayCompletedIndex >= 0 &&
          disconnectSubmittedIndex > relayCompletedIndex &&
          disconnectSubmittedIndex < closingIndex,
        `expected relay:completed -> disconnect:submitted -> spot:onClosing, got ${JSON.stringify(events)}`
      );
      const relayIndex = events.indexOf('relay:1');
      const disconnectIndex = events.indexOf('disconnect');
      assert.ok(
        relayIndex >= 0 && relayIndex < disconnectIndex,
        `expected relay:1 before disconnect, got ${JSON.stringify(events)}`
      );
      await flushRemoteActor(96);
      assertChildAlive();
      assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);
    }
  );
}
