'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason
} = require('../../packages/framework/dist/contracts');
const binding = require('@zlink-systems/zlink');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const {
  ZLinkRouteMeshRuntimeCoordinator
} = require('../../packages/framework/dist/runtime/host/route-mesh-runtime');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ZLinkManagedStream
} = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');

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

async function startTwoHosts(t, { holdDisconnect, events }) {
  const mesh = `session-disconnect-${randomUUID()}`;
  const locations = new ZLinkInMemoryProviderLocationStore();
  const closing = [];
  let actorApp;
  let sessionApp;

  t.after(async () => {
    holdDisconnect?.resolve();
    for (const close of closing.reverse()) {
      await close().catch(() => undefined);
    }
  });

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
      events.push('disconnect');
      if (holdDisconnect !== undefined) {
        await holdDisconnect.promise;
      }
    }
  }
  class RelayHandler {
    handle(_spot, _actor, _ctx, message) {
      events.push(`relay:${message.seq}`);
    }
  }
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
          await dispatch.actor.relay(payload);
        }
      };
    }
  }

  nest.zlinkEntrySpotActorSendHandler({
    actor: () => Player,
    entrySpot: () => Entry,
    packetName: 'Relay'
  })(RelayHandler);

  const shared = [Entry, RelayHandler];
  const sessionOnly = [SessionFactory];
  for (const type of [...shared, ...sessionOnly]) Injectable()(type);

  async function startHost(role) {
    class PlayerFactory {
      create(context) {
        return new Player(context);
      }
    }
    Injectable()(PlayerFactory);
    const builder = nest.zlinkFramework().addLocationStore(locations);
    builder.configureLocations().pollingIntervalMs(20);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
    route.channel(mesh).server();
    route
      .objects()
      .server()
      .addEntrySpot(Entry, 'player')
      .addActorFactory('player', PlayerFactory, (factory) => factory.disableRelocation());
    if (role === 'session') {
      builder
        .addStreamNode('clients')
        .bind('ws://127.0.0.1:0')
        .enableActorDispatch()
        .registerSession(SessionFactory);
    }
    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [PlayerFactory, ...shared, ...(role === 'session' ? sessionOnly : [])]
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    closing.push(() => app.close());
    await until(() => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, `${role} not ready`);
    return app;
  }

  actorApp = await startHost('actor');
  const created = await actorApp
    .get(nest.ZLINK_ACTOR_MANAGER)
    .getOrCreate(ACTOR_ID, 'player')
    .inMesh(mesh)
    .submit();
  assert.equal(created.status, 'created');

  sessionApp = await startHost('session');
  await until(
    () =>
      [actorApp, sessionApp].every(
        (app) => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount > 0
      ),
    'hosts did not admit each other'
  );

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

  return { actorApp, sessionApp, sessionHost, client, mesh };
}

test(
  'host shutdown completes before deadline when a closing session has an unanswered remote disconnect notification',
  { timeout: 30_000 },
  async (t) => {
    const holdDisconnect = deferred();
    const events = [];
    const { sessionHost, client } = await startTwoHosts(t, { holdDisconnect, events });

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
  }
);

test(
  'host shutdown completes before deadline when an already-sent disconnect notification awaits a silent remote reply',
  { timeout: 30_000 },
  async (t) => {
    const holdDisconnect = deferred();
    const events = [];
    const { sessionHost, client } = await startTwoHosts(t, { holdDisconnect, events });

    const notify = client.request({}).packetName('NotifyDisconnect').timeout(10_000).submit();
    void notify.catch(() => undefined);
    await until(
      () => events.includes('disconnect'),
      'remote actor did not receive disconnect notification before shutdown'
    );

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
    assert.equal(events.filter((entry) => entry === 'disconnect').length, 1);
  }
);

test('remote disconnect waits for transport acceptance before honoring shutdown signal', async () => {
  const shutdown = new AbortController();
  let triggerAdmitted;
  let triggerReply;
  const submitted = deferred();
  const relay = new ZLinkActorPacketRelay({
    meshRouters: {},
    actorManager: () => ({ getState: () => undefined }),
    spotNodeRuntime: () => ({
      meshCompletionTable: () => ({ submit: (request) => new Promise(request) }),
      meshNode: () => ({
        requestToActor(_actor, parts, options, complete) {
          const header = protocol.decodeStreamHeader(parts[0]);
          triggerAdmitted = options.onAdmitted;
          triggerReply = () =>
            complete({
              terminalResult: 0,
              failureCode: 0,
              parts: [
                ZLinkBufferMessage.from(
                  protocol.encodeStreamFrame(
                    {
                      kind: protocol.ZLinkStreamMessageKind.Response,
                      codec: protocol.ZLinkStreamCodec.Raw,
                      flags: 0,
                      requestSeq: header.requestSeq,
                      name: '',
                      metadata: new Map()
                    },
                    new Uint8Array()
                  )
                )
              ]
            });
          submitted.resolve();
        }
      })
    })
  });

  // Case 1: shutdown already started before notification submission.
  shutdown.abort();
  let finished = false;
  const pending = relay
    .notifyRemoteActorDisconnected(
      'actor',
      { sessionNodeRid: 'node-a' },
      undefined,
      { actorId: 'actor', objectGeneration: 1n, nodeRid: 'node-b', meshName: 'mesh' },
      { sessionOwnerNodeRid: 'node-a', sessionOwnerNodeGeneration: 1n, bindingGeneration: 1n },
      undefined,
      shutdown.signal
    )
    .then(() => {
      finished = true;
    });
  await submitted.promise;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(finished, false, 'must wait until transport accepts the notification');

  triggerAdmitted();
  await pending;
  assert.equal(finished, true, 'must return after acceptance without waiting for remote reply');

  // Case 2: normal disconnect still waits for remote reply when not shutting down.
  const active = new AbortController();
  let normalFinished = false;
  const normalPending = relay
    .notifyRemoteActorDisconnected(
      'actor',
      { sessionNodeRid: 'node-a' },
      undefined,
      { actorId: 'actor', objectGeneration: 1n, nodeRid: 'node-b', meshName: 'mesh' },
      { sessionOwnerNodeRid: 'node-a', sessionOwnerNodeGeneration: 1n, bindingGeneration: 1n },
      undefined,
      active.signal
    )
    .then(() => {
      normalFinished = true;
    });
  await new Promise((resolve) => setImmediate(resolve));
  triggerAdmitted();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(normalFinished, false, 'must still wait for reply when not shutting down');

  // Case 3: shutdown starts after acceptance while waiting for remote reply.
  active.abort();
  await normalPending;
  assert.equal(normalFinished, true, 'must stop waiting for reply once shutdown starts');
  assert.equal(typeof triggerReply, 'function');
});

test('remote unbind waits for transport acceptance before honoring shutdown signal', async () => {
  const shutdown = new AbortController();
  const activeBindings = [];
  let triggerAdmitted;
  let triggerReply;
  const service = {
    status: () => ({ state: 2 }),
    bindings: () => activeBindings,
    bindActor(_sessionRid, actor) {
      activeBindings.push({ actor, bindingGeneration: 1n });
      return { high: 0n, low: 1n };
    },
    unbindActor(_sessionRid, _actor, _generation, _timeoutMs, onAdmitted) {
      triggerAdmitted = onAdmitted;
      return { high: 0n, low: 2n };
    }
  };
  let nextSubmit = 0;
  const completions = {
    submit(operation) {
      const id = ++nextSubmit;
      operation();
      if (id === 1) {
        return Promise.resolve({ terminalResult: 0, failureCode: 0, parts: [] });
      }
      return new Promise((resolve) => {
        triggerReply = () => {
          activeBindings.length = 0;
          resolve({ terminalResult: 0, failureCode: 0, parts: [] });
        };
      });
    }
  };
  const stream = new ZLinkManagedStream({}, 'session-1', undefined, service, completions);
  await stream.bindActor(
    { actorId: 'actor', objectGeneration: 1n, nodeRid: 'node-b', meshName: 'mesh' },
    30_000
  );
  assert.equal(stream.actorBindingGeneration('actor'), 1n);

  shutdown.abort();
  let finished = false;
  const pending = stream.unbindActor('actor', 30_000, undefined, shutdown.signal).then(() => {
    finished = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(finished, false, 'must wait until transport accepts the unbind request');

  triggerAdmitted();
  await pending;
  assert.equal(finished, true, 'must return after acceptance without waiting for remote reply');
  assert.equal(stream.actorBindingGeneration('actor'), undefined);
  assert.equal(typeof triggerReply, 'function');
});

test('mesh router socket uses zero linger during normal operation and skips pre-close disconnect only when lingering', () => {
  const createRouterSocket = binding.createRouterSocket;
  const observed = [];
  const port = new ZLinkNodeRawBindingPort();

  // Case 1: default linger is 0; close with linger=0 runs disconnect/unbind before close.
  const hostDefault = port.createHost();
  const socketsDefault = [];
  const origDefault = binding.createRouterSocket;
  binding.createRouterSocket = function (...args) {
    const socket = origDefault.apply(this, args);
    socketsDefault.push(socket);
    const origClose = socket.close;
    socket.close = function () {
      observed.push({ phase: 'default-close', linger: socket.options.linger });
      return origClose.call(socket);
    };
    return socket;
  };
  try {
    const router = hostDefault.createRouter();
    assert.equal(socketsDefault[0].options.linger, 0);
    router.bind('tcp://127.0.0.1:0');
    router.close();
  } finally {
    binding.createRouterSocket = createRouterSocket;
    hostDefault.close();
  }
  assert.deepEqual(observed, [{ phase: 'default-close', linger: 0 }]);

  // Case 2: graceful close sets bounded linger and skips pre-close disconnect/unbind.
  const hostGraceful = port.createHost();
  const socketsGraceful = [];
  let disconnectCalled = 0;
  let unbindCalled = 0;
  binding.createRouterSocket = function (...args) {
    const socket = createRouterSocket.apply(this, args);
    socketsGraceful.push(socket);
    const origDisconnect = socket.disconnect;
    const origUnbind = socket.unbind;
    const origClose = socket.close;
    socket.disconnect = function (...disconnectArgs) {
      disconnectCalled += 1;
      return origDisconnect.apply(socket, disconnectArgs);
    };
    socket.unbind = function (...unbindArgs) {
      unbindCalled += 1;
      return origUnbind.apply(socket, unbindArgs);
    };
    socket.close = function () {
      observed.push({ phase: 'graceful-close', linger: socket.options.linger });
      return origClose.call(socket);
    };
    return socket;
  };
  try {
    const router = hostGraceful.createRouter();
    assert.equal(socketsGraceful[0].options.linger, 0);
    router.bind('tcp://127.0.0.1:0');
    router.setLingerMs(350);
    assert.equal(socketsGraceful[0].options.linger, 350);
    router.close();
  } finally {
    binding.createRouterSocket = createRouterSocket;
    hostGraceful.close();
  }
  assert.equal(disconnectCalled, 0);
  assert.equal(unbindCalled, 0);
  assert.deepEqual(observed, [
    { phase: 'default-close', linger: 0 },
    { phase: 'graceful-close', linger: 350 }
  ]);
});

test(
  'forced host shutdown sets mesh router linger to zero and does not wait for linger',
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
    const { sessionHost } = await startTwoHosts(t, { events });
    t.mock.method(ZLinkRouteMeshRuntimeCoordinator.prototype, 'shutdownHost', async () => ({
      kind: 'forceStopped',
      reason: 'deadline_exceeded'
    }));
    const startedAt = performance.now();
    const result = await sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
    const elapsedMs = performance.now() - startedAt;

    assert.deepEqual(result, {
      outcome: ZLinkFrameworkTerminationOutcome.ForceStopped,
      reason: ZLinkFrameworkTerminationReason.DeadlineExceeded
    });
    assert.ok(
      elapsedMs < 1_000,
      `expected immediate forced shutdown, took ${Math.round(elapsedMs)}ms`
    );
    assert.ok(closeObservations.length > 0, 'expected router socket close observation');
    assert.equal(closeObservations[0], 0);
  }
);
