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
const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');
const {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  admitServiceRequest
} = require('../../packages/framework/dist/runtime/foundation/durable-service-request');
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
  ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET
} = require('../../packages/framework/dist/runtime/actors/actor-packet-relay-wire');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  ZLinkNodeRawMeshBackend
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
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

function createFreezableLocationStore() {
  const inner = createEmptyInMemoryLocationStoreForTesting();
  const lastScans = new Map();
  const frozenReads = new Map();
  const deletedKeys = new Set();
  let frozen = false;
  return {
    freeze() {
      frozen = true;
    },
    async read(key, signal) {
      if (frozen && deletedKeys.has(key.value) && frozenReads.has(key.value)) {
        return frozenReads.get(key.value);
      }
      const result = await inner.read(key, signal);
      if (!frozen) {
        frozenReads.set(key.value, result);
      }
      return result;
    },
    async write(request, signal) {
      const result = await inner.write(request, signal);
      if (frozen && result.kind === 'applied') {
        for (const mutation of request.mutations) {
          if (mutation.kind === 'delete') {
            deletedKeys.add(mutation.key.value);
          }
        }
      }
      return result;
    },
    async scan(request, signal) {
      if (frozen && request.cursor === undefined && lastScans.has(request.prefix)) {
        return lastScans.get(request.prefix);
      }
      const result = await inner.scan(request, signal);
      if (
        !frozen &&
        request.cursor === undefined &&
        result.kind === 'page' &&
        result.value.nextCursor === undefined
      ) {
        lastScans.set(request.prefix, result);
      }
      return result;
    }
  };
}

async function startTwoHosts(
  t,
  { holdDisconnect, events, locations = createEmptyInMemoryLocationStoreForTesting() }
) {
  const mesh = `session-disconnect-${randomUUID()}`;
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
    const originalRequestToActor = ZLinkNodeRawMeshBackend.prototype.requestToActor;
    const disconnectObservations = { submitted: 0, admitted: 0 };
    t.mock.method(
      ZLinkNodeRawMeshBackend.prototype,
      'requestToActor',
      function (actor, parts, options, completion) {
        let header;
        if (Array.isArray(parts) && parts[0] instanceof Uint8Array) {
          try {
            header = protocol.decodeStreamHeader(parts[0]);
          } catch {
            header = undefined;
          }
        }
        if (header?.name !== ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET) {
          return originalRequestToActor.call(this, actor, parts, options, completion);
        }
        disconnectObservations.submitted += 1;
        const originalOnAdmitted = options?.onAdmitted;
        const wrappedOptions =
          originalOnAdmitted === undefined
            ? options
            : {
                ...options,
                onAdmitted() {
                  disconnectObservations.admitted += 1;
                  return originalOnAdmitted();
                }
              };
        return originalRequestToActor.call(this, actor, parts, wrappedOptions, completion);
      }
    );

    const holdDisconnect = deferred();
    const events = [];
    const { sessionHost, client } = await startTwoHosts(t, { holdDisconnect, events });

    await client.actor(ACTOR_ID).send({ seq: 0 }).packetName('Relay').submit();
    await until(() => events.includes('relay:0'), 'warmup relay was not received');

    const startedAt = performance.now();
    const result = await sessionHost.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
    const admittedBeforeReturn = disconnectObservations.admitted;
    const submittedBeforeReturn = disconnectObservations.submitted;
    const elapsedMs = performance.now() - startedAt;

    assert.deepEqual(result, {
      outcome: ZLinkFrameworkTerminationOutcome.Stopped,
      reason: ZLinkFrameworkTerminationReason.None
    });
    assert.equal(
      submittedBeforeReturn,
      1,
      'expected shutdown to submit the session disconnect notification'
    );
    assert.equal(
      admittedBeforeReturn,
      1,
      'expected session disconnect notification onAdmitted before shutdown returned'
    );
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

test(
  'mesh router linger is recomputed after pump completion right before close',
  { timeout: 30_000 },
  async (t) => {
    const createRouterSocket = binding.createRouterSocket;
    const originalSetReadableHandler = RawServiceMeshRuntime.prototype.setReadableHandler;
    const originalPumpBatch = RawServiceMeshRuntime.prototype.pumpBatch;
    const originalShutdown = ZLinkNodeRawMeshBackend.prototype.shutdown;
    const realNow = Date.now.bind(Date);
    let nowOffsetMs = 0;

    let capturedReadable;
    let holdNextPump = false;
    const pumpStarted = deferred();
    const pumpGate = deferred();
    const closeObservations = [];
    let unbindCalls = 0;
    let lingerBeforePump;
    let shutdownCalls = 0;

    t.mock.method(Date, 'now', () => realNow() + nowOffsetMs);
    t.mock.method(binding, 'createRouterSocket', function (...args) {
      const socket = createRouterSocket.apply(this, args);
      const origUnbind = socket.unbind;
      const origClose = socket.close;
      t.mock.method(socket, 'unbind', function (...unbindArgs) {
        unbindCalls += 1;
        return origUnbind.apply(this, unbindArgs);
      });
      t.mock.method(socket, 'close', function () {
        closeObservations.push(socket.options.linger);
        return origClose.call(this);
      });
      return socket;
    });
    t.mock.method(RawServiceMeshRuntime.prototype, 'setReadableHandler', function (handler) {
      capturedReadable = handler;
      return originalSetReadableHandler.call(this, handler);
    });
    t.mock.method(RawServiceMeshRuntime.prototype, 'pumpBatch', function (...args) {
      if (holdNextPump) {
        holdNextPump = false;
        pumpStarted.resolve();
        return pumpGate.promise;
      }
      return originalPumpBatch.apply(this, args);
    });
    t.mock.method(
      ZLinkNodeRawMeshBackend.prototype,
      'shutdown',
      async function (timeoutMs, computeLingerMs) {
        shutdownCalls += 1;
        assert.equal(
          typeof computeLingerMs,
          'function',
          'expected shutdown to receive a lazy linger provider'
        );
        lingerBeforePump = computeLingerMs();
        assert.ok(
          lingerBeforePump > 0 && lingerBeforePump <= 1_000,
          `expected bounded positive linger before pump wait, got ${lingerBeforePump}`
        );
        assert.equal(typeof capturedReadable, 'function');
        // Set a stale positive linger beforehand to prove close recomputes it after pumpTask.
        this.setLingerMs(lingerBeforePump);
        holdNextPump = true;
        capturedReadable(true, false, false);
        await pumpStarted.promise;

        const closing = originalShutdown.call(this, timeoutMs, computeLingerMs);
        await Promise.resolve();
        assert.equal(
          closeObservations.length,
          0,
          'router socket must not close before pumpTask completes'
        );

        // Advance clock past the shutdown deadline while shutdown waits on pumpTask.
        nowOffsetMs = SHUTDOWN_DEADLINE_MS + 100;
        pumpGate.resolve(false);
        return await closing;
      }
    );

    const mesh = `router-linger-expire-${randomUUID()}`;
    const locations = createEmptyInMemoryLocationStoreForTesting();
    const builder = nest.zlinkFramework().addLocationStore(locations);
    builder.configureLocations().pollingIntervalMs(20);
    builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').channel(mesh).server();
    class App {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())] })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    t.after(() => app.close().catch(() => undefined));
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    await until(() => host.status.isReady, 'host not ready');

    try {
      const result = await host.shutdown({ deadlineMs: SHUTDOWN_DEADLINE_MS });
      assert.deepEqual(result, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
    } finally {
      nowOffsetMs = 0;
    }

    assert.equal(shutdownCalls, 1);
    assert.ok(closeObservations.length > 0, 'expected router socket close observation');
    assert.equal(closeObservations[0], 0, 'expected expired deadline to close with linger 0');
    assert.ok(unbindCalls >= 1, 'expected pre-close unbind when recomputed linger is 0');
  }
);

test('mesh router normalizes sub-millisecond and omitted linger to zero on close', async (t) => {
  const createRouterSocket = binding.createRouterSocket;
  const closeObservations = [];
  let unbindCalls = 0;
  t.mock.method(binding, 'createRouterSocket', function (...args) {
    const socket = createRouterSocket.apply(this, args);
    const origUnbind = socket.unbind;
    const origClose = socket.close;
    t.mock.method(socket, 'unbind', function (...unbindArgs) {
      unbindCalls += 1;
      return origUnbind.apply(this, unbindArgs);
    });
    t.mock.method(socket, 'close', function () {
      closeObservations.push(socket.options.linger);
      return origClose.call(this);
    });
    return socket;
  });

  // Case 1: sub-millisecond value on router port maps to 0 and keeps pre-close unbind.
  const port = new ZLinkNodeRawBindingPort();
  const hostPort = port.createHost();
  try {
    const router = hostPort.createRouter();
    router.bind('tcp://127.0.0.1:0');
    router.setLingerMs(0.5);
    router.close();
  } finally {
    hostPort.close();
  }
  assert.deepEqual(closeObservations, [0]);
  assert.equal(unbindCalls, 1);

  // Case 2: backend shutdown without a linger provider resets any prior positive linger to 0.
  const backend = new ZLinkNodeRawMeshBackend(
    'linger-default-mesh',
    'node-linger-default',
    new ZLinkNodeRawBindingPort(),
    { registerReceiveFlowTarget() {}, unregisterReceiveFlowTarget() {} }
  );
  backend.setBind('tcp://127.0.0.1:0');
  backend.start();
  backend.setLingerMs(250);
  await backend.shutdown(1_000);
  assert.deepEqual(closeObservations, [0, 0]);
  assert.equal(unbindCalls, 2);

  // Case 3: backend shutdown with a positive provider value still applies it and skips unbind.
  const backendGraceful = new ZLinkNodeRawMeshBackend(
    'linger-graceful-mesh',
    'node-linger-graceful',
    new ZLinkNodeRawBindingPort(),
    { registerReceiveFlowTarget() {}, unregisterReceiveFlowTarget() {} }
  );
  backendGraceful.setBind('tcp://127.0.0.1:0');
  backendGraceful.start();
  await backendGraceful.shutdown(1_000, () => 40);
  assert.deepEqual(closeObservations, [0, 0, 40]);
  assert.equal(unbindCalls, 2);
});

test('admitServiceRequest aborts pending pre-submit admission with RouteNotConnected and leaves submitted operations alone', () => {
  function createPendingHandle() {
    let pending = true;
    const failures = [];
    return {
      handle: {
        id: 1n,
        deadlineMs: performance.now() + 30_000,
        isPending: () => pending,
        setFailureDispatcher() {},
        clearFailureDispatcher() {},
        fail(error) {
          pending = false;
          failures.push(error);
          return true;
        }
      },
      failures
    };
  }

  function createPort(observation) {
    let routeListener;
    return {
      port: {
        observePeerRoute: () => observation,
        observePeerRouteChanged(listener) {
          routeListener = listener;
          return () => {
            if (routeListener === listener) routeListener = undefined;
          };
        },
        observePeerConnectionIntentRemoved: () => () => {}
      },
      notifyRouteChanged(target) {
        routeListener?.(target);
      }
    };
  }

  // Case 1: preSubmitAbortSignal aborts while route is still unready.
  {
    const controller = new AbortController();
    const { handle, failures } = createPendingHandle();
    const { port } = createPort({ ready: false, endpoint: 'tcp://127.0.0.1:9000' });
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      port,
      'peer-1',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      controller.signal
    );
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 0);

    controller.abort();
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failedErrors[0]),
      ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
    assert.equal(failures.length, 0);
  }

  // Case 2: preSubmitAbortSignal is already aborted at entry while route is unready.
  {
    const controller = new AbortController();
    controller.abort();
    const { handle } = createPendingHandle();
    const { port } = createPort({ ready: false, endpoint: 'tcp://127.0.0.1:9000' });
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      port,
      'peer-2',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      controller.signal
    );
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failedErrors[0]),
      ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
  }

  // Case 3: once observation.ready becomes true and start() runs, later preSubmitAbortSignal abort does not fail it.
  {
    const controller = new AbortController();
    const observation = { ready: false, endpoint: 'tcp://127.0.0.1:9000' };
    const { handle, failures } = createPendingHandle();
    const { port, notifyRouteChanged } = createPort(observation);
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      port,
      'peer-3',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      controller.signal
    );
    assert.equal(started, 0);

    observation.ready = true;
    notifyRouteChanged('peer-3');
    assert.equal(started, 1);
    assert.equal(failedErrors.length, 0);

    controller.abort();
    assert.equal(failedErrors.length, 0);
    assert.equal(failures.length, 0);
  }
});

test('admitServiceRequest keeps pre-submit error kind deterministic when port and caller signals are both attached', () => {
  function createPendingHandle() {
    let pending = true;
    const failures = [];
    return {
      handle: {
        id: 1n,
        deadlineMs: performance.now() + 30_000,
        isPending: () => pending,
        setFailureDispatcher() {},
        clearFailureDispatcher() {},
        fail(error) {
          pending = false;
          failures.push(error);
          return true;
        }
      },
      failures
    };
  }

  function createTrackedSignal(controller) {
    const wrapped = controller.signal;
    const listeners = new Set();
    const signal = {
      get aborted() {
        return wrapped.aborted;
      },
      get reason() {
        return wrapped.reason;
      },
      addEventListener(type, listener, options) {
        listeners.add(listener);
        wrapped.addEventListener(type, listener, options);
      },
      removeEventListener(type, listener, options) {
        listeners.delete(listener);
        wrapped.removeEventListener(type, listener, options);
      }
    };
    return { signal, activeListeners: () => listeners.size };
  }

  function createPort(observation, preSubmitAbortSignal) {
    let routeListener;
    let intentListener;
    let activeRouteListeners = 0;
    let activeIntentListeners = 0;
    return {
      port: {
        preSubmitAbortSignal,
        observePeerRoute: () => observation,
        observePeerRouteChanged(listener) {
          routeListener = listener;
          activeRouteListeners += 1;
          return () => {
            if (routeListener !== listener) return;
            routeListener = undefined;
            activeRouteListeners -= 1;
          };
        },
        observePeerConnectionIntentRemoved(listener) {
          intentListener = listener;
          activeIntentListeners += 1;
          return () => {
            if (intentListener !== listener) return;
            intentListener = undefined;
            activeIntentListeners -= 1;
          };
        }
      },
      notifyRouteChanged(target) {
        routeListener?.(target);
      },
      activeListeners: () => activeRouteListeners + activeIntentListeners,
      activeRouteListeners: () => activeRouteListeners,
      activeIntentListeners: () => activeIntentListeners
    };
  }

  const shutdownError = () =>
    createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
      'Request peer route is not ready during host shutdown.'
    );

  // Case 1: explicit caller signal + port signal derived from the same source
  // (derived aborts first during source abort) yields RouteNotConnected.
  {
    const source = new AbortController();
    const derived = new AbortController();
    source.signal.addEventListener('abort', () => derived.abort(shutdownError()), { once: true });
    const portTracked = createTrackedSignal(derived);
    const callerTracked = createTrackedSignal(source);
    const { handle, failures } = createPendingHandle();
    const trackedPort = createPort(
      { ready: false, endpoint: 'tcp://127.0.0.1:9000' },
      portTracked.signal
    );
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      trackedPort.port,
      'peer-both-derived-first',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      callerTracked.signal
    );
    assert.equal(portTracked.activeListeners(), 1);
    assert.equal(callerTracked.activeListeners(), 1);

    source.abort(new Error('Shutdown requested.'));
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failedErrors[0]),
      ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
    assert.equal(failures.length, 0);
    assert.equal(portTracked.activeListeners(), 0);
    assert.equal(callerTracked.activeListeners(), 0);
    assert.equal(trackedPort.activeListeners(), 0);
  }

  // Case 2: explicit caller signal stays live while port signal aborts first
  // (draining publication before shutdown signal) still yields RouteNotConnected.
  {
    const portController = new AbortController();
    const callerController = new AbortController();
    const portTracked = createTrackedSignal(portController);
    const callerTracked = createTrackedSignal(callerController);
    const { handle, failures } = createPendingHandle();
    const trackedPort = createPort(
      { ready: false, endpoint: 'tcp://127.0.0.1:9000' },
      portTracked.signal
    );
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      trackedPort.port,
      'peer-both-port-first',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      callerTracked.signal
    );

    portController.abort(shutdownError());
    callerController.abort(new Error('Shutdown requested.'));
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failedErrors[0]),
      ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
    assert.equal(failures.length, 0);
    assert.equal(portTracked.activeListeners(), 0);
    assert.equal(callerTracked.activeListeners(), 0);
    assert.equal(trackedPort.activeListeners(), 0);
  }

  // Case 3: both signals already aborted at entry yields RouteNotConnected.
  {
    const portController = new AbortController();
    const callerController = new AbortController();
    portController.abort(shutdownError());
    callerController.abort(new Error('Shutdown requested.'));
    const { handle, failures } = createPendingHandle();
    const trackedPort = createPort(
      { ready: false, endpoint: 'tcp://127.0.0.1:9000' },
      portController.signal
    );
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      trackedPort.port,
      'peer-both-preaborted',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      callerController.signal
    );
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failedErrors[0]),
      ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
    assert.equal(failures.length, 0);
    assert.equal(trackedPort.activeListeners(), 0);
  }

  // Case 4: without an explicit caller signal (or when caller passes the same
  // signal instance as the port), port RuntimeShutdown governs.
  for (const passSameSignal of [false, true]) {
    const portController = new AbortController();
    const portTracked = createTrackedSignal(portController);
    const { handle, failures } = createPendingHandle();
    const trackedPort = createPort(
      { ready: false, endpoint: 'tcp://127.0.0.1:9000' },
      portTracked.signal
    );
    let started = 0;
    const failedErrors = [];

    admitServiceRequest(
      trackedPort.port,
      passSameSignal ? 'peer-same-signal' : 'peer-port-only',
      handle,
      () => {
        started += 1;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      passSameSignal ? portTracked.signal : undefined
    );
    assert.equal(portTracked.activeListeners(), 1);

    portController.abort(shutdownError());
    assert.equal(started, 0);
    assert.equal(failedErrors.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failedErrors[0]),
      ZLinkFrameworkInternalErrorKind.RuntimeShutdown
    );
    assert.equal(failures.length, 1);
    assert.equal(
      internalFrameworkErrorKind(failures[0]),
      ZLinkFrameworkInternalErrorKind.RuntimeShutdown
    );
    assert.equal(portTracked.activeListeners(), 0);
    assert.equal(trackedPort.activeListeners(), 0);
  }

  // Case 5: after observation.ready becomes true and start() runs, later aborts
  // on both signals do not fail the submitted operation or leak listeners.
  {
    const portController = new AbortController();
    const callerController = new AbortController();
    const portTracked = createTrackedSignal(portController);
    const callerTracked = createTrackedSignal(callerController);
    const observation = { ready: false, endpoint: 'tcp://127.0.0.1:9000' };
    const { handle, failures } = createPendingHandle();
    const trackedPort = createPort(observation, portTracked.signal);
    let started = 0;
    let finish;
    const failedErrors = [];

    admitServiceRequest(
      trackedPort.port,
      'peer-both-submitted',
      handle,
      (_remaining, finished) => {
        started += 1;
        finish = finished;
      },
      (error) => {
        failedErrors.push(error);
      },
      'actorRequest',
      1n,
      callerTracked.signal
    );
    assert.equal(portTracked.activeListeners(), 1);
    assert.equal(callerTracked.activeListeners(), 1);

    observation.ready = true;
    trackedPort.notifyRouteChanged('peer-both-submitted');
    assert.equal(started, 1);
    assert.equal(portTracked.activeListeners(), 0);
    assert.equal(callerTracked.activeListeners(), 0);
    assert.equal(trackedPort.activeRouteListeners(), 0);
    assert.equal(trackedPort.activeIntentListeners(), 1);

    portController.abort(shutdownError());
    callerController.abort(new Error('Shutdown requested.'));
    assert.equal(failedErrors.length, 0);
    assert.equal(failures.length, 0);

    finish();
    assert.equal(trackedPort.activeIntentListeners(), 0);
  }
});

test(
  'host shutdown completes before deadline when a disconnect notification awaits an unready remote peer route',
  { timeout: 30_000 },
  async (t) => {
    const originalObservePeerRoute = RawServiceMeshRuntime.prototype.observePeerRoute;
    const originalRequestToActor = ZLinkNodeRawMeshBackend.prototype.requestToActor;
    let hideAttemptFailures = false;
    const observations = {
      submitted: 0,
      admitted: 0,
      peerReadyAtSubmit: undefined,
      peerEndpointAtSubmit: undefined
    };
    t.mock.method(
      RawServiceMeshRuntime.prototype,
      'observePeerRoute',
      function (nodeRoutingId, lifecycleGeneration) {
        const observation = originalObservePeerRoute.call(this, nodeRoutingId, lifecycleGeneration);
        if (!hideAttemptFailures || observation.ready || observation.endpoint === undefined) {
          return observation;
        }
        // Reproduce the window where the peer route is unready with its endpoint still known
        // before any reconnect AttemptFailed is observed.
        return { ...observation, connectionAttempts: [] };
      }
    );
    t.mock.method(
      ZLinkNodeRawMeshBackend.prototype,
      'requestToActor',
      function (actor, parts, options, completion) {
        let header;
        if (Array.isArray(parts) && parts[0] instanceof Uint8Array) {
          try {
            header = protocol.decodeStreamHeader(parts[0]);
          } catch {
            header = undefined;
          }
        }
        if (header?.name !== ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET) {
          return originalRequestToActor.call(this, actor, parts, options, completion);
        }
        const peer = this.observePeerRoute(actor.nodeRid);
        observations.submitted += 1;
        observations.peerReadyAtSubmit = peer?.ready;
        observations.peerEndpointAtSubmit = peer?.endpoint;
        const originalOnAdmitted = options?.onAdmitted;
        const wrappedOptions =
          originalOnAdmitted === undefined
            ? options
            : {
                ...options,
                onAdmitted() {
                  observations.admitted += 1;
                  return originalOnAdmitted();
                }
              };
        return originalRequestToActor.call(this, actor, parts, wrappedOptions, completion);
      }
    );

    const locations = createFreezableLocationStore();
    const events = [];
    const { actorApp, sessionApp, sessionHost, client, mesh } = await startTwoHosts(t, {
      events,
      locations
    });

    await client.actor(ACTOR_ID).send({ seq: 0 }).packetName('Relay').submit();
    await until(() => events.includes('relay:0'), 'warmup relay was not received');

    // Freeze location reads/scans so sessionHost retains the stopped owner's stale peer descriptor,
    // reproducing the window where the peer route is unready while its endpoint is still known.
    locations.freeze();
    hideAttemptFailures = true;
    await actorApp.close();
    await until(
      () => sessionApp.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount === 0,
      'session host did not observe owner route becoming unready'
    );

    await client.close();
    await until(
      () => observations.submitted === 1,
      'session host did not initiate disconnect notification for the stopped owner'
    );
    assert.equal(
      observations.peerReadyAtSubmit,
      false,
      'expected disconnect notification to start while owner route is not ready'
    );
    assert.ok(
      observations.peerEndpointAtSubmit !== undefined,
      'expected stale peer endpoint to remain present when disconnect notification started'
    );

    const startedAt = performance.now();
    const result = await sessionHost.shutdown({ deadlineMs: 3_000 });
    const elapsedMs = performance.now() - startedAt;

    assert.deepEqual(result, {
      outcome: ZLinkFrameworkTerminationOutcome.Stopped,
      reason: ZLinkFrameworkTerminationReason.None
    });
    assert.equal(
      observations.admitted,
      0,
      'disconnect notification to an unready stopped peer must not claim admission'
    );
    assert.ok(
      elapsedMs < 1_500,
      `expected shutdown well before 3000ms, took ${Math.round(elapsedMs)}ms`
    );
  }
);
