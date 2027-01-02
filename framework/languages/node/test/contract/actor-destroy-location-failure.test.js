const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');
const connector = require('../../packages/stream-connector/dist');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const telemetry = require('./helpers/telemetry-log-capture');
const {
  encodeStreamHeader,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  encodeSessionDisconnected
} = require('../../packages/framework/dist/runtime/actors/session-disconnected-wire');
const {
  ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET
} = require('../../packages/framework/dist/runtime/actors/actor-packet-relay-wire');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  decodeActorAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function startActorHost(t, fault, withSession = fault === 'session') {
  await telemetry.observed();
  const base = createEmptyInMemoryLocationStoreForTesting();
  const storeError = new Error('Controlled Actor authority write failure');
  const deleteObserved = deferred();
  const allowDelete = deferred();
  const closingObserved = deferred();
  const allowClosing = deferred();
  const requestResolved = deferred();
  const allowDelivery = deferred();
  const selfDestroyAccepted = deferred();
  const allowHandlerReturn = deferred();
  let holdNextRequest = false;
  let remainingFaults = 0;
  let deleteCalls = 0;
  let conflicts = 0;
  let actors;
  let actorRef;
  let actorContext;
  const disconnected = [];
  const store = {
    read: (key, signal) => base.read(key, signal),
    scan: (request, signal) => base.scan(request, signal),
    async write(request, signal) {
      if (
        fault === 'closing' &&
        remainingFaults > 0 &&
        request.mutations.some(
          (mutation) =>
            mutation.kind === 'put' &&
            mutation.key.value === 'authority\0actor\0destroy-player' &&
            actorAuthorityState(JSON.parse(Buffer.from(mutation.bytes).toString('utf8'))) ===
              'closing'
        )
      ) {
        remainingFaults--;
        closingObserved.resolve();
        if ((await allowClosing.promise) === 'accept') return await base.write(request, signal);
        throw storeError;
      }
      const deletion = request.mutations.find(
        (mutation) =>
          mutation.kind === 'delete' && mutation.key.value === 'authority\0actor\0destroy-player'
      );
      if (deletion !== undefined) {
        deleteCalls++;
        if (remainingFaults > 0 && fault === 'pause') {
          deleteObserved.resolve();
          await allowDelete.promise;
        }
        if (remainingFaults > 0) {
          remainingFaults--;
          if (fault === 'pause') return await base.write(request, signal);
          if (fault === 'throw') {
            deleteObserved.resolve();
            throw storeError;
          }
          const previous = await base.read(deletion.key, signal);
          assert.equal(previous.kind, 'found');
          const preserved = await base.write(
            {
              conditions: [
                { kind: 'version', key: deletion.key, expected: previous.value.version }
              ],
              mutations: [{ kind: 'put', key: deletion.key, bytes: previous.value.bytes }]
            },
            signal
          );
          assert.equal(preserved.kind, 'applied');
          const result = await base.write(request, signal);
          assert.equal(result.kind, 'conflict');
          conflicts++;
          if (remainingFaults === 0) deleteObserved.resolve();
          return result;
        }
      }
      return await base.write(request, signal);
    },
    dispose: () => base.dispose?.()
  };
  class Player {
    constructor(context) {
      this.context = context;
      actorContext = context;
    }
  }
  class Factory {
    async create(context) {
      return new Player(context);
    }
  }
  class Entry {
    constructor(context) {
      this.context = context;
    }
    configure() {}
    async onDisconnectActor(actor) {
      disconnected.push(actor.context.actorId);
    }
  }
  class SelfDestroy {
    async handle() {
      assert.equal(await actors.destroy(actorRef), true);
      if (fault === 'resolved') {
        selfDestroyAccepted.resolve();
        await allowHandlerReturn.promise;
      }
      const authority = await readAuthority();
      return { state: actorAuthorityState(authority) };
    }
  }
  class ReadGeneration {
    async handle() {
      return { generation: String(actorContext.objectGeneration) };
    }
  }
  let sessionContext;
  class SessionFactory {
    async create(context) {
      sessionContext = context;
      return {
        context,
        async onDispatch() {
          await context.actors.bindOrGet(actorRef);
          await context.client.reply({ bound: true }).submit();
        }
      };
    }
  }
  nestjs.zlinkEntrySpotActorRequestHandler({
    entrySpot: () => Entry,
    actor: () => Player,
    packetName: 'SelfDestroy'
  })(SelfDestroy);
  nestjs.zlinkEntrySpotActorRequestHandler({
    entrySpot: () => Entry,
    actor: () => Player,
    packetName: 'ReadGeneration'
  })(ReadGeneration);
  const builder = nestjs.zlinkFramework().addLocationStore(store);
  builder.configureDispatch().messageFlow('normal');
  builder
    .addRouteMesh('destroy')
    .listen('tcp://127.0.0.1:0')
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', Factory, (factory) => factory.disableRelocation());
  if (withSession) {
    builder
      .addStreamNode('clients')
      .bind('ws://127.0.0.1:*')
      .enableActorDispatch()
      .registerSession(SessionFactory);
  }
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [
      Factory,
      SelfDestroy,
      ReadGeneration,
      ...(withSession ? [SessionFactory] : []),
      ...(fault === 'resolved'
        ? [
            {
              provide: Symbol.for('zlink.internal.actor.transport-delivery-gate'),
              useValue: {
                waitBeforeSubmit() {
                  if (!holdNextRequest) return;
                  holdNextRequest = false;
                  requestResolved.resolve();
                  return allowDelivery.promise;
                }
              }
            }
          ]
        : [])
    ]
  })(AppModule);
  const createApp = () =>
    NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
  const app = withSession
    ? await createBrowserSafeStreamApp(createApp, 'clients')
    : await createApp();
  t.after(() => app.close());
  const taskFailures = [];
  const cleanupFailures = [];
  const cleanupFailed = deferred();
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  runtime.errorSink.onRuntimeTaskException(({ taskName, error }) => {
      taskFailures.push(taskName);
      if (taskName !== 'Actor terminal cleanup') return;
      cleanupFailures.push(error);
      cleanupFailed.resolve(error);
    });
  actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
  const create = () => actors.getOrCreate('destroy-player', 'player').inMesh('destroy').submit();
  const warmup = await create();
  assert.equal(await actors.destroy(warmup.actor), true);
  const created = await create();
  actorRef = created.actor;
  assert.ok(actorRef.objectGeneration > 1n);
  deleteCalls = 0;
  const readRecord = () => base.read({ value: 'authority\0actor\0destroy-player' });
  async function readAuthority() {
    const result = await readRecord();
    assert.equal(result.kind, 'found');
    return JSON.parse(Buffer.from(result.value.bytes).toString('utf8'));
  }

  return {
    actors,
    actorRef,
    create,
    storeError,
    runtime,
    disconnected,
    taskFailures,
    cleanupFailures,
    cleanupFailed: cleanupFailed.promise,
    closingObserved: closingObserved.promise,
    allowClosing: allowClosing.resolve,
    requestResolved: requestResolved.promise,
    allowDelivery: allowDelivery.resolve,
    selfDestroyAccepted: selfDestroyAccepted.promise,
    allowHandlerReturn: allowHandlerReturn.resolve,
    holdNextRequest() {
      holdNextRequest = true;
    },
    deleteObserved: deleteObserved.promise,
    allowDelete: allowDelete.resolve,
    get deleteCalls() {
      return deleteCalls;
    },
    get conflicts() {
      return conflicts;
    },
    get contextGeneration() {
      return actorContext.objectGeneration;
    },
    arm() {
      remainingFaults = fault === 'conflict' ? 2 : 1;
    },
    selfDestroy: () => request('SelfDestroy'),
    get boundSession() { return actorContext.boundSession; },
    readGeneration: () => request('ReadGeneration'),
    authority: readAuthority,
    readRecord,
    async bindSession() {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint: app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).getListenerStatus('stream', 'clients')
          .endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
      });
      t.after(() => client.close());
      await client.connect();
      assert.deepEqual(await client.request({}).packetName('Bind').submit(), { bound: true });
      assert.equal(sessionContext.boundActors[0]?.actorId, actorRef.actorId);
      return sessionContext.stream;
    }
  };

  async function request(packetName) {
    return await app
      .get(nestjs.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorRef.actorId, {})
      .packetName(packetName)
      .submit();
  }
}

function actorAuthorityState(authority) {
  return decodeActorAuthorityPayload(Buffer.from(authority.payload, 'base64')).state;
}

test(
  'destroy rolls back admission and teardown when the Closing CAS fails',
  { timeout: 20000 },
  async (t) => {
    const host = await startActorHost(t, 'closing');
    host.arm();
    host.allowClosing();
    await assert.rejects(
      () => host.actors.destroy(host.actorRef),
      (error) =>
        error.kind === ZLinkFrameworkErrorKind.Unavailable && error.cause === host.storeError
    );
    assert.equal(actorAuthorityState(await host.authority()), 'ready');
    assert.equal(host.deleteCalls, 0);
    assert.deepEqual(await host.readGeneration(), {
      generation: String(host.actorRef.objectGeneration)
    });
    assert.equal(await host.actors.destroy(host.actorRef), true);
  }
);

test(
  'requestDuringClosingCasIsUnavailableAndServedAfterCasFailure',
  { timeout: 20000 },
  async (t) => {
    const host = await startActorHost(t, 'closing');
    host.arm();
    const destroy = assert.rejects(
      host.actors.destroy(host.actorRef),
      (error) =>
        error.kind === ZLinkFrameworkErrorKind.Unavailable && error.cause === host.storeError
    );
    let refusal;
    try {
      await host.closingObserved;
      refusal = await host.readGeneration().catch((error) => error);
    } finally {
      host.allowClosing();
      await destroy;
    }
    assert.equal(refusal?.kind, ZLinkFrameworkErrorKind.Unavailable, String(refusal));
    const authority = await host.authority();
    assert.equal(actorAuthorityState(authority), 'ready');
    assert.equal(authority.objectGeneration, String(host.actorRef.objectGeneration));
    assert.deepEqual(await host.readGeneration(), {
      generation: String(host.actorRef.objectGeneration)
    });
  }
);

/** Starts the notification of the Session in `source` and returns its delivery to the Actor. */
async function disconnectNotification(t, host, source) {
  const entry = host.runtime.spotNodeRuntime;
  if (source === 'remote') {
    const header = encodeStreamHeader({
      kind: ZLinkStreamMessageKind.Request,
      codec: ZLinkStreamCodec.Raw,
      flags: ZLinkStreamHeaderFlags.HasRequestSeq,
      requestSeq: 1n,
      name: ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET,
      metadata: new Map()
    });
    const parts = [header, encodeSessionDisconnected('session-node', 1n, 1n)];
    return () => ({
      delivery: entry.dispatchEntryActorPacket(
        'remote',
        host.actorRef.actorId,
        parts.map((part) => new ZLinkBufferMessage(part)),
        true
      )
    });
  }
  const stream = await host.bindSession();
  const arrived = deferred();
  const dispatch = entry.dispatchEntryActorPacket.bind(entry);
  t.mock.method(entry, 'dispatchEntryActorPacket', (...packet) => {
    const delivery = dispatch(...packet);
    arrived.resolve({ delivery });
    return delivery;
  });
  return async () => {
    await stream.close();
    return await arrived.promise;
  };
}

for (const source of ['local', 'remote'])
  for (const accepted of [false, true])
    test(
      `a ${source} Session disconnect waits for the Closing CAS (accepted=${accepted})`,
      { timeout: 20000 },
      async (t) => {
        const host = await startActorHost(t, 'closing', source === 'local');
        const disconnect = await disconnectNotification(t, host, source);
        host.arm();
        const destroy = host.actors.destroy(host.actorRef).catch((error) => error);
        let delivery;
        try {
          await host.closingObserved;
          ({ delivery } = await disconnect());
          delivery.catch(() => undefined);
          assert.deepEqual(host.disconnected, []);
        } finally {
          host.allowClosing(accepted ? 'accept' : undefined);
        }
        const result = await destroy;
        const reply = await delivery;
        assert.equal(reply !== undefined, source === 'remote');
        if (accepted) {
          assert.equal(result, true);
          assert.deepEqual(host.disconnected, []);
        } else {
          assert.equal(result.kind, ZLinkFrameworkErrorKind.Unavailable);
          assert.deepEqual(host.disconnected, [host.actorRef.actorId]);
        }
        assert.deepEqual(host.taskFailures, []);
      }
    );

test('requestAfterClosingCasIsNotFound', { timeout: 20000 }, async (t) => {
  const host = await startActorHost(t, 'resolved');
  host.holdNextRequest();
  const request = host.readGeneration().catch((error) => error);
  let destroy;
  let refusal;
  try {
    await Promise.race([host.requestResolved, request]);
    destroy = host.selfDestroy();
    await Promise.race([host.selfDestroyAccepted, destroy]);
    host.allowDelivery();
    refusal = await request;
    assert.equal(actorAuthorityState(await host.authority()), 'closing');
  } finally {
    host.allowDelivery();
    host.allowHandlerReturn();
    await Promise.allSettled([request, destroy]);
  }
  assert.deepEqual(await destroy, { state: 'closing' });
  assert.equal(refusal?.kind, ZLinkFrameworkErrorKind.NotFound, String(refusal));
});

test(
  'destroy removes authority after the bound connection closes',
  { timeout: 20000 },
  async (t) => {
    const host = await startActorHost(t, 'session');
    const stream = await host.bindSession();
    // Close the transport before normal Session cleanup removes the binding.
    await stream.close();
    const result = await host.actors.destroy(host.actorRef).catch(async (error) => {
      t.diagnostic(
        `Authority state after destroy failed: ${actorAuthorityState(await host.authority())}`
      );
      throw error;
    });
    assert.equal(result, true);
    const next = await host.create();
    assert.equal(next.status, 'created');
    assert.ok(next.actor.objectGeneration > host.actorRef.objectGeneration);
  }
);

for (const self of [true, false]) {
  test(
    `a failed destroy step is reported once and keeps its exact incarnation (self=${self})`,
    { timeout: 20000 },
    async (t) => {
      const host = await startActorHost(t, 'throw');
      host.arm();
      if (self) assert.deepEqual(await host.selfDestroy(), { state: 'closing' });
      else assert.equal(await host.actors.destroy(host.actorRef), true);
      const error = await host.cleanupFailed;
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(error.cause, host.storeError);
      assert.equal(await host.actors.destroy(host.actorRef), true);
      await new Promise((resolve) => setImmediate(resolve));
      assert.deepEqual(host.cleanupFailures, [error]);
      assert.equal(await host.actors.find(host.actorRef.actorId), undefined);
      assert.equal(host.contextGeneration, host.actorRef.objectGeneration);
      assert.equal(host.deleteCalls, 1);
      const authority = await host.authority();
      assert.equal(authority.objectGeneration, String(host.actorRef.objectGeneration));
      assert.equal(actorAuthorityState(authority), 'closing');
    }
  );
}

test(
  'destroy reports a failure when both authority delete CAS attempts conflict',
  { timeout: 20000 },
  async (t) => {
    const host = await startActorHost(t, 'conflict');
    host.arm();
    assert.equal(await host.actors.destroy(host.actorRef), true);
    assert.equal((await host.cleanupFailed).kind, ZLinkFrameworkErrorKind.Unavailable);
    assert.equal(host.conflicts, 2);
    assert.equal(await host.actors.destroy(host.actorRef), true);
    assert.equal(host.deleteCalls, 2);
    assert.equal(await host.actors.find(host.actorRef.actorId), undefined);
    const authority = await host.authority();
    assert.equal(authority.objectGeneration, String(host.actorRef.objectGeneration));
    assert.equal(actorAuthorityState(authority), 'closing');
  }
);

test(
  'successful destroy allows getOrCreate to allocate a new generation',
  { timeout: 20000 },
  async (t) => {
    const host = await startActorHost(t, 'none');
    assert.equal(await host.actors.destroy(host.actorRef), true);
    const next = await host.create();
    assert.equal(next.status, 'created');
    assert.ok(next.actor.objectGeneration > host.actorRef.objectGeneration);
    assert.deepEqual(await host.actors.find(next.actor.actorId), next.actor);
    assert.equal(await host.actors.destroy(next.actor), true);
  }
);

for (const operation of ['find', 'create', 'join', 'self', 'stale']) {
  test(`Actor destroy lifecycle contract (${operation})`, { timeout: 20000 }, async (t) => {
    const host = await startActorHost(t, 'pause');
    const ready = await host.authority();
    host.arm();
    const destroy = operation === 'self' ? host.selfDestroy() : host.actors.destroy(host.actorRef);
    const joined = [];
    try {
      await host.deleteObserved;
      if (operation === 'find') {
        assert.equal(await host.actors.find(host.actorRef.actorId), undefined);
      } else if (operation === 'create') {
        const next = host.create();
        joined.push(next);
        const observed = await Promise.race([
          next,
          new Promise((resolve) => setTimeout(resolve, 30, 'pending'))
        ]);
        assert.equal(observed, 'pending');
      } else if (operation === 'join' || operation === 'self') {
        if (operation === 'self') assert.deepEqual(await destroy, { state: 'closing' });
        const closing = await host.authority();
        for (const field of [
          'objectGeneration',
          'authorityOwnerGeneration',
          'ownerId',
          'ownerLeaseGeneration'
        ]) {
          assert.equal(closing[field], ready[field]);
        }
        assert.equal(await host.actors.destroy(host.actorRef), true);
        assert.equal(actorAuthorityState(await host.authority()), 'closing');
      }
    } finally {
      host.allowDelete();
      await destroy;
      await Promise.allSettled(joined);
    }
    if (operation === 'create' || operation === 'stale') {
      const next = await (joined[0] ?? host.create());
      assert.equal(next.status, 'created');
      assert.ok(next.actor.objectGeneration > host.actorRef.objectGeneration);
      if (operation === 'stale') {
        await assert.rejects(
          () => host.actors.destroy(host.actorRef),
          (error) => error.kind === ZLinkFrameworkErrorKind.InvalidOperation
        );
        assert.deepEqual(await host.actors.find(next.actor.actorId), next.actor);
      }
    }
  });
}

test('bound push reports NotFound after its Actor is destroyed', { timeout: 20000 }, async (t) => {
  const host = await startActorHost(t, 'closing');
  const bound = host.boundSession;
  const push = () => bound.send({}).packetName('Push').submit();
  await assert.rejects(push(), { kind: ZLinkFrameworkErrorKind.InvalidOperation });
  assert.equal(await host.actors.destroy(host.actorRef), true);
  assert.equal((await host.create()).status, 'created');
  await assert.rejects(push(), { kind: ZLinkFrameworkErrorKind.NotFound });
});
