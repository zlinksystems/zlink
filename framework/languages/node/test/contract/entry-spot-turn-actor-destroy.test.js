'use strict';

// Actor model §6.5, §6.8 and §9: destroy and re-creation from a Spot turn of the Entry Spot.
const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { AsyncLocalStorage } = require('node:async_hooks');
const { EventEmitter } = require('node:events');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const { ZLinkEntrySpotActivation } = require('../../packages/framework/dist/internal');
const connector = require('../../packages/stream-connector/dist');
const {
  decodeActorAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  currentZLinkActorExecution
} = require('../../packages/framework/dist/runtime/actors/actor-execution-context');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');

const MESH = 'destroy';
const OTHER_MESH = 'second';
const TARGET = 'target';
const OTHER = 'other';
const TURNS = ['callback', 'handler', 'timer'];
const STAGE_MS = 5000;
const TEST = { timeout: 40000 };
const authorityKey = (actorId) => `authority\0actor\0${actorId}`;

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((done, fail) => {
    resolve = done;
    reject = fail;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

async function bounded(promise, name) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`Not reached: ${name}`)), STAGE_MS);
      })
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function destroyedInTurn(kind) {
  return (error) => {
    assert.equal(error.kind, kind, String(error));
    assert.match(error.message, /destroyed in this turn .* after the turn ends/);
    return true;
  };
}

/** Records and gates the Location Store calls that carry one Actor's authority. */
class ObservedStore {
  base = createEmptyInMemoryLocationStoreForTesting();
  log = [];
  closingError = new Error('Controlled Closing write failure');
  deletions = { [TARGET]: deferred(), [OTHER]: deferred() };
  targetReads = 0;
  readWaiters = [];

  async read(key, signal) {
    const result = await this.base.read(key, signal);
    if (key.value === authorityKey(TARGET)) {
      this.targetReads += 1;
      for (const waiter of this.readWaiters)
        if (this.targetReads >= waiter.count) waiter.reached.resolve();
    }
    return result;
  }

  scan(request, signal) {
    return this.base.scan(request, signal);
  }

  async write(request, signal) {
    const deleted = [];
    for (const mutation of request.mutations) {
      if (mutation.kind === 'delete' && mutation.key.value.startsWith('authority\0actor\0')) {
        const actorId = mutation.key.value.slice(authorityKey('').length);
        this.log.push(`delete:${actorId}`);
        deleted.push(actorId);
        if (actorId === TARGET && this.heldDelete !== undefined) {
          this.heldDelete.observed.resolve();
          await this.heldDelete.release.promise;
        }
      }
      if (
        this.closingFailure !== undefined &&
        mutation.kind === 'put' &&
        mutation.key.value === authorityKey(TARGET) &&
        authorityState(mutation.bytes) === 'closing'
      ) {
        const failure = this.closingFailure;
        this.closingFailure = undefined;
        failure.observed.resolve();
        await failure.release.promise;
        throw this.closingError;
      }
    }
    const result = await this.base.write(request, signal);
    for (const actorId of deleted) this.deletions[actorId]?.resolve();
    return result;
  }

  dispose() {
    return this.base.dispose?.();
  }

  holdDelete() {
    this.heldDelete = { observed: deferred(), release: deferred() };
    return this.heldDelete;
  }

  failClosing() {
    this.closingFailure = { observed: deferred(), release: deferred() };
    return this.closingFailure;
  }

  /** Lets the host stop after a test that ended with a held call. */
  release() {
    this.heldDelete?.release.resolve();
    this.closingFailure?.release.resolve();
  }

  readsAfter(count) {
    const reached = deferred();
    this.readWaiters.push({ count: this.targetReads + count, reached });
    return reached.promise;
  }

  async targetState() {
    const result = await this.base.read({ value: authorityKey(TARGET) });
    return result.kind === 'found' ? authorityState(result.value.bytes) : result.kind;
  }
}

function authorityState(bytes) {
  const { payload } = JSON.parse(Buffer.from(bytes).toString('utf8'));
  return decodeActorAuthorityPayload(Buffer.from(payload, 'base64')).state;
}

async function startHost(t, { session = false, secondMesh = false } = {}) {
  const outside = AsyncLocalStorage.snapshot();
  const store = new ObservedStore();
  const disconnectQueued = deferred();
  const disconnected = deferred();
  const instances = new Map();
  let entryContext;
  let turnOperation;
  let actorOperation;
  let sessionActor;
  let actors;
  const takeTurnOperation = async () => {
    const operation = turnOperation;
    turnOperation = undefined;
    await operation?.();
  };

  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class Factory {
    async create(context) {
      const actor = new Player(context);
      instances.set(context.actorId, actor);
      return actor;
    }
  }
  class Entry {
    async onCreateActor(actor) {
      entryContext = this.context;
      if (actor.context.actorId === 'callback') await takeTurnOperation();
      return { accepted: true };
    }
    async onDisconnectActor() {
      store.log.push('disconnected');
      disconnected.resolve();
    }
  }
  class OtherEntry {}
  class Room {
    async onCreate() {
      await takeTurnOperation();
      return { accepted: true };
    }
  }
  class SpotRun {
    async handle() {
      await takeTurnOperation();
      return {};
    }
  }
  class OtherSpotRun extends SpotRun {}
  class TimerRun {
    async handle() {
      await takeTurnOperation();
    }
  }
  class ActorRun {
    async handle() {
      const operation = actorOperation;
      actorOperation = undefined;
      await operation?.();
      return { handled: true };
    }
  }
  class SessionFactory {
    async create(context) {
      return {
        context,
        async onDispatch() {
          await context.actors.bindOrGet(sessionActor);
          await context.client.reply({ bound: true }).submit();
        }
      };
    }
  }
  nestjs.zlinkEntrySpotPacketHandler({ entrySpot: () => Entry, packetName: 'Run' })(SpotRun);
  nestjs.zlinkEntrySpotActorRequestHandler({
    entrySpot: () => Entry,
    actor: () => Player,
    packetName: 'ActorRun'
  })(ActorRun);
  if (secondMesh) {
    nestjs.zlinkEntrySpotPacketHandler({ entrySpot: () => OtherEntry, packetName: 'Run' })(
      OtherSpotRun
    );
  }

  const builder = nestjs.zlinkFramework().addLocationStore(store);
  builder
    .addRouteMesh(MESH)
    .listen('tcp://127.0.0.1:0')
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', Factory, (factory) => factory.disableRelocation())
    .addSpotFactory('room', Room, (factory) => factory.disableRelocation());
  if (secondMesh) {
    builder
      .addRouteMesh(OTHER_MESH)
      .listen('tcp://127.0.0.1:0')
      .objects()
      .server()
      .addEntrySpot(OtherEntry, 'guest');
  }
  if (session) {
    builder
      .addStreamNode('clients')
      .bind('ws://127.0.0.1:*')
      .enableActorDispatch()
      .registerSession(SessionFactory);
    const notify = ZLinkEntrySpotActivation.prototype.notifyDisconnectActor;
    t.mock.method(ZLinkEntrySpotActivation.prototype, 'notifyDisconnectActor', function (...args) {
      const queued = notify.apply(this, args);
      disconnectQueued.resolve();
      return queued;
    });
  }
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [
      Factory,
      SpotRun,
      TimerRun,
      ActorRun,
      ...(secondMesh ? [OtherSpotRun] : []),
      ...(session ? [SessionFactory] : [])
    ]
  })(AppModule);
  const createApp = () =>
    NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
  const app = session ? await createBrowserSafeStreamApp(createApp, 'clients') : await createApp();
  const cleanupFailures = [];
  app
    .get(nestjs.ZLINK_FRAMEWORK_RUNTIME)
    .errorSink.onRuntimeTaskException(({ taskName, error }) => {
      if (taskName === 'Actor terminal cleanup') cleanupFailures.push(error);
    });
  t.after(async () => {
    store.release();
    await app.close();
  });
  actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const getOrCreate = (actorId = TARGET) =>
    actors.getOrCreate(actorId, 'player').inMesh(MESH).submit();
  const create = (actorId = TARGET) => actors.create(actorId, 'player').inMesh(MESH).submit();
  const target = (await getOrCreate()).actor;
  const other = (await getOrCreate(OTHER)).actor;
  sessionActor = target;

  /** Runs one operation in a turn; the result settles with it and `ended` after the turn. */
  function start(operation, assign, begin, run = outside) {
    const result = deferred();
    assign(async () => {
      try {
        result.resolve(await operation());
      } catch (error) {
        result.reject(error);
      }
    });
    const ended = run(begin);
    ended.catch(result.reject);
    return { result: result.promise, ended };
  }
  const dispatchRun = async (meshName) => {
    await runtime.spotNodeRuntime.ensureEntryActivation(meshName);
    await runtime.spotNodeRuntime.entryActivations
      .get(meshName)
      .dispatchPacket('Run', {}, { channelName: meshName }, true);
  };
  const begin = {
    callback: () => getOrCreate('callback'),
    handler: () => dispatchRun(MESH),
    timer: async () => {
      const ticked = deferred();
      const operation = turnOperation;
      turnOperation = async () => {
        await operation();
        ticked.resolve();
      };
      const timer = await entryContext.addTimer('run', 1, TimerRun);
      await ticked.promise;
      await timer.cancel();
    },
    otherMesh: () => dispatchRun(OTHER_MESH),
    userSpot: () =>
      app.get(nestjs.ZLINK_SPOT_MANAGER).getOrCreate('room-1', 'room').inMesh(MESH).submit()
  };
  const spotTurn = (kind, operation) =>
    start(operation, (run) => (turnOperation = run), begin[kind]);
  const actorTurn = (actorId, operation) =>
    start(
      operation,
      (run) => (actorOperation = run),
      () =>
        app
          .get(nestjs.ZLINK_ACTOR_CLIENT)
          .requestToActor(actorId, {})
          .packetName('ActorRun')
          .submit()
    );

  return {
    store,
    actors,
    target,
    other,
    getOrCreate,
    create,
    outside,
    disconnectQueued: disconnectQueued.promise,
    disconnected: disconnected.promise,
    destroy: {
      context: () => entryContext.destroyActor(instances.get(TARGET)),
      manager: () => actors.destroy(target)
    },
    cleanupFailures,
    actorIdle: (actorId) =>
      runtime.spotNodeRuntime.entryActivations
        .get(MESH)
        .spotSerialExecutor.actorExecutors.get(actorId)
        .scheduler.whenIdle(),
    startSpotTurn: spotTurn,
    /** Starts the callback turn from the caller's own turn, whose context it inherits. */
    startInheritedSpotTurn: (operation) =>
      start(
        operation,
        (run) => (turnOperation = run),
        begin.callback,
        (inherited) => inherited()
      ),
    startActorTurn: actorTurn,
    async inSpotTurn(kind, operation) {
      const { result, ended } = spotTurn(kind, operation);
      const value = await result;
      await ended;
      return value;
    },
    async inActorTurn(actorId, operation) {
      const { result, ended } = actorTurn(actorId, operation);
      const value = await result;
      await ended;
      return value;
    },
    async bindSession() {
      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint: runtime.getListenerStatus('stream', 'clients').endpoint,
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
      });
      t.after(() => client.close());
      await client.connect();
      assert.deepEqual(await client.request({}).packetName('Bind').submit(), { bound: true });
      return client;
    }
  };
}

for (const turn of TURNS) {
  for (const api of ['context', 'manager']) {
    test(
      `an Entry Spot ${turn}'s destroy returns once Closing is stored (${api})`,
      TEST,
      async (t) => {
        const host = await startHost(t, { session: true });
        const client = await host.bindSession();
        const deletion = host.store.holdDelete();
        await host.inSpotTurn(turn, async () => {
          // The Actor's disconnect callback is accepted while this turn holds the Spot gate.
          host.outside(() => void client.close());
          await bounded(host.disconnectQueued, 'disconnect callback accepted');
          await bounded(host.destroy[api](), 'destroy returned to the Entry Spot turn');
          assert.equal(await host.store.targetState(), 'closing');
          host.store.log.push('turn-end');
        });
        await bounded(host.disconnected, 'disconnect callback ran after the turn');
        await bounded(deletion.observed.promise, 'destroy reached its last step');
        deletion.release.resolve();
        await bounded(host.store.deletions[TARGET].promise, 'authority deleted');
        assert.deepEqual(host.store.log, ['turn-end', 'disconnected', `delete:${TARGET}`]);
        assert.equal(await host.store.targetState(), 'missing');
      }
    );
  }

  test(
    `a destroy that an Entry Spot ${turn} started continues after that turn`,
    TEST,
    async (t) => {
      const host = await startHost(t);
      await host.inSpotTurn(turn, async () => {
        await bounded(host.destroy.manager(), 'destroy returned to the Entry Spot turn');
        // A later destroy from outside runs every step while this turn is still open.
        assert.equal(await host.outside(() => host.actors.destroy(host.other)), true);
        await bounded(host.store.deletions[OTHER].promise, 'later destroy ended');
        assert.deepEqual(host.store.log, [`delete:${OTHER}`]);
        host.store.log.push('turn-end');
      });
      await bounded(host.store.deletions[TARGET].promise, 'destroy continued after the turn');
      assert.deepEqual(host.store.log, [`delete:${OTHER}`, 'turn-end', `delete:${TARGET}`]);
    }
  );

  test(
    `the Entry Spot ${turn} that destroyed an Actor cannot create its ActorId`,
    TEST,
    async (t) => {
      const host = await startHost(t);
      let waiting;
      await host.inSpotTurn(turn, async () => {
        await bounded(host.destroy.context(), 'destroy returned to the Entry Spot turn');
        const reads = host.store.targetReads;
        await assert.rejects(
          bounded(host.getOrCreate(), 'GetOrCreate refused'),
          destroyedInTurn(ZLinkFrameworkErrorKind.InvalidOperation)
        );
        await assert.rejects(
          bounded(host.create(), 'Create refused'),
          destroyedInTurn(ZLinkFrameworkErrorKind.AlreadyExists)
        );
        assert.equal(host.store.targetReads, reads, 'both calls end before the Location Store');
        // GetOrCreate from another turn keeps reading the authority until the destroy ends.
        const polled = host.store.readsAfter(3);
        waiting = host.startActorTurn(OTHER, () => host.getOrCreate());
        await bounded(
          Promise.race([
            polled,
            waiting.result.then(() => assert.fail('GetOrCreate ended before the destroy'))
          ]),
          'GetOrCreate of another turn waits'
        );
      });
      const next = await bounded(waiting.result, 'GetOrCreate of another turn');
      await waiting.ended;
      assert.equal(next.status, 'created');
      assert.ok(next.actor.objectGeneration > host.target.objectGeneration);
    }
  );
}

test('GetOrCreate after the Entry Spot turn creates a new incarnation', TEST, async (t) => {
  const host = await startHost(t);
  await host.inSpotTurn('handler', () => bounded(host.destroy.context(), 'destroy returned'));
  const next = await bounded(host.getOrCreate(), 'GetOrCreate after the turn');
  assert.equal(next.status, 'created');
  assert.ok(next.actor.objectGeneration > host.target.objectGeneration);
});

test('an Actor handler that destroyed its Actor cannot create its ActorId', TEST, async (t) => {
  const host = await startHost(t);
  await host.inActorTurn(TARGET, async () => {
    assert.equal(await host.destroy.manager(), true);
    await assert.rejects(
      bounded(host.getOrCreate(), 'GetOrCreate refused'),
      destroyedInTurn(ZLinkFrameworkErrorKind.InvalidOperation)
    );
    await assert.rejects(
      bounded(host.create(), 'Create refused'),
      destroyedInTurn(ZLinkFrameworkErrorKind.AlreadyExists)
    );
  });
  assert.equal((await bounded(host.getOrCreate(), 'GetOrCreate after the turn')).status, 'created');
});

for (const api of ['context', 'manager']) {
  test(
    `a destroy called in an Actor turn and an Entry Spot turn belongs to both (${api})`,
    TEST,
    async (t) => {
      const handlerEnded = deferred();
      // Registered before the host's own cleanup, which waits for the callback turn.
      t.after(() => handlerEnded.resolve());
      const host = await startHost(t);
      const destroyed = deferred();
      const refuseCreation = async () => {
        await assert.rejects(
          bounded(host.getOrCreate(), 'GetOrCreate refused'),
          destroyedInTurn(ZLinkFrameworkErrorKind.InvalidOperation)
        );
        await assert.rejects(
          bounded(host.create(), 'Create refused'),
          destroyedInTurn(ZLinkFrameworkErrorKind.AlreadyExists)
        );
      };
      let spotTurn;
      const handler = host.startActorTurn(TARGET, async () => {
        spotTurn = host.startInheritedSpotTurn(async () => {
          assert.equal(currentZLinkActorExecution()?.actorId, TARGET);
          await host.destroy[api]();
          destroyed.resolve();
          await handlerEnded.promise;
          assert.equal(currentZLinkActorExecution(), undefined);
          await refuseCreation();
        });
        await bounded(Promise.race([destroyed.promise, spotTurn.result]), 'destroy returned');
        // The Actor's handler turn is still open here and is outside the callback turn.
        await refuseCreation();
      });
      await handler.result;
      // The reply leaves before the turn ends, so wait for the Actor's queue itself.
      await bounded(host.actorIdle(TARGET), 'Actor turn ended');
      handlerEnded.resolve();
      await spotTurn.result;
      await spotTurn.ended;
      assert.equal((await bounded(host.getOrCreate(), 'GetOrCreate')).status, 'created');
    }
  );

  test(
    `an Entry Spot turn joins a running destroy up to its Closing result (${api})`,
    TEST,
    async (t) => {
      const host = await startHost(t);
      const deletion = host.store.holdDelete();
      assert.equal(await host.actors.destroy(host.target), true);
      await bounded(deletion.observed.promise, 'destroy reached its last step');
      await host.inSpotTurn('handler', async () => {
        await bounded(host.destroy[api](), 'joined destroy returned');
        assert.equal(await host.store.targetState(), 'closing');
        await assert.rejects(
          bounded(host.getOrCreate(), 'GetOrCreate refused'),
          destroyedInTurn(ZLinkFrameworkErrorKind.InvalidOperation)
        );
        await assert.rejects(
          bounded(host.create(), 'Create refused'),
          destroyedInTurn(ZLinkFrameworkErrorKind.AlreadyExists)
        );
        // The destroy that another caller started ends while the joined turn is open.
        deletion.release.resolve();
        await bounded(host.store.deletions[TARGET].promise, 'running destroy ended');
        assert.equal(await host.store.targetState(), 'missing');
      });
      assert.equal((await host.getOrCreate()).status, 'created');
    }
  );
}

for (const starter of ['turn', 'outside']) {
  test(
    `a failed Closing write reaches every caller and keeps the Actor (started ${starter})`,
    TEST,
    async (t) => {
      const host = await startHost(t);
      const failure = host.store.failClosing();
      const failed = (error) =>
        error.kind === ZLinkFrameworkErrorKind.Unavailable &&
        error.cause === host.store.closingError;
      const destroyOutside = () => host.outside(() => host.actors.destroy(host.target));
      await host.inSpotTurn('handler', async () => {
        const first = starter === 'turn' ? host.destroy.context() : destroyOutside();
        const firstFailed = assert.rejects(first, failed);
        await bounded(failure.observed.promise, 'Closing write');
        const second = starter === 'turn' ? destroyOutside() : host.destroy.context();
        const secondFailed = assert.rejects(second, failed);
        failure.release.resolve();
        await bounded(Promise.all([firstFailed, secondFailed]), 'Closing failure');
        const existing = await bounded(host.getOrCreate(), 'GetOrCreate after the failure');
        assert.equal(existing.status, 'existing');
        assert.equal(existing.actor.objectGeneration, host.target.objectGeneration);
      });
      assert.deepEqual(host.cleanupFailures, []);
      assert.equal(await host.store.targetState(), 'ready');
      assert.equal(await host.inActorTurn(TARGET, () => 'handled'), 'handled');
      assert.equal(await host.actors.destroy(host.target), true);
    }
  );
}

/** Runs an operation from an event that code outside Framework emits. */
function onOutsideEvent(host, operation) {
  const emitter = new EventEmitter();
  const result = new Promise((resolve, reject) => {
    emitter.once('ready', () => void operation().then(resolve, reject));
  });
  host.outside(() => setImmediate(() => emitter.emit('ready')));
  return result;
}

const completions = {
  'a timer callback': (_host, operation) =>
    new Promise((resolve, reject) => {
      setTimeout(() => void operation().then(resolve, reject), 0);
    }),
  'an outside event': onOutsideEvent
};
for (const [name, complete] of Object.entries(completions)) {
  for (const api of ['context', 'manager']) {
    test(
      `destroy continued from ${name} returns before the disconnect callback runs (${api})`,
      TEST,
      async (t) => {
        const host = await startHost(t, { session: true });
        const client = await host.bindSession();
        await host.inSpotTurn('handler', async () => {
          host.outside(() => void client.close());
          await bounded(host.disconnectQueued, 'disconnect callback accepted');
          await bounded(complete(host, host.destroy[api]), 'destroy returned');
          assert.equal(await host.store.targetState(), 'closing');
          host.store.log.push('turn-end');
        });
        await bounded(host.disconnected, 'disconnect callback ran after the turn');
        assert.equal((await bounded(host.getOrCreate(), 'GetOrCreate')).status, 'created');
        assert.deepEqual(host.store.log, ['turn-end', 'disconnected', `delete:${TARGET}`]);
      }
    );
  }
}

const outsideTurns = {
  'another Actor handler': (host, operation) => host.startActorTurn(OTHER, operation),
  'another Actor handler that an Entry Spot turn awaits': (host, operation) =>
    host.startSpotTurn('handler', () => host.startActorTurn(OTHER, operation).result),
  'an outside event that an Entry Spot turn awaits': (host, operation) =>
    host.startSpotTurn('handler', () => onOutsideEvent(host, operation)),
  'a User Spot turn': (host, operation) => host.startSpotTurn('userSpot', operation),
  "another mesh's Entry Spot turn": (host, operation) => host.startSpotTurn('otherMesh', operation),
  'work left by an ended Entry Spot turn': (host, operation) => {
    const ended = deferred();
    const result = deferred();
    const turn = host.startSpotTurn('handler', async () => {
      void ended.promise.then(operation).then(result.resolve, result.reject);
    });
    turn.ended.then(ended.resolve, ended.reject);
    return { result: result.promise, ended: turn.ended };
  }
};
for (const [name, start] of Object.entries(outsideTurns)) {
  for (const api of ['context', 'manager']) {
    test(`destroy from ${name} returns once Closing is stored (${api})`, TEST, async (t) => {
      const host = await startHost(t, { secondMesh: name.startsWith("another mesh's") });
      const deletion = host.store.holdDelete();
      const turn = start(host, async () => {
        await host.destroy[api]();
        return await host.store.targetState();
      });
      assert.equal(await bounded(turn.result, 'destroy returned'), 'closing');
      await bounded(deletion.observed.promise, 'destroy reached its last step');
      const next = host.getOrCreate();
      deletion.release.resolve();
      assert.equal((await bounded(next, 'GetOrCreate')).status, 'created');
      await turn.ended;
    });
  }
}
