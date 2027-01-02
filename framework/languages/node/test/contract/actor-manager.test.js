const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { prepareZLinkRequestReply, identityRequestReply } = require('../../packages/framework/dist/runtime/messaging/request-result');
const { liveUserSpotAuthority } = require('../helpers/live-user-spot-authority');
const { destroyToTerminal } = require('../helpers/actor-destroy-terminal');
const assert = require('node:assert/strict');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { OperationKind } = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');

const {
  ZLinkEntryActorRuntimeService
} = require('../../packages/framework/dist/runtime/host/entry-actor-runtime');
const {
  ZLinkSpotActorPacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-actor-packet-dispatch');
const {
  ZLinkActorSerialExecutor
} = require('../../packages/framework/dist/runtime/actors/actor-mailbox');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  runWithApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const messageFollow = require(
  '../../packages/framework/dist/runtime/actors/actor-message-follow-context'
);
const {
  runActorHandlerWithDeferredJoins
} = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');
const payloadCodec = require('../../packages/framework/dist/runtime/messaging/payload-codec');
const {
  resolveLifecycleHandler
} = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');
const msgpack = require('../../packages/framework-codec-msgpack/dist/server/framework.cjs');

function customTextSerializer(prefix = 'custom:') {
  return {
    serialize(value) {
      return framework.ZLinkEncodedPayload.from(Buffer.from(`${prefix}${value}`));
    },
    deserialize(payload) {
      const text = Buffer.from(payload.data()).toString('utf8');
      return text.startsWith(prefix) ? text.slice(prefix.length) : text;
    }
  };
}

function actorJoinPayloadText(payload) {
  return Buffer.from(payload.payload).toString();
}

function encodedMessage(value) {
  return framework.ZLinkMessage.fromEncoded(zlink.Message.from(value));
}

function relocationSpotNodes(stableType, implementation, adapterType) {
  return new Map([['game', {
    actorFactoryRegistrations: {
      [stableType]: {
        implementation,
        options: {},
        relocation: { kind: 'snapshot', adapterType }
      }
    }
  }]]);
}

const { ZLinkRuntimeTaskErrorSink, ZLinkRuntimeTaskRunner } = require('../../packages/framework/dist/runtime/execution');
const actorTaskRunner = new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal);

function createActorManager(options = {}) {
  options.actorMeshNameProvider ??= () => 'play';
  return new framework.DefaultZLinkActorManager(options, actorTaskRunner);
}

for (const executionMode of [
  framework.ZLinkUserSpotExecutionMode.PerActor,
  framework.ZLinkUserSpotExecutionMode.SpotWide
]) {
  test(`Actor destroy closes admission and waits for accepted terminals before scope disposal (${executionMode})`, async () => {
    const {
      ZLinkSpotSerialExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-executor');
    const {
      ZLinkSpotSerialTurnExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
    const serial = new ZLinkSpotSerialExecutor(
      new ZLinkSpotSerialTurnExecutor(false),
      executionMode,
      'entry'
    );
    const events = [];
    const manager = createActorManager({
      actorFactories: new Map([['player', { create: (context) => ({ context }) }]]),
      terminateActorActivation: (actor, publishClosing, terminal) =>
        serial.terminateActor(actor.context.actorId, publishClosing, terminal)
    });
    const actor = await manager.getOrCreateActor('teardown', 'player');
    class Handler {
      dispose() {
        events.push('disposed');
      }
    }
    await resolveLifecycleHandler(actor, Handler);
    let release;
    const barrier = new Promise((resolve) => {
      release = resolve;
    });
    const active = serial.executeActor('teardown', async () => {
      await barrier;
      events.push('active-terminal');
    });
    const accepted = serial.executeActor('teardown', () => {
      events.push('accepted-terminal');
    });
    const destroy = destroyToTerminal(manager, {}, rid('entry'), actor);
    try {
      await new Promise((resolve) => setImmediate(resolve));
      assert.deepEqual(events, []);
      await assert.rejects(
        serial.executeActor('teardown', async () => {}),
        /closed/
      );
    } finally {
      release();
    }
    await Promise.all([active, accepted, destroy]);
    assert.deepEqual(events, ['active-terminal', 'accepted-terminal', 'disposed']);
  });

  test(`Actor self destroy drains accepted work and awaits asynchronous dependency disposal (${executionMode})`, async () => {
    const {
      ZLinkSpotSerialExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-executor');
    const {
      ZLinkSpotSerialTurnExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
    const {
      runWithLifecycleHandler
    } = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');
    const serial = new ZLinkSpotSerialExecutor(
      new ZLinkSpotSerialTurnExecutor(false),
      executionMode,
      'entry'
    );
    const manager = createActorManager({
      actorFactories: new Map([['player', { create: (context) => ({ context }) }]]),
      terminateActorActivation: (actor, publishClosing, terminal) =>
        serial.terminateActor(actor.context.actorId, publishClosing, terminal)
    });
    const actor = await manager.getOrCreateActor('self-teardown', 'player');
    const events = [];
    let entered;
    const disposing = new Promise((resolve) => {
      entered = resolve;
    });
    let finish;
    const disposal = new Promise((resolve) => {
      finish = resolve;
    });
    class Handler {
      async dispose() {
        events.push('disposing');
        entered();
        await disposal;
        events.push('disposed');
      }
    }
    const active = serial.executeActor(actor.context.actorId, () =>
      runWithLifecycleHandler(actor, Handler, undefined, async () => {
        await manager.destroyActor({}, rid('entry'), actor);
        events.push('active-terminal');
      })
    );
    const accepted = serial.executeActor(actor.context.actorId, () => {
      events.push('accepted-terminal');
    });
    await Promise.all([active, accepted, disposing]);
    let externalCompleted = false;
    const externalDestroy = destroyToTerminal(manager, {}, rid('entry'), actor).then(() => {
      externalCompleted = true;
    });
    try {
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(externalCompleted, false);
      assert.notEqual(manager.getState(actor.context.actorId), undefined);
      assert.deepEqual(events, ['active-terminal', 'accepted-terminal', 'disposing']);
    } finally {
      finish();
    }
    await disposal;
    await externalDestroy;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(manager.getState(actor.context.actorId), undefined);
    assert.equal(events.at(-1), 'disposed');
  });

  test(`Spot close drains Actor callbacks accepted before child serials retire (${executionMode})`, async () => {
    const {
      ZLinkSpotSerialExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-executor');
    const {
      ZLinkSpotSerialTurnExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
    const serial = new ZLinkSpotSerialExecutor(
      new ZLinkSpotSerialTurnExecutor(false),
      executionMode,
      'entry'
    );
    const events = [];
    const first = serial.executeActor('retiring', () => {
      events.push('first');
    });
    const second = serial.executeActor('retiring', () => {
      events.push('second');
    });
    const close = serial.closeChildren();
    await Promise.all([first, second, close]);
    assert.deepEqual(events, ['first', 'second']);
  });
}

function lifecycleContext(actorId, actorType = 'player', membershipEpoch = 1n) {
  return {
    actorId,
    [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
      return {
        actorRef: {
          nodeRid: zlink.RoutingId.from('node-a'),
          actorId,
          objectGeneration: 1n,
          meshName: 'play'
        },
        actorType,
        membershipEpoch
      };
    }
  };
}

function lifecycleActor(actorId, actorType = 'player', membershipEpoch = 1n) {
  return { context: lifecycleContext(actorId, actorType, membershipEpoch) };
}

async function submitDeferredActorJoin(actor, call, decodeReply = (reply) => reply.decode()) {
  const previous = actor.onJoinCompleted;
  const completionResult = new Promise((resolve, reject) => {
    actor.onJoinCompleted = async (completion) => {
      actor.onJoinCompleted = previous;
      try {
        await previous?.call(actor, completion);
        // Deferred Join completion 계약(`status`/`actor`/`reply`/`rejection`)을
        // 그대로 넘긴다. reply는 framework message라 값 비교용으로 decode한다.
        if (completion.status === 'accepted' || completion.status === 'rejected') {
          // reply는 계약상 선택 항목이라 없을 때 키 자체를 만들지 않는다.
          const decoded = completion.reply === undefined
            ? undefined
            : { reply: decodeReply(completion.reply) };
          resolve({ ...completion, ...decoded });
          return;
        }
        reject(new framework.ZLinkFrameworkException(
          completion.kind,
          'Deferred Actor Join failed.'
        ));
      } catch (error) {
        reject(error);
      }
    };
  });
  try {
    const settled = runActorHandlerWithDeferredJoins(() => call.defer());
    const [result] = await Promise.all([completionResult, settled]);
    return result;
  } finally {
    actor.onJoinCompleted = previous;
  }
}

test('actor lifecycle snapshots are immutable identity values with distinct epoch meanings', () => {
  const actor = lifecycleActor('alice', 'player', 7n);
  const join = framework.createActorJoinRequest(actor);
  const membership = framework.createActorMembership(actor);
  const coreMembership = framework.createActorMembership(
    actor,
    {
      nodeRid: zlink.RoutingId.from('node-b'),
      actorId: 'alice',
      objectGeneration: 4n,
      meshName: 'play'
    },
    11n
  );

  assert.equal(join.actor.actorId, 'alice');
  assert.equal(join.actorType, 'player');
  assert.equal(join.expectedMembershipEpoch, 7n);
  assert.equal(membership.membershipEpoch, 7n);
  assert.equal(String(coreMembership.actor.nodeRid), 'node-b');
  assert.equal(coreMembership.actor.objectGeneration, 4n);
  assert.equal(coreMembership.membershipEpoch, 11n);
  assert.equal(Object.isFrozen(join), true);
  assert.equal(Object.isFrozen(join.actor), true);
  assert.equal(Object.isFrozen(membership), true);
  assert.equal(Object.isFrozen(membership.actor), true);
  assert.throws(
    () => framework.createActorMembership({ actorId: 'invalid' }),
    framework.ZLinkConfigurationException
  );
});

test('ZLinkActorManager create find and getOrCreate follow dotnet actor semantics', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.context = context;
    }
    configure() {
      events.push(`configure:${this.context.actorId}`);
    }
  }
  class PlayerFactory {
    async create(context, signal) {
      const { actorId } = context;
      assert.equal(signal, creation.signal);
      events.push(`create:${actorId}`);
      return new PlayerActor(actorId, context);
    }
  }

  const creation = new AbortController();
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]])
  });

  const actor = await manager.getOrCreateActor('alice', 'player', creation.signal);
  assert.equal(actor.context.actorId, 'alice');
  assert.equal(actor.context.spotId, undefined);
  assert.equal(await manager.findActor('alice'), actor);
  assert.equal(await manager.getOrCreateActor('alice', 'player'), actor);
  assert.deepEqual(events, ['create:alice', 'configure:alice']);
});

test('source retirement detaches before handler disposal and releases the ActorId after disposal failure', async () => {
  class PlayerActor {
    constructor(context) {
      this.context = context;
    }
  }
  class PlayerFactory {
    async create(context) {
      return new PlayerActor(context);
    }
  }

  let startCleanup;
  const cleanupStarted = new Promise((resolve) => { startCleanup = resolve; });
  let releaseCleanup;
  const cleanupReleased = new Promise((resolve) => { releaseCleanup = resolve; });
  class BlockingHandler {
    dispose() {
      startCleanup();
      return cleanupReleased;
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]])
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  await resolveLifecycleHandler(actor, BlockingHandler, {
    create: (type) => new type()
  });

  let completed = false;
  const completion = manager.completeRelocationSource(manager.getState('alice')).then(() => { completed = true; });
  try {
    await cleanupStarted;
    assert.equal(manager.getState('alice'), undefined);
    assert.equal(completed, false);
  } finally {
    releaseCleanup();
    await completion;
  }
  assert.equal(manager.getState('alice'), undefined);

  let disposeCalls = 0;
  class FailingHandler {
    dispose() {
      disposeCalls++;
      throw new Error('handler cleanup failed');
    }
  }
  const sourceRef = { nodeRid: rid('source'), actorId: 'bob', generation: 9n, meshName: 'play' };
  const failedActor = await manager.getOrCreateWithNativeRef('bob', 'player', sourceRef);
  assert.equal(failedActor.context.objectGeneration, 9n);
  await resolveLifecycleHandler(failedActor, FailingHandler, {
    create: (type) => new type()
  });

  await assert.rejects(
    () => manager.completeCoreRelocationSource('bob'),
    /handler cleanup failed/
  );
  assert.equal(manager.getState('bob'), undefined);
  await manager.completeCoreRelocationSource('bob');
  assert.equal(manager.getState('bob'), undefined);
  assert.equal(disposeCalls, 1);
  const restored = await manager.getOrCreateWithNativeRef('bob', 'player', sourceRef);
  assert.notStrictEqual(restored, failedActor);
  assert.equal(restored.context.objectGeneration, 9n);
  assert.strictEqual(await manager.getOrCreateActor('bob', 'player'), restored);
});

test('source retirement continues application cleanup after native discard fails', async () => {
  const nativeFailure = new Error('native discard failed');
  const disposeFailure = new Error('handler dispose failed');
  let nativeCalls = 0;
  let disposeCalls = 0;
  class PlayerFactory {
    async create(context) { return { context }; }
  }
  class FailingHandler {
    dispose() { disposeCalls++; throw disposeFailure; }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: {
      discardRelocatedActor() { nativeCalls++; throw nativeFailure; }
    }
  });
  const sourceRef = { nodeRid: rid('source'), actorId: 'native-failure', generation: 9n, meshName: 'play' };
  const actor = await manager.getOrCreateWithNativeRef('native-failure', 'player', sourceRef);
  await resolveLifecycleHandler(actor, FailingHandler, { create: (type) => new type() });
  const source = manager.getState('native-failure');
  await assert.rejects(manager.completeRelocationSource(source), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.deepEqual(error.errors, [nativeFailure, disposeFailure]);
    return true;
  });
  assert.equal(manager.getState('native-failure'), undefined);
  assert.equal(nativeCalls, 1);
  assert.equal(disposeCalls, 1);
  const restored = await manager.getOrCreateWithNativeRef('native-failure', 'player', sourceRef);
  assert.notStrictEqual(restored, actor);
  assert.equal(restored.context.objectGeneration, 9n);
});

test('actor transfer registry uses custom state adapters and defaults missing adapters to empty state', async () => {
  const events = [];
  class TransferActor {
    constructor(actorId, value, context) {
      this.value = value;
      this.context = context ?? { actorId };
    }
  }
  class TransferAdapter {
    async capture(actor) {
      events.push(`out:${actor.context.actorId}:${actor.value}`);
      return Buffer.from(JSON.stringify({ value: actor.value }));
    }
    async restore(actor, payload) {
      const value = JSON.parse(Buffer.from(payload).toString('utf8')).value;
      events.push(`in:${actor.context.actorId}:${value}`);
      actor.value = value;
    }
  }
  const registry = new framework.ZLinkActorTransferRegistry(
    relocationSpotNodes('transfer', TransferActor, TransferAdapter)
  );
  const source = new TransferActor('alice', 41, { actorId: 'alice' });
  const transferred = await registry.transferOut(source, 'transfer');
  assert.equal(transferred.adapterKey, 'transfer');
  const restored = new TransferActor('alice', 0, { actorId: 'alice' });
  await registry.restore(
    transferred.adapterKey,
    restored,
    transferred.state
  );
  assert.equal(restored.value, 41);

  class StatelessActor {}
  const empty = await registry.transferOut(Object.assign(new StatelessActor(), {
    actorId: 'stateless',
    context: {}
  }), 'stateless');
  assert.equal(empty.adapterKey, undefined);
  assert.equal(empty.state.toEncodedPayload().data().length, 0);
  assert.deepEqual(events, ['out:alice:41', 'in:alice:41']);
});

test('public Actor destroy reports its route cleanup failure once', async (t) => {
  const events = [];
  const changes = [];
  class Actor {
    constructor(context) {
      this.context = context;
    }
  }
  class Factory {
    create(context) {
      return new Actor(context);
    }
  }
  class Handler {
    handle() {}
    dispose() {
      events.push('handler');
    }
  }
  const node = createMockSpotNode({
    createActor(actorId) {
      return { nodeRid: rid('node-a'), actorId, generation: 1n };
    },
    destroyActor() {
      events.push('native');
      return { high: 0n, low: 1n };
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['scope-actor', Factory]]),
    metrics: {
      change(name, value) {
        changes.push([name, value]);
      }
    },
    nativeActorNode: node,
    nativeActorCompletionTableProvider: () => ({
      async submit(operation) {
        operation();
        return {
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          operationKind: OperationKind.ActorDestroy,
          kindData: null,
          parts: []
        };
      }
    }),
    actorDestroyedCleanup() {
      events.push('route');
      throw new Error('node-scope route failure');
    }
  });
  const actor = await manager.getOrCreateActor('node-scope-terminal', 'scope-actor');
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry: new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'ScopeTerminal',
      actorType: Actor,
      handlerType: Handler
    }),
    spot: {}
  });
  await dispatcher.dispatchSend(actor, 'ScopeTerminal', {});
  const reference = await manager.find('node-scope-terminal');
  const failures = [];
  const failed = new Promise((resolve) => {
    t.after(
      actorTaskRunner.errorSink.onRuntimeTaskException(({ taskName, error }) => {
        if (error.message !== 'node-scope route failure') return;
        failures.push(taskName);
        resolve();
      })
    );
  });
  assert.equal(await manager.destroy(reference), true);
  await failed;
  assert.equal(await manager.find('node-scope-terminal'), undefined);
  assert.equal(await manager.destroy(reference), true);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(failures, ['Actor terminal cleanup']);
  assert.deepEqual(events, ['native', 'route', 'handler']);
  const {
    METRIC_NAMES
  } = require('../../packages/framework/dist/runtime/diagnostics/runtime-metrics');
  assert.equal(
    changes.filter(([name, value]) => name === METRIC_NAMES.ActorCount && value === -1).length,
    0
  );
});

test('transferred actor materialization creates a fresh actor before restoring state', async () => {
  const lifecycle = [];
  class TransferActor {
    constructor(actorId, value) {
      this.actorId = actorId;
      this.value = value;
    }
  }
  class TransferAdapter {
    async capture(actor) {
      return Buffer.from(JSON.stringify({ value: actor.value }));
    }
    async restore(actor, payload) {
      actor.value = JSON.parse(Buffer.from(payload).toString('utf8')).value;
    }
  }
  class TransferFactory {
    create(context) {
      const { actorId } = context;
      lifecycle.push('factory');
      return new TransferActor(actorId, 0, context);
    }
  }
  const node = createMockSpotNode({
    actorLookup() { return undefined; },
    createActor(actorId) {
      return { nodeRid: 'target-node', actorId, generation: 2n };
    },
    destroyActor(actorRef) {
      lifecycle.push(`destroy:${actorRef.actorId}:${actorRef.generation}`);
      return { high: 0n, low: 1n };
    }
  });
  const registry = new framework.ZLinkActorTransferRegistry(
    relocationSpotNodes('transfer', TransferActor, TransferAdapter)
  );
  const manager = createActorManager({
    actorFactories: new Map([['transfer', TransferFactory]]),
    nativeActorNode: node,
    nativeActorCompletionTableProvider: () => ({
      async submit(operation) {
        operation();
        return {
          terminalResult: 0,
          failureCode: 0,
          operationKind: 6,
          kindData: null,
          parts: []
        };
      }
    }),
    actorTransferRegistry: registry,
    async actorCreatedNotifier() {
      lifecycle.push('onCreateActor');
    },
    actorDestroyedCleanup(actorId) {
      lifecycle.push(`cleanup:${actorId}`);
    }
  });
  const result = await manager.materializeTransferredActor(
    'alice',
    'transfer',
    'transfer',
    framework.ZLinkMessage.fromEncoded(
      framework.ZLinkEncodedPayload.from(
        Buffer.from(JSON.stringify({ value: 77 }))
      )
    )
  );
  const scopeEvents = [];
  class TransferHandler {
    handle() {
      scopeEvents.push('handled');
    }
    dispose() {
      scopeEvents.push('disposed');
    }
  }
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry: new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'TransferScope',
      actorType: TransferActor,
      handlerType: TransferHandler
    }),
    spot: {}
  });
  await dispatcher.dispatchSend(result.actor, 'TransferScope', {});
  assert.equal(result.actor.value, 77);
  assert.equal(result.actor.context, manager.getState('alice').actor.context);
  assert.equal(String(result.actorRef.nodeRid), 'target-node');
  assert.deepEqual(lifecycle, ['factory']);

  manager.getState('alice').installBoundSessionBinding({
    routerChannelId: 'session-route',
    targetNodeRid: 'session-a',
    spotId: 'session-entry',
    sessionNodeRid: 'session-a',
    sessionRid: 'session-alice',
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 1n
  });
  await manager.rollbackTransferredActor(result.actor);
  assert.deepEqual(scopeEvents, ['handled', 'disposed']);
  assert.equal(manager.getState('alice'), undefined);
  assert.deepEqual(lifecycle, ['factory', 'destroy:alice:2', 'cleanup:alice']);
});

test('Entry relocation staging preserves absent joined Spot membership', async () => {
  class PlayerActor {
    constructor(context) { this.context = context; }
  }
  const node = createMockSpotNode({
    restoreActorAuthority(actorId, _type, generation, _owner, spotId) {
      assert.equal(spotId, undefined);
      return { nodeRid: 'target-node', actorId, generation };
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', { create: ( context ) => new PlayerActor(context) }]]),
    nativeActorNode: node
  });
  try {
    const actor = await manager.prepareRelocationActor('entry-actor', 'player', 7n, 11n, undefined, 13n, 3n);
    assert.equal(actor.context.spotId, undefined);
    assert.equal(manager.getState('entry-actor').spotId, undefined);
  } finally {
    await manager.abortRelocationActor('entry-actor');
  }
});

test('public Find uses the current Ready authority instead of a staged local ActorRef', async () => {
  const current = {
    actorId: 'staged-find', nodeRid: rid('current-owner'), objectGeneration: 7n, meshName: 'play'
  };
  const manager = createActorManager({
    actorFactories: new Map([['player', { create: (context) => ({ context }) }]]),
    nativeActorNode: createMockSpotNode({
      restoreActorAuthority(actorId, _type, generation) {
        return { nodeRid: rid('staged-target'), actorId, generation };
      }
    }),
    actorRefResolver: {
      async resolveActorRef(actorId) {
        assert.equal(actorId, current.actorId);
        return current;
      }
    }
  });
  await manager.prepareRelocationActor(current.actorId, 'player', 7n, 11n, undefined, 0n, 0n);
  try {
    assert.strictEqual(await manager.find(current.actorId), current);
    assert.equal(await manager.findActor(current.actorId), undefined);
  } finally {
    await manager.abortRelocationActor(current.actorId);
  }
});

test('relocation Actor materialization bypasses the new-Actor Entry Spot callback', async () => {
  const events = [];
  class RelocatedActor {
    constructor(context) {
      this.context = context;
    }
  }
  class RelocatedFactory {
    create(context) {
      events.push(`factory:${context.actorId}`);
      return new RelocatedActor(context);
    }
  }
  const node = createMockSpotNode({
    restoreActorAuthority(actorId, _stableType, generation) {
      events.push(`native:${actorId}:${generation}`);
      return { nodeRid: 'target-node', actorId, generation };
    },
    discardRelocatedActor(actor) {
      events.push(`discard:${actor.actorId}`);
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['relocated', RelocatedFactory]]),
    nativeActorNode: node,
    async actorCreatedNotifier() {
      events.push('onCreateActor');
      throw new Error('relocation must not invoke the new-Actor callback');
    }
  });

  const actor = await manager.prepareRelocationActor(
    'relocated-actor',
    'relocated',
    7n,
    11n,
    'user-spot',
    5n,
    3n
  );

  assert.equal(actor.context.actorId, 'relocated-actor');
  assert.equal(manager.getState('relocated-actor').spotId, 'user-spot');
  assert.deepEqual(events, [
    'native:relocated-actor:7',
    'factory:relocated-actor'
  ]);
  await manager.abortRelocationActor('relocated-actor');
  assert.deepEqual(events, [
    'native:relocated-actor:7',
    'factory:relocated-actor',
    'discard:relocated-actor'
  ]);
});

test('transferred actor rollback reports native destroy failure once and retains its dispatch-disabled tombstone', async () => {
  class TransferActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class TransferFactory {
    create(context) {
      const { actorId } = context;
      return new TransferActor(actorId, context);
    }
  }
  let destroyAttempts = 0;
  let cleanupCount = 0;
  const manager = createActorManager({
    actorFactories: new Map([['transfer', TransferFactory]]),
    nativeActorNode: createMockSpotNode({
      createActor(actorId) {
        return { nodeRid: 'target-node', actorId, generation: 2n };
      },
      destroyActor() {
        destroyAttempts += 1;
        if (destroyAttempts === 1) throw new Error('temporary native destroy failure');
        return { high: 0n, low: BigInt(destroyAttempts) };
      }
    }),
    nativeActorCompletionTableProvider: () => ({
      async submit(operation) {
        operation();
        return {
          terminalResult: 0,
          failureCode: 0,
          operationKind: 6,
          kindData: null,
          parts: []
        };
      }
    }),
    actorDestroyedCleanup() {
      cleanupCount += 1;
    }
  });
  const { actor } = await manager.materializeTransferredActor(
    'rollback-retry',
    'transfer',
    undefined,
    framework.ZLinkMessage.fromEncoded(framework.ZLinkEncodedPayload.from(Buffer.alloc(0)))
  );

  await assert.rejects(() => manager.rollbackTransferredActor(actor), /temporary native destroy failure/);
  assert.equal(manager.getState('rollback-retry').isMoving, true);
  assert.equal(cleanupCount, 0);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(destroyAttempts, 1);
  assert.equal(manager.getState('rollback-retry').isMoving, true);
  assert.equal(cleanupCount, 0);
});

for (const trace of ['absent', 'disabled']) {
  test(`rollback cleanup failure reaches its caller with message flow ${trace}`, async () => {
    const failure = new Error('rollback cleanup failed');
    let releases = 0;
    class Actor { constructor(context) { this.context = context; } }
    class Factory { create(context) { return new Actor(context); } }
    class Handler { dispose() { releases += 1; throw failure; } }
    const manager = createActorManager({
      actorFactories: new Map([['rollback-owner', Factory]]),
      joinCoordinator: trace === 'absent' ? undefined : { messageFlow: () => ({ begin: () => undefined }) },
      nativeActorNode: createMockSpotNode({
        createActor(actorId) { return { nodeRid: rid('node-a'), actorId, generation: 1n }; },
        destroyActor() { return { high: 0n, low: 1n }; }
      }),
      nativeActorCompletionTableProvider: () => ({
        async submit(operation) {
          operation();
          return { terminalResult: RequestResult.Ok, failureCode: 0, operationKind: OperationKind.ActorDestroy, kindData: null, parts: [] };
        }
      })
    });
    const { actor } = await manager.materializeTransferredActor(
      'rollback-owner', 'rollback-owner', undefined,
      framework.ZLinkMessage.fromEncoded(framework.ZLinkEncodedPayload.from(Buffer.alloc(0)))
    );
    await resolveLifecycleHandler(actor, Handler);
    await assert.rejects(manager.rollbackTransferredActor(actor), ( error ) => error === failure);
    assert.equal(releases, 1);
  });
}
test('concurrent transferred rollbacks share the existing Actor terminal completion', async () => {
  let disposed = 0;
  let release;
  let entered;
  const started = new Promise((resolve) => {
    entered = resolve;
  });
  const pending = new Promise((resolve) => {
    release = resolve;
  });
  const changes = [];
  class Actor {
    constructor(context) {
      this.context = context;
    }
  }
  class Factory {
    create(context) {
      return new Actor(context);
    }
  }
  class Handler {
    handle() {}
    async dispose() {
      disposed += 1;
      entered();
      await pending;
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['scope-concurrent', Factory]]),
    metrics: {
      change(name, value) {
        changes.push([name, value]);
      }
    },
    nativeActorNode: createMockSpotNode({
      createActor(actorId) {
        return { nodeRid: rid('node-a'), actorId, generation: 1n };
      },
      destroyActor() {
        return { high: 0n, low: 1n };
      }
    }),
    nativeActorCompletionTableProvider: () => ({
      async submit(operation) {
        operation();
        return {
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          operationKind: OperationKind.ActorDestroy,
          kindData: null,
          parts: []
        };
      }
    })
  });
  const { actor } = await manager.materializeTransferredActor(
    'scope-concurrent',
    'scope-concurrent',
    undefined,
    framework.ZLinkMessage.fromEncoded(framework.ZLinkEncodedPayload.from(Buffer.alloc(0)))
  );
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry: new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'ScopeConcurrent',
      actorType: Actor,
      handlerType: Handler
    }),
    spot: {}
  });
  await dispatcher.dispatchSend(actor, 'ScopeConcurrent', {});
  const first = manager.rollbackTransferredActor(actor);
  await started;
  const second = manager.rollbackTransferredActor(actor);
  release();
  await Promise.all([first, second]);
  assert.equal(disposed, 1);
  const {
    METRIC_NAMES
  } = require('../../packages/framework/dist/runtime/diagnostics/runtime-metrics');
  assert.equal(
    changes.filter(([name, value]) => name === METRIC_NAMES.ActorCount && value === -1).length,
    1
  );
  assert.equal(await manager.find('scope-concurrent'), undefined);
});

test('ZLinkActorManager create notifies Entry Spot after native actor creation', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.context = context;
    }
    configure() {
      events.push(`configure:${this.context.actorId}`);
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      events.push(`create:${actorId}`);
      return new PlayerActor(actorId, context);
    }
  }
  const node = createMockSpotNode({
    createActor(actorId) {
      events.push(`createNative:${actorId}`);
      return { nodeRid: 'node-a', actorId, generation: 1n };
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: node,
    async actorCreatedNotifier(nodeRid, actor) {
      events.push(`entryCreate:${nodeRid}:${actor.context.actorId}`);
    }
  });

  const actor = await manager.getOrCreateActor('alice', 'player');
  assert.equal(await manager.getOrCreateActor('alice', 'player'), actor);
  assert.deepEqual(await manager.find('alice'), {
    nodeRid: 'node-a',
    actorId: 'alice',
    objectGeneration: 1n,
    meshName: 'play'
  });
  assert.equal('actorRef' in actor.context, false);

  assert.deepEqual(events, [
    'create:alice',
    'createNative:alice',
    'entryCreate:node-a:alice',
    'configure:alice'
  ]);
});

test('ZLinkActorManager claims location before activation and releases on destroy', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const nodeA = await locationLifecycleNode(store, 'owner-a', 'node-a');
  const nodeB = await locationLifecycleNode(store, 'owner-b', 'node-b');
  let activatedA = 0;
  let activatedB = 0;

  class PlayerFactory {
    async create(context) {
      const { actorId } = context;
      activatedA++;
      const row = await store.resolveActor({ meshName: 'play', actorId });
      assert.equal(row.ownerId, 'owner-a');
      return { actorId, context };
    }
  }
  class LosingFactory {
    create(context) {
      const { actorId } = context;
      activatedB++;
      return { actorId, context };
    }
  }

  const nativeNodeA = createMockSpotNode({
    routingId: rid('node-a'),
    createActor(actorId) {
      return { nodeRid: rid('node-a'), actorId, generation: 7n };
    },
    async destroyActor() {}
  });
  const nativeNodeB = createMockSpotNode({
    routingId: rid('node-b'),
    createActor(actorId) {
      return { nodeRid: rid('node-b'), actorId, generation: 1n };
    }
  });
  const managerA = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: nativeNodeA,
    locationLifecycle: nodeA.lifecycle
  });
  const managerB = createActorManager({
    actorFactories: new Map([['player', LosingFactory]]),
    nativeActorNode: nativeNodeB,
    locationLifecycle: nodeB.lifecycle
  });

  await managerA.create('alice', 'player').inMesh('play').submit();
  const row = await store.resolveActor({ meshName: 'play', actorId: 'alice' });
  assert.equal(row.ownerId, 'owner-a');
  assert.equal(String(row.ownerNodeRid), 'node-a');
  assert.equal(String(row.actorRef.nodeRid), 'node-a');
  assert.equal(row.actorRef.actorId, 'alice');
  assert.equal(row.actorRef.objectGeneration, 7n);
  assert.ok(managerA.getState('alice').locationGeneration > 0n);

  await assert.rejects(
    () => managerB.create('alice', 'player').inMesh('play').submit(),
    /location claim conflict/
  );
  assert.equal(activatedA, 1);
  assert.equal(activatedB, 0);

  await destroyToTerminal(
    managerA,
    nativeNodeA,
    rid('node-a'),
    managerA.getState('alice').actor
  );
  assert.equal(await store.resolveActor({ meshName: 'play', actorId: 'alice' }), undefined);
});

test('remote actor takeover fences a stale source release by location generation', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const source = await locationLifecycleNode(store, 'owner-source', 'node-source');
  const target = await locationLifecycleNode(store, 'owner-target', 'node-target');

  await liveUserSpotAuthority(store, 'play', 'room-target', 9n);

  const sourceClaim = await source.lifecycle.claimActor('player', 'alice', rid('node-source'));
  assert.equal(sourceClaim.status, framework.ZLinkActorClaimStatus.Claimed);
  await source.lifecycle.setActorRef('player', 'alice', {
    nodeRid: rid('node-source'),
    actorId: 'alice',
    generation: 4n
  });
  const takeover = await target.lifecycle.takeoverActorJoinedSpot(
    'player',
    'alice',
    { nodeRid: rid('node-target'), actorId: 'alice', generation: 5n },
    'play',
    rid('room-target'),
    9n,
    12n,
    4n
  );
  assert.equal(takeover.status, framework.ZLinkActorClaimStatus.Claimed);
  const targetRow = await store.resolveActor({ meshName: 'play', actorId: 'alice' });
  assert.equal(targetRow.ownerId, 'owner-target');
  assert.equal(targetRow.spotKind, framework.ZLinkSpotKind.User);
  assert.equal(String(targetRow.spotId), 'room-target');
  assert.equal(takeover.generation > sourceClaim.generation, true);

  await source.lifecycle.releaseActor('player', 'alice');
  const afterStaleRelease = await store.resolveActor({ meshName: 'play', actorId: 'alice' });
  assert.equal(afterStaleRelease.ownerId, 'owner-target');
  assert.deepEqual(afterStaleRelease, targetRow);
  assert.equal(String(afterStaleRelease.actorRef.nodeRid), 'node-target');
});

test('remote actor takeover preserves moving source state until the commit reply installs the target ref', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const source = await locationLifecycleNode(store, 'owner-source', 'node-source');
  const target = await locationLifecycleNode(store, 'owner-target', 'node-target');
  class PlayerActor {
    constructor(context) {
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      return new PlayerActor(context);
    }
  }
  await liveUserSpotAuthority(store, 'play', 'room-target', 9n);

  let destroyedCleanup = 0;
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: createMockSpotNode({
      routingId: rid('node-source'),
      createActor(actorId) {
        return { nodeRid: rid('node-source'), actorId, generation: 1n };
      }
    }),
    locationLifecycle: source.lifecycle,
    actorDestroyedCleanup() {
      destroyedCleanup += 1;
    }
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const state = manager.getState('alice');
  state.beginMove();

  const takeover = await target.lifecycle.takeoverActorJoinedSpot(
    'player',
    'alice',
    { nodeRid: rid('node-target'), actorId: 'alice', generation: 2n },
    'play',
    rid('room-target'),
    9n,
    12n,
    4n
  );
  await Promise.resolve();

  assert.equal(takeover.status, framework.ZLinkActorClaimStatus.Claimed);
  assert.equal(manager.getState('alice').actor, actor);
  assert.equal(destroyedCleanup, 0);
});

test('remote actor takeover cleans up a steady source once', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository(() => new Date(Date.UTC(2026, 6, 3)));
  const source = await locationLifecycleNode(store, 'owner-source', 'node-source');
  const target = await locationLifecycleNode(store, 'owner-target', 'node-target');
  await liveUserSpotAuthority(store, 'play', 'room-target', 9n);

  let destroyedCleanup = 0;
  const manager = createActorManager({
    actorFactories: new Map([['player', { create: (context) => ({ context }) }]]),
    nativeActorNode: createMockSpotNode({
      routingId: rid('node-source'),
      createActor(actorId) {
        return { nodeRid: rid('node-source'), actorId, generation: 1n };
      }
    }),
    locationLifecycle: source.lifecycle,
    actorDestroyedCleanup() {
      destroyedCleanup += 1;
    }
  });
  await manager.getOrCreateActor('alice', 'player');
  assert.equal(manager.getState('alice').isSteadyReady, true);
  const original = await store.resolveActor({ meshName: 'play', actorId: 'alice' });

  const takeover = await target.lifecycle.takeoverActorJoinedSpot(
    'player',
    'alice',
    { nodeRid: rid('node-target'), actorId: 'alice', generation: 2n },
    'play',
    rid('room-target'),
    9n,
    12n,
    4n
  );
  assert.equal(takeover.status, framework.ZLinkActorClaimStatus.Claimed);
  await assert.rejects(
    source.lifecycle.setActorRef('player', 'alice', original.actorRef),
    /Actor location renewal/
  );
  assert.equal(manager.getState('alice'), undefined);
  assert.equal(destroyedCleanup, 1);
});

test('ZLinkActorManager rolls location claim back when activation fails', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const node = await locationLifecycleNode(store, 'owner-a', 'node-a');

  class FailingFactory {
    create() {
      throw new Error('actor factory failed');
    }
  }

  const manager = createActorManager({
    actorFactories: new Map([['player', FailingFactory]]),
    nativeActorNode: createMockSpotNode({ routingId: rid('node-a') }),
    locationLifecycle: node.lifecycle
  });

  await assert.rejects(
    () => manager.create('alice', 'player').inMesh('play').submit(),
    /actor factory failed/
  );
  assert.equal(await store.resolveActor({ meshName: 'play', actorId: 'alice' }), undefined);
  assert.equal(await manager.find('alice'), undefined);
});

test('ZLinkActorManager resolves native actor node lazily at actor creation', async () => {
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  let node;
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNodeProvider: () => node
  });
  node = createMockSpotNode({
    createActor(actorId) {
      return { nodeRid: 'node-lazy', actorId, generation: 3n };
    }
  });

  const actor = await manager.getOrCreateActor('lazy', 'player');

  assert.deepEqual(await manager.find('lazy'), {
    nodeRid: 'node-lazy',
    actorId: 'lazy',
    objectGeneration: 3n,
    meshName: 'play'
  });
  assert.equal('actorRef' in actor.context, false);
});

test('ZLinkActorManager clears failed create state when Entry Spot create callback fails', async () => {
  const events = [];
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      events.push(`create:${actorId}`);
      return { actorId, context };
    }
  }
  const node = createMockSpotNode({
    createActor(actorId) {
      events.push(`createNative:${actorId}`);
      return { nodeRid: 'node-a', actorId, generation: BigInt(events.length) };
    }
  });
  let failCreateCallback = true;
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: node,
    async actorCreatedNotifier(_nodeRid, actor) {
      events.push(`entryCreate:${actor.actorId}`);
      if (failCreateCallback) {
        throw new Error('entry create failed');
      }
    }
  });

  await assert.rejects(
    () => manager.create('alice', 'player').inMesh('play').submit(),
    /creation failed/
  );
  assert.equal(await manager.find('alice'), undefined);

  failCreateCallback = false;
  const actor = await manager.getOrCreateActor('alice', 'player');

  assert.equal(actor.actorId, 'alice');
  assert.deepEqual(events, [
    'create:alice',
    'createNative:alice',
    'entryCreate:alice',
    'create:alice',
    'createNative:alice',
    'entryCreate:alice'
  ]);
});

test('ZLinkActorManager wires actor context boundSession through runtime factory', async () => {
  const sent = [];
  const boundSession = {
    send(message) {
      return {
        metadata() { return this; },
        packetName() { return this; },
        compress() { return this; },
        async submit() {
          sent.push(message);
        }
      };
    },
    async disconnect() {
      sent.push('disconnect');
    }
  };
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    boundSessionFactory(actorId) {
      assert.equal(actorId, 'alice');
      return boundSession;
    }
  });

  const actor = await manager.getOrCreateActor('alice', 'player');
  assert.equal(actor.context.boundSession, boundSession);

  actor.context.boundSession.send({ ready: true }).submit();
  await actor.context.boundSession.disconnect();

  assert.deepEqual(sent, [{ ready: true }, 'disconnect']);
});

test('ZLinkActorContext exposes RouteMesh membership without Spot-owned operations', async () => {
  const events = [];
  class PlayerFactory {
    create(context) {
      return { context };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    actorMeshNameProvider(actorType) {
      events.push(`mesh:${actorType}`);
      return 'play-mesh';
    }
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  manager.getState('alice').setJoinedSpot('room-1');

  assert.equal(actor.context.meshName, 'play-mesh');
  assert.equal(actor.context.spotId, 'room-1');
  assert.equal(actor.context.leaveSpot, undefined);
  assert.equal(actor.context.handlers, undefined);
  assert.deepEqual(events, ['mesh:player']);
});

test('Spot registry owns actor packet dispatch without Actor Context handlers', async () => {
  class ActorPingHandler {
    async handle(spot, actor, context, request) {
      return `${spot.name}:${actor.context.actorId}:${context.packetName}:${request.value}`;
    }
  }
  framework.ZLinkSpotActorRequest('ActorPingReq')(
    ActorPingHandler.prototype,
    'handle',
    Object.getOwnPropertyDescriptor(ActorPingHandler.prototype, 'handle')
  );
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]])
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime();
  registry.addHandler(ActorPingHandler);
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry,
    spot: { name: 'game' }
  });

  const reply = await dispatcher.dispatchRequest(
    actor,
    'ActorPingReq',
    { value: 'ready' }
  );

  assert.equal(actor.context.handlers, undefined);
  assert.equal(reply, 'game:alice:ActorPingReq:ready');
});

test('bound session disconnect does not destroy actor manager state or native actor', async () => {
  const events = [];
  const boundSession = {
    send() {
      throw new Error('not used');
    },
    async disconnect() {
      events.push('disconnectSession');
    }
  };
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const node = createMockSpotNode({
    createActor(actorId) {
      events.push(`createNative:${actorId}`);
      return { nodeRid: 'node-a', actorId, generation: 1n };
    },
    async destroyActor(actorRef) {
      events.push(`destroyNative:${actorRef.actorId}`);
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: node,
    boundSessionFactory(actorId) {
      assert.equal(actorId, 'alice');
      return boundSession;
    }
  });

  const actor = await manager.getOrCreateActor('alice', 'player');

  await actor.context.boundSession.disconnect();

  assert.equal(await manager.findActor('alice'), actor);
  assert.equal(manager.getState('alice').nativeActorRef.actorId, 'alice');
  assert.deepEqual(events, ['createNative:alice', 'disconnectSession']);
});

test('unbound actor context boundSession fails retriably until a session is bound', async () => {
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return { actorId, context };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]])
  });
  const actor = await manager.getOrCreateActor('alice', 'player');

  // Spec 04-actor-model 8.1: the failure surfaces at the call's terminal, so
  // building the call succeeds and submit() rejects.
  await assert.rejects(
    () => actor.context.boundSession.send({ ready: true }).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
      && !('isRetriable' in error)
  );
  await assert.rejects(
    () => actor.context.boundSession.disconnect(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
      && !('isRetriable' in error)
  );
});

test('ZLinkActorManager rejects duplicate create and actor type mismatch', async () => {
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  class SpectatorFactory extends PlayerFactory {}
  const manager = createActorManager({
    nativeActorNode: createMockSpotNode({}),
    actorFactories: new Map([
      ['player', PlayerFactory],
      ['spectator', SpectatorFactory]
    ])
  });

  await manager.create('alice', 'player').inMesh('play').submit();
  await assert.rejects(
    () => manager.create('alice', 'player').inMesh('play').submit(),
    (error) =>
      error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.AlreadyExists
  );
  await assert.rejects(
    () => manager.getOrCreate('alice', 'spectator').inMesh('play').submit(),
    (error) =>
      error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.TypeMismatch
  );
});

test('concurrent getOrCreate loser returns Existing after the winning creation commits', async () => {
  let releaseCreate;
  const release = new Promise((resolve) => {
    releaseCreate = resolve;
  });
  let createCount = 0;
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    async create(context) {
      const { actorId } = context;
      createCount += 1;
      await release;
      return new PlayerActor(actorId, context);
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]])
  });

  const first = manager.getOrCreateActorResult('alice', 'player');
  const second = manager.getOrCreateActorResult('alice', 'player');
  releaseCreate();
  const [firstResult, secondResult] = await Promise.all([first, second]);

  assert.equal(firstResult.status, 'created');
  assert.equal(secondResult.status, 'existing');
  assert.equal(firstResult.actor, secondResult.actor);
  assert.equal(createCount, 1);
});

test('distinct concurrent getOrCreate callers retry after the winning creation is rejected', async () => {
  const events = [];
  let releaseFirst;
  let firstCallbackStarted;
  const firstStarted = new Promise((resolve) => {
    firstCallbackStarted = resolve;
  });
  const firstGate = new Promise((resolve) => {
    releaseFirst = resolve;
  });
  let callbackCount = 0;
  let activeCallbacks = 0;
  let maximumActiveCallbacks = 0;
  let nativeGeneration = 0n;
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      events.push(`factory:${actorId}`);
      return { actorId, context };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: createMockSpotNode({
      createActor(actorId) {
        nativeGeneration += 1n;
        events.push(`native-create:${nativeGeneration}`);
        return { nodeRid: rid('node-a'), actorId, generation: nativeGeneration };
      },
      async destroyActor(actorRef) {
        events.push(`native-discard:${actorRef.generation}`);
      }
    }),
    async actorCreatedNotifier(_nodeRid, actor, request) {
      callbackCount += 1;
      activeCallbacks += 1;
      maximumActiveCallbacks = Math.max(maximumActiveCallbacks, activeCallbacks);
      const requestValue = request.decode().request;
      events.push(`callback:${callbackCount}:${requestValue}`);
      try {
        if (callbackCount === 1) {
          firstCallbackStarted();
          assert.equal(await manager.findActor(actor.actorId), undefined);
          await firstGate;
          return { accepted: false, reply: { reason: 'first-rejected' } };
        }
        return { accepted: true, reply: { acceptedRequest: requestValue } };
      } finally {
        activeCallbacks -= 1;
      }
    }
  });

  const first = manager.getOrCreateActorResult('alice', 'player', { request: 'first' });
  await firstStarted;
  const second = manager.getOrCreateActorResult('alice', 'player', { request: 'second' });
  releaseFirst();

  const firstResult = await first;
  const secondResult = await second;
  assert.deepEqual(firstResult, {
    status: 'rejected',
    reply: { reason: 'first-rejected' }
  });
  assert.equal(secondResult.status, 'created');
  assert.deepEqual(secondResult.reply, { acceptedRequest: 'second' });
  assert.equal(await manager.findActor('alice'), secondResult.actor);
  assert.equal(callbackCount, 2);
  assert.equal(maximumActiveCallbacks, 1);
  assert.deepEqual(events, [
    'factory:alice',
    'native-create:1',
    'callback:1:first',
    'native-discard:1',
    'factory:alice',
    'native-create:2',
    'callback:2:second'
  ]);
});

test('rejected actor staging is never configured, found, or exposed to destroy lifecycle', async () => {
  const events = [];
  class RejectedFactory {
    create(context) {
      const { actorId } = context;
      return {
        actorId,
        context,
        configure() {
          events.push('configure');
        }
      };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['rejected', RejectedFactory]]),
    nativeActorNode: createMockSpotNode({
      createActor(actorId) {
        return { nodeRid: rid('node-a'), actorId, generation: 9n };
      },
      async destroyActor(actorRef) {
        events.push(`discard:${actorRef.actorId}`);
      }
    }),
    async actorCreatedNotifier(_nodeRid, actor) {
      assert.equal(await manager.findActor(actor.actorId), undefined);
      return { accepted: false, reply: 'not-allowed' };
    },
    actorDestroyedCleanup() {
      events.push('destroy-lifecycle');
    }
  });

  const result = await manager.getOrCreateActorResult('denied', 'rejected');
  assert.deepEqual(result, { status: 'rejected', reply: 'not-allowed' });
  assert.equal(await manager.findActor('denied'), undefined);
  assert.equal(manager.getState('denied'), undefined);
  assert.deepEqual(events, ['discard:denied']);
});

test('ZLinkActorManager validates factory returned actor id and context', async () => {
  class WrongIdFactory {
    create(_actorId, context) {
      return { actorId: 'other', context };
    }
  }
  class WrongContextFactory {
    create(actorId) {
      return { actorId, context: {} };
    }
  }

  const manager = createActorManager({
    actorFactories: new Map([
      ['wrong-id', WrongIdFactory],
      ['wrong-context', WrongContextFactory]
    ])
  });

  for (const [actorId, actorType] of [['alice', 'wrong-id'], ['bob', 'wrong-context']]) {
    await assert.rejects(
      () => manager.create(actorId, actorType).inMesh('play').submit(),
      (error) =>
        error instanceof framework.ZLinkFrameworkException
        && error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure
    );
  }
});

test('ZLinkSpotSerialExecutor serializes same actor and allows different actors to proceed', async () => {
  const events = [];
  const mailboxes = new framework.ZLinkSpotSerialExecutor(
    new framework.ZLinkSpotSerialTurnExecutor(false, 'entry-test'),
    framework.ZLinkUserSpotExecutionMode.PerActor,
    'entry-test'
  );
  let releaseAlice;
  let aliceStarted;
  const aliceStartedPromise = new Promise((resolve) => {
    aliceStarted = resolve;
  });
  const releaseAlicePromise = new Promise((resolve) => {
    releaseAlice = resolve;
  });

  const aliceFirst = mailboxes.executeActor('alice', async () => {
    events.push('alice:first:start');
    aliceStarted();
    await releaseAlicePromise;
    events.push('alice:first:end');
  });
  await aliceStartedPromise;
  const aliceSecond = mailboxes.executeActor('alice', async () => {
    events.push('alice:second');
  });
  const bobFirst = mailboxes.executeActor('bob', async () => {
    events.push('bob:first');
  });

  await bobFirst;
  assert.deepEqual(events, ['alice:first:start', 'bob:first']);
  releaseAlice();
  await Promise.all([aliceFirst, aliceSecond]);
  assert.deepEqual(events, ['alice:first:start', 'bob:first', 'alice:first:end', 'alice:second']);
});

test('ZLinkActorContext delegates join calls to coordinator with timeout', async (t) => {
  let monotonicNow = 0;
  let clockStep = 1;
  t.mock.method(performance, 'now', () => { monotonicNow += clockStep; return monotonicNow; });
  const calls = [];
  // Deferred Join은 절대 deadline을 유지하므로 coordinator는 남은 시간을 받는다.
  // 네 언어 runtime이 모두 같은 의미라 정확한 ms 대신 상한만 검증한다.
  const timeouts = [];
  const replyMessage = zlink.Message.from('joined');
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const actorRef = { nodeRid: 'node-b', actorId: 'alice', generation: 1n };
  const joinCoordinator = {
    async joinSpot(actor, state, spotId, request, timeoutMs) {
      timeouts.push(timeoutMs);
      calls.push(`joinSpot:${actor.context.actorId}:${state.actorId}:${spotId}:${request.data().toString()}`);
      return { accepted: true, actor: actorRef, reply: replyMessage };
    },
    async joinEntrySpot(actor, state, nodeRid, request, timeoutMs) {
      timeouts.push(timeoutMs);
      calls.push(`joinEntry:${actor.context.actorId}:${state.actorId}:${nodeRid}:${request.data().toString()}`);
      return { accepted: true, actor: actorRef, reply: replyMessage };
    }
  };
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator
  });
  const actor = await manager.getOrCreateActor('alice', 'player');

  const request = encodedMessage('hello');
  const joinResult = await submitDeferredActorJoin(
    actor,
    actor.context.joinSpot('stage-1', request).timeout(25)
  );
  const entryRequest = encodedMessage('entry');
  const entryResult = await submitDeferredActorJoin(
    actor,
    actor.context.joinEntrySpot(entryRequest).timeout(10)
  );
  const emptyEntryResult = await submitDeferredActorJoin(
    actor,
    actor.context.joinEntrySpot().timeout(5)
  );

  assert.equal(joinResult.status, 'accepted');
  assert.deepEqual(joinResult.actor, actorRef);
  assert.deepEqual(entryResult.actor, actorRef);
  assert.deepEqual(emptyEntryResult.actor, actorRef);
  assert.deepEqual(calls, [
    'joinSpot:alice:alice:stage-1:hello',
    'joinEntry:alice:alice:undefined:entry',
    'joinEntry:alice:alice:undefined:'
  ]);
  assert.equal(timeouts.length, 3);
  for (const [index, configured] of [25, 10, 5].entries()) {
    assert.ok(timeouts[index] > 0 && timeouts[index] < configured,
      `join timeout ${timeouts[index]} must be within (0, ${configured})`);
  }
  clockStep = 10;
  await assert.rejects(
    submitDeferredActorJoin(actor, actor.context.joinEntrySpot().timeout(5)),
    /Deferred Actor Join failed/
  );
  assert.equal(calls.length, 3, 'expired admission must not submit to the coordinator');
  // Deferred completion은 raw reply를 runtime이 닫고 framework message만 넘긴다.
  replyMessage.close();
});

test('Entry Spot Join keeps its request Message until the target submission consumes it', async () => {
  const replyMessage = zlink.Message.from('joined');
  const consumed = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  const joinCoordinator = {
    async joinEntrySpot(_actor, _state, _nodeRid, request) {
      // Target resolution completes asynchronously before submission reads
      // the payload; the Join operation still owns the Message here.
      await new Promise((resolve) => setImmediate(resolve));
      consumed.push(request.data().toString());
      return {
        accepted: true,
        actor: { nodeRid: 'node-b', actorId: 'alice', generation: 1n },
        reply: replyMessage
      };
    }
  };
  const manager = createActorManager({
    actorFactories: new Map([['player', class { create(context) { return new PlayerActor(context.actorId, context); } }]]),
    joinCoordinator
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const result = await submitDeferredActorJoin(
    actor,
    actor.context.joinEntrySpot(encodedMessage('entry-payload')).timeout(50)
  );
  assert.equal(result.status, 'accepted');
  assert.deepEqual(consumed, ['entry-payload']);
  replyMessage.close();
});

test('SpotWide actor join defer yields the current Spot turn while waiting', async () => {
  const events = [];
  let releaseJoin;
  const joinGate = () => new Promise((resolve) => { releaseJoin = resolve; });
  let pendingJoin = joinGate();
  class PlayerFactory {
    create(context) {
      return { context };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: {
      async joinSpot() {
        await pendingJoin;
        return {
          accepted: true,
          actor: { nodeRid: rid('node-a'), actorId: 'alice', generation: 1n }
        };
      }
    }
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const serial = new framework.ZLinkSpotSerialTurnExecutor();

  const held = serial.execute(async () => {
    events.push('defer:start');
    await runActorHandlerWithDeferredJoins(() => {
      actor.context.joinSpot('room-b').defer();
      events.push('defer:end');
    });
  });
  const afterHeld = serial.execute(() => events.push('defer:next'));
  await afterHeld;
  assert.deepEqual(events, ['defer:start', 'defer:end', 'defer:next']);
  releaseJoin();
  await Promise.all([held, afterHeld]);
  assert.deepEqual(events, ['defer:start', 'defer:end', 'defer:next']);
});

test('Entry Spot deferred join releases its serial turn for the leave boundary', async () => {
  const events = [];
  let releaseJoin;
  const pendingJoin = new Promise((resolve) => { releaseJoin = resolve; });
  class PlayerFactory {
    create(context) {
      return { context };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: {
      async joinSpot() {
        await pendingJoin;
        return {
          accepted: true,
          actor: { nodeRid: rid('node-a'), actorId: 'alice', generation: 1n }
        };
      }
    }
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const entrySerial = new framework.ZLinkSpotSerialTurnExecutor(false);

  const deferred = entrySerial.execute(async () => {
    events.push('handler');
    await runActorHandlerWithDeferredJoins(() => {
      actor.context.joinSpot('room-b').defer();
    });
  });
  const leaveBoundary = entrySerial.execute(() => {
    events.push('leave');
    releaseJoin();
  });

  await Promise.race([
    Promise.all([deferred, leaveBoundary]),
    new Promise((_, reject) => setTimeout(
      () => reject(new Error('Entry Spot deferred join retained the serial turn.')),
      500
    ))
  ]);
  assert.deepEqual(events, ['handler', 'leave']);
});

test('actor manager fluent getOrCreate uses global id lookup and returns the exact ActorRef', async () => {
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return { actorId, context };
    }
  }
  const manager = createActorManager({
    nativeActorNode: createMockSpotNode({}),
    actorFactories: new Map([['player', PlayerFactory]]),
    actorMeshNameProvider: (actorType) => ( actorType === 'player' ? 'play-mesh' : undefined) ,
    actorCreatedNodeRidProvider: () => rid('node-a')
  });

  assert.equal(await manager.find('alice'), undefined);
  const created = await manager.getOrCreate('alice', 'player')
    .inMesh('play-mesh')
    .request({ displayName: 'Alice' })
    .submit();
  assert.equal(created.status, 'created');
  const found = await manager.find('alice');
  const existing = await manager.getOrCreate('alice', 'player').inMesh('play-mesh').submit();
  assert.equal(existing.status, 'existing');
  assert.deepEqual(found, created.actor);
  assert.deepEqual(existing.actor, created.actor);
  assert.equal(String(created.actor.nodeRid), 'node-a');
  assert.equal(created.actor.actorId, 'alice');
  assert.equal(created.actor.objectGeneration, 1n);
  assert.equal(created.actor.meshName, 'play-mesh');
  assert.equal(framework.zlinkActorRefSnapshotFrom, undefined);
  assert.equal(framework.zlinkActorRefSnapshotToActorRef, undefined);
});

test('actor manager find and getOrCreate reuse a remote global location ref', async () => {
  const remote = {
    nodeRid: rid('node-b'),
    actorId: 'alice',
    objectGeneration: 7n,
    meshName: 'play-mesh'
  };
  let creates = 0;
  const manager = createActorManager({
    actorFactories: new Map([['player', {
      create() {
        creates += 1;
        return { actorId: 'alice', context: {} };
      }
    }]]),
    actorMeshNameProvider: () => 'play-mesh',
    actorCreatedNodeRidProvider: () => rid('node-a'),
    actorRefResolver: {
      async resolveActorRef(actorId) {
        return actorId === 'alice' ? remote : undefined;
      }
    }
  });

  assert.deepEqual(await manager.find('alice'), remote);
  const result = await manager.getOrCreate('alice', 'player').inMesh('play-mesh').submit();
  assert.equal(result.status, 'existing');
  assert.deepEqual(result.actor, remote);
  assert.equal(creates, 0);
});

test('actor manager resolves an Actor ID as one global identity', async () => {
  const globalRef = { nodeRid: rid('node-a'), actorId: 'shared', generation: 1n };
  const manager = createActorManager({
    actorFactories: new Map(),
    actorRefResolver: {
      async resolveActorRef(actorId) {
        return actorId === 'shared' ? globalRef : undefined;
      }
    }
  });

  assert.deepEqual(await manager.find('shared'), globalRef);
});

test('actor manager prevents the same global Actor ID from changing type or Mesh', async () => {
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return { actorId, context };
    }
  }
  const remote = { nodeRid: rid('node-b'), actorId: 'shared', generation: 9n };
  const manager = createActorManager({
    nativeActorNode: createMockSpotNode({}),
    actorFactories: new Map([['player-a', PlayerFactory], ['player-b', PlayerFactory]]),
    actorMeshNameProvider: (actorType) =>
      actorType === 'player-a' ? 'mesh-a' : actorType === 'player-b' ? 'mesh-b' : undefined,
    actorCreatedNodeRidProvider: () => rid('node-a'),
    actorRefResolver: {
      async resolveActorRef(meshName, actorId) {
        return meshName === 'mesh-b' && actorId === 'shared' ? remote : undefined;
      }
    }
  });

  const local = await manager.getOrCreate('shared', 'player-a').inMesh('mesh-a').submit();

  assert.deepEqual(await manager.find('shared'), local.actor);
  await assert.rejects(
    () => manager.getOrCreate('shared', 'player-b').inMesh('mesh-b').submit(),
    (error) =>
      error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.TypeMismatch
  );
});

test('actor create call does not expose a caller-selected target node', () => {
  const manager = createActorManager({
    actorFactories: new Map()
  });
  const call = manager.create('alice', 'player');
  assert.equal(call.preferredNodeRid, undefined);
  assert.equal(call.onNode, undefined);
});

test('actor manager fluent create reports factory failures', async () => {
  class FailingFactory {
    create() {
      throw new Error('admission denied');
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', FailingFactory]]),
    actorMeshNameProvider: () => 'play-mesh'
  });

  await assert.rejects(
    () => manager.create('alice', 'player').inMesh('play-mesh').submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure
  );
});

test('reserved Actor factory failure destroys native staging before capacity is reused', async () => {
  const destroyed = [];
  class FailingFactory {
    create() {
      throw new Error('injected reserved factory failure');
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', FailingFactory]]),
    actorMeshNameProvider: () => 'play-mesh',
    nativeActorNode: {
      async destroyActor(actor) {
        destroyed.push(actor);
      }
    }
  });
  const nativeRef = { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'failed', generation: 7n };

  const failed = await manager.createReservedActorResult(
    'failed',
    'player',
    {},
    undefined,
    nativeRef
  );
  assert.equal(failed.status, 'failed');
  if (failed.status === 'failed') {
    assert.equal(failed.error.message, 'injected reserved factory failure');
  }
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(destroyed, [nativeRef]);
  assert.equal(manager.activeActorCount('play-mesh'), 0);
});

test('reserved Actor onCreateActor failure is tagged as an application failure', async () => {
  const callbackFailure = new Error('injected onCreateActor failure');
  class PlayerFactory {
    create(context) {
      return { context };
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    actorCreatedNodeRidProvider: () => zlink.RoutingId.from('node-a'),
    async actorCreatedNotifier() {
      throw callbackFailure;
    }
  });

  const failed = await manager.createReservedActorResult(
    'callback-failed',
    'player',
    undefined
  );

  assert.equal(failed.status, 'failed');
  if (failed.status === 'failed') {
    assert.equal(failed.error, callbackFailure);
  }
  assert.equal(manager.activeActorCount('play-mesh'), 0);
});

test('reserved Actor admission failure is not tagged as an application failure', async () => {
  const admissionFailure = new Error('actor admission denied');
  let factoryCalls = 0;
  class PlayerFactory {
    create() {
      factoryCalls++;
      throw new Error('factory must not run');
    }
  }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    admission: {
      requireActorCreate() {
        throw admissionFailure;
      },
      requireAcceptedActorCreate() {
        throw admissionFailure;
      }
    }
  });

  await assert.rejects(
    () => manager.createReservedActorResult('admission-failed', 'player', {}),
    admissionFailure
  );
  assert.equal(factoryCalls, 0);
});

test('ZLinkActorContext joinSpot uses configured custom serializer without raw request code', async () => {
  const calls = [];
  const replyMessage = zlink.Message.from('custom:joined');
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const actorRef = { nodeRid: 'node-b', actorId: 'alice', generation: 1n };
  const joinCoordinator = {
    async joinSpot(actor, state, spotId, request) {
      calls.push(`joinSpot:${actor.actorId}:${state.actorId}:${spotId}:${request.getString('utf8')}`);
      return { accepted: true, actor: actorRef, reply: replyMessage };
    },
    async joinEntrySpot() {
      throw new Error('joinEntrySpot must not be called');
    }
  };
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator,
    messageSerializers: new Map([['application/x-custom-text', customTextSerializer()]])
  });
  const actor = await manager.getOrCreateActor('alice', 'player');

  const joinResult = await submitDeferredActorJoin(
    actor,
    actor.context.joinSpot('stage-1', 'hello'),
    (reply) => customTextSerializer().deserialize(reply.toEncodedPayload())
  );

  assert.equal(joinResult.status, 'accepted');
  assert.equal(joinResult.reply, 'joined');
  assert.deepEqual(calls, ['joinSpot:alice:alice:stage-1:custom:hello']);
  replyMessage.close();
});

test('ZLinkActorContext joinSpot uses binary codec extensions without raw request code', async () => {
  const cases = [
    ['messagepack', msgpack.createMessagePackSerializer()]
  ];

  for (const [name, serializer] of cases) {
    const calls = [];
    const replyMessage = serializer.serialize({ text: `${name}:joined` });
    class PlayerActor {
      constructor(actorId, context) {
        this.actorId = actorId;
        this.context = context;
      }
    }
    class PlayerFactory {
      create(context) {
        const { actorId } = context;
        return new PlayerActor(actorId, context);
      }
    }
    const actorRef = { nodeRid: 'node-b', actorId: 'alice', generation: 1n };
    const joinCoordinator = {
      async joinSpot(actor, state, spotId, request) {
        const decoded = serializer.deserialize(
          framework.ZLinkEncodedPayload.fromOwned(request.data())
        );
        calls.push(`joinSpot:${actor.actorId}:${state.actorId}:${spotId}:${decoded.text}`);
        return { accepted: true, actor: actorRef, reply: replyMessage };
      },
      async joinEntrySpot() {
        throw new Error('joinEntrySpot must not be called');
      }
    };
    const manager = createActorManager({
      actorFactories: new Map([['player', PlayerFactory]]),
      joinCoordinator,
      messageSerializers: new Map([[`application/x-test-${name}`, serializer]])
    });
    const actor = await manager.getOrCreateActor('alice', 'player');

    const joinResult = await submitDeferredActorJoin(
      actor,
      actor.context.joinSpot('stage-1', { text: `${name}:hello` }),
      (reply) => serializer.deserialize(reply.toEncodedPayload())
    );

    assert.equal(joinResult.status, 'accepted');
    assert.deepEqual(joinResult.reply, { text: `${name}:joined` });
    assert.deepEqual(calls, [`joinSpot:alice:alice:stage-1:${name}:hello`]);
  }
});

test('same-node Join preserves Actor incarnation and commits membership through local admission', async () => {
  const f = await localCoordinatorFixture();
  const result = await submitDeferredActorJoin(f.actor, f.actor.context.joinSpot('stage-1', 'hello'));
  assert.equal(result.status, 'accepted');
  assert.equal(result.actor.objectGeneration, 1n);
  assert.equal(result.reply, 'joined');
  assert.equal(String(f.actor.context.spotId), 'stage-1');
  assert.equal(f.location().membershipEpoch, 2n);
  assert.deepEqual(f.events, ['admission', 'store', 'membership', 'joined']);
});

test('same-node Join reports admission failure once without a Mesh retry', async () => {
  const f = await localCoordinatorFixture({ admissionError: new Error('admission failed') });
  await assert.rejects(() => submitDeferredActorJoin(f.actor, f.actor.context.joinSpot('stage-1')), /Deferred Actor Join failed/);
  assert.deepEqual(f.events, ['admission']);
  assert.equal(f.location().membershipEpoch, 1n);
});

test('same-node Join retains the complete Ready Spot authority for packet relays', async () => {
  const f = await localCoordinatorFixture();
  await submitDeferredActorJoin(f.actor, f.actor.context.joinSpot('stage-1'));
  assert.deepEqual(f.manager.getState('alice').remoteActorPacketTarget, f.target);
});

test('ZLinkActorNativeJoinCoordinator keeps remote joins on the formal Core surface when a routed transport exists', async () => {
  const events = [];
  const createdRef = { nodeRid: 'node-b', actorId: 'alice', generation: 1n };
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const node = createMockSpotNode({
    routingId: rid('node-b'),
    actorLookup() {
      return undefined;
    },
    createActor() {
      return createdRef;
    },
    entrySpot() {
      return { routingId: 'node-b-entry' };
    },
    joinActor(actorRef, targetNodeRid, targetSpotId, request, callback) {
      events.push(`formalJoin:${targetNodeRid}:${targetSpotId}:${JSON.parse(actorJoinPayloadText(request)).request}`);
      callback({
        result: 0,
        joinResultCode: 0,
        actor: { ...actorRef, nodeRid: targetNodeRid, generation: 2n },
        joinedSpotId: targetSpotId,
        joinEpoch: 3n
      }, [zlink.Message.from('routed-reply')]);
      return true;
    }
  });
  const spotRouteResolver = {
    async resolve(spotId) {
      events.push(`resolve:${spotId}`);
      return {
        routerChannelId: 'play-node',
        targetNodeRid: 'node-a',
        spotId,
        spotKind: framework.ZLinkSpotKind.User,
        targetSpotGeneration: 9n
      };
    }
  };
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: new framework.ZLinkActorNativeJoinCoordinator({
      node,
      reportSourceLeaveError(error) { throw error; },
      completionTableProvider: () => node.completionTable,
      spotRouteResolver,
      actorJoinRelocation: {
        async relocateActorJoin(input) {
          return { actorRef: { actorId: 'alice', generation: 2n, nodeRid: rid('node-a') }, membershipEpoch: 3n, spotGeneration: 1n };
        }
      },
      routedTransport: {
        canRoutePacketChannel(routerChannelId) {
          events.push(`canRoutePacket:${routerChannelId}`);
          return true;
        },
        canRouteChannel(routerChannelId) {
          events.push(`canRoute:${routerChannelId}`);
          return true;
        },
        request(routerChannelId, targetNodeRid, packetName, payload) { return prepareZLinkRequestReply((async () => {
          events.push(`routeRequest:${payload.phase}:${routerChannelId}:${targetNodeRid}:${payload.spotId}:${packetName}:${payload.actorId}:${payload.actorType}:${Buffer.from(payload.request, 'base64').toString()}`);
          assert.equal(payload.phase, 'admission');
          assert.equal(typeof payload.transferId, 'string');
          return {
            accepted: true,
            actorNodeRid: 'node-b',
            actorId: 'alice',
            actorGeneration: '1',
            reply: Buffer.from('routed-reply').toString('base64')
          };
        })(), identityRequestReply); }
      },
      async remoteActorBinder(actorRef) {
        events.push(`bind:${actorRef.nodeRid}:${actorRef.actorId}:${actorRef.objectGeneration}`);
      },
      sourceTransfer: {}
    })
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const request = encodedMessage('payload');
  const result = await submitDeferredActorJoin(actor, actor.context.joinSpot('room-1', request));

  assert.equal(result.status, 'accepted');
  assert.equal(result.reply, 'routed-reply');
  assert.deepEqual(events, [
    'resolve:room-1',
    `formalJoin:node-a:room-1:${Buffer.from('payload').toString('base64')}`,
    'bind:node-a:alice:2'
  ]);
});

test('remote actor join retains the complete Ready authority snapshot for packet relays', async () => {
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) { return new PlayerActor(context.actorId, context); }
  }
  const node = createMockSpotNode({
    routingId: rid('node-source'),
    createActor(actorId) {
      return { nodeRid: rid('node-source'), actorId, generation: 1n };
    },
    joinActor(actorRef, targetNodeRid, targetSpotId, request, callback) {
      const wire = JSON.parse(request.data().toString('utf8'));
      assert.equal(wire.phase, 'admission');
      callback({
        result: 0,
        joinResultCode: 0,
        actor: { ...actorRef, nodeRid: targetNodeRid, generation: 2n },
        joinedSpotId: targetSpotId,
        joinEpoch: 3n
      }, [zlink.Message.from('joined')]);
      return true;
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: new framework.ZLinkActorNativeJoinCoordinator({
      node,
      entrySpotIdProvider: () => 'entry-source',
      completionTableProvider: () => node.completionTable,
      spotRouteResolver: {
        async resolve(spotId) {
          return {
            routerChannelId: 'play.route',
            targetNodeRid: rid('node-target'),
            spotId,
            spotKind: framework.ZLinkSpotKind.User,
            targetSpotGeneration: 9n,
            targetNodeGeneration: 4n,
            authorityOwnerGeneration: 5n,
            targetOwnerId: 'target-owner',
            ownerLeaseGeneration: 7n,
            authorityStoreVersion: 'store-6'
          };
        }
      },
      actorJoinRelocation: {
        async relocateActorJoin() {
          return {
            actorRef: { nodeRid: rid('node-target'), actorId: 'alice', generation: 2n },
            membershipEpoch: 3n,
            spotGeneration: 9n
          };
        }
      }
    })
  });
  const actor = await manager.getOrCreateActor('alice', 'player');

  const result = await submitDeferredActorJoin(
    actor,
    actor.context.joinSpot('room-target', encodedMessage('join'))
  );

  assert.equal(result.status, 'accepted');
  assert.deepEqual(manager.getState('alice').remoteActorPacketTarget, {
    routerChannelId: 'play.route',
    targetNodeRid: rid('node-target'),
    spotId: 'room-target',
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 9n,
    targetNodeGeneration: 4n,
    authorityOwnerGeneration: 5n,
    targetOwnerId: 'target-owner',
    ownerLeaseGeneration: 7n,
    authorityStoreVersion: 'store-6'
  });
});

test('remote actor join keeps a timed-out completion when the peer is no longer ready', async () => {
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      return new PlayerActor(context.actorId, context);
    }
  }
  const node = createMockSpotNode({
    routingId: rid('node-source'),
    createActor(actorId) {
      return { nodeRid: rid('node-source'), actorId, generation: 1n };
    },
    joinActor(_actorRef, _targetNodeRid, _targetSpotId, _request, callback) {
      callback(
        { result: RequestResult.TimedOut, failureCode: 0, joinResultCode: 0, actor: null },
        []
      );
      return true;
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: new framework.ZLinkActorNativeJoinCoordinator({
      node,
      reportSourceLeaveError(error) { throw error; },
      completionTableProvider: () => node.completionTable,
      spotRouteResolver: {
        async resolve(spotId) {
          return {
            routerChannelId: 'play.route',
            targetNodeRid: rid('node-target'),
            spotId,
            spotKind: framework.ZLinkSpotKind.User,
            targetSpotGeneration: 9n,
            targetNodeGeneration: 4n
          };
        }
      }
    })
  });
  const actor = await manager.getOrCreateActor('alice', 'player');

  await assert.rejects(
    submitDeferredActorJoin(actor, actor.context.joinSpot('room-target', encodedMessage('join'))),
    { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded }
  );
});

test('remote relocation failures before READY preserve source ownership and never bind the target', async () => {
  async function runFailure(failurePoint) {
    const events = [];
    class PlayerActor {
      constructor(actorId, context) {
        this.actorId = actorId;
        this.context = context;
      }
    }
    class PlayerFactory {
      create(context) {
        const { actorId } = context;
        return new PlayerActor(actorId, context);
      }
    }
    class PlayerTransferAdapter {
      async capture() {
        events.push('transferOut');
        if (failurePoint === 'transferOut') {
          throw new Error('injected transferOut failure');
        }
        return Buffer.from(JSON.stringify({ version: 1 }));
      }
      async restore() {
        throw new Error('target transferIn is not part of the source contract test');
      }
    }
    const node = createMockSpotNode({
      routingId: rid('node-source'),
      entrySpot() {
        return { routingId: rid('entry-source') };
      },
      createActor(actorId) {
        return { nodeRid: rid('node-source'), actorId, generation: 1n };
      },
      joinActor(actorRef, targetNodeRid, targetSpotId, request, callback) {
        const payload = JSON.parse(request.data().toString());
        if (payload.phase === 'admission') {
          events.push('formalJoin:admission');
          callback({
            result: 0,
            joinResultCode: 0,
            actor: { ...actorRef, nodeRid: targetNodeRid, generation: 2n },
            joinedSpotId: targetSpotId,
            joinEpoch: 1n
          }, []);
          return true;
        }
        events.push('formalJoin:failed');
        throw new Error(`injected ${failurePoint} failure`);
      }
    });
    const transferRegistry = new framework.ZLinkActorTransferRegistry(
      relocationSpotNodes('player', PlayerActor, PlayerTransferAdapter)
    );
    const manager = createActorManager({
      actorFactories: new Map([['player', PlayerFactory]]),
      joinCoordinator: new framework.ZLinkActorNativeJoinCoordinator({
        node,
        completionTableProvider: () => node.completionTable,
        spotRouteResolver: {
          async resolve(spotId) {
            return {
              routerChannelId: 'play',
              targetNodeRid: rid('node-target'),
              spotId,
              spotKind: framework.ZLinkSpotKind.User,
              targetSpotGeneration: 9n
            };
          }
        },
        routedTransport: {
          canRoutePacketChannel() { return true; },
          request(_channel, _nodeRid, _packetName, payload) { return prepareZLinkRequestReply((async () => {
            events.push(`request:${payload.phase}`);
            assert.equal(payload.phase, 'admission');
            return {
              accepted: true,
              actorNodeRid: 'node-source',
              actorId: 'alice',
              actorGeneration: '1'
            };
          })(), identityRequestReply); }
        },
        actorJoinRelocation: {
          async relocateActorJoin({ actor: joinedActor, state, signal, operationId }) {
            events.push('move:start');
            state.beginMove(operationId);
            try {
              const transfer = await transferRegistry.transferOut(
                joinedActor,
                'player',
                signal
              );
              events.push('prepare');
              if (failurePoint === 'prepare') {
                throw new Error('injected prepare failure');
              }
              throw new Error(`injected ${failurePoint} failure`);
            } catch (error) {
              events.push('move:cancel');
              state.endMove();
              throw error;
            }
          }
        },
        async remoteActorBinder() {
          events.push('bind');
        }
      })
    });
    const actor = await manager.getOrCreateActor('alice', 'player');
    // Deferred Join의 failed completion 계약은 public kind만 전달한다.
    // 실패 지점 구분은 아래 events 단정이 소유한다.
    await assert.rejects(
      () => submitDeferredActorJoin(actor, actor.context.joinSpot('room-target', encodedMessage('join'))),
      (error) => error instanceof framework.ZLinkFrameworkException
    );
    assert.equal(manager.getState('alice').isMoving, false);
    assert.equal(manager.getState('alice').nativeActorRef.nodeRid.toHex(), rid('node-source').toHex());
    assert.equal(events.includes('bind'), false);
    assert.equal(events.some((event) => event === 'request:commit'), false);
    return events;
  }

  assert.deepEqual(await runFailure('transferOut'), [
    'formalJoin:admission',
    'move:start',
    'transferOut',
    'move:cancel'
  ]);
  assert.deepEqual(await runFailure('prepare'), [
    'formalJoin:admission',
    'move:start',
    'transferOut',
    'prepare',
    'move:cancel'
  ]);
});

test('cross-owner formal join rejection returns its typed terminal to the source Actor', async () => {
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) { return new PlayerActor(context.actorId, context); }
  }
  const node = createMockSpotNode({
    canonicalJoin: true,
    routingId: rid('node-source'),
    createActor(actorId) { return { nodeRid: rid('node-source'), actorId, generation: 1n }; },
    joinActor(actorRef, targetNodeRid, targetSpotId, request, callback) {
      callback({
        result: 0,
        joinResultCode: 1,
        actor: { ...actorRef, nodeRid: targetNodeRid, generation: 2n },
        joinedSpotId: targetSpotId,
        joinEpoch: 1n
      }, [zlink.Message.from('maintenance')]);
      return true;
    }
  });
  let relocationStarted = false;
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: new framework.ZLinkActorNativeJoinCoordinator({
      node,
      locationLifecycle: {
        currentOwnerToken: { ownerId: 'source-owner', leaseGeneration: 1n }
      },
      entrySpotIdProvider: () => 'play-entry-123e4567-e89b-42d3-a456-426614174000',
      completionTableProvider: () => node.completionTable,
      spotRouteResolver: {
        async resolve(spotId) {
          return {
            routerChannelId: 'play',
            targetNodeRid: rid('node-target'),
            spotId,
            spotKind: framework.ZLinkSpotKind.User,
            targetSpotGeneration: 9n
          };
        }
      },
      routedTransport: {
        canRoutePacketChannel() { return true; },
        request(_channel, _nodeRid, _packetName, payload) { return prepareZLinkRequestReply((async () => {
          return payload.phase === 'admission'
            ? {
                accepted: true,
                actorNodeRid: 'node-source',
                actorId: 'alice',
                actorGeneration: '1'
              }
            : {
                accepted: false,
                actorNodeRid: 'node-source',
                actorId: 'alice',
                actorGeneration: '1'
              };
        })(), identityRequestReply); }
      },
      actorJoinRelocation: {
        async relocateActorJoin() {
          relocationStarted = true;
          throw new Error('rejected admission must not start relocation');
        }
      }
    })
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  const sourceState = manager.getState('alice');
  sourceState.setNativeActorRef({
    nodeRid: rid('node-source'),
    actorId: 'alice',
    generation: 1n
  });
  sourceState.setLocationGeneration(1n);

  const result = await submitDeferredActorJoin(
    actor,
    actor.context.joinSpot('room-target', encodedMessage('join'))
  );
  assert.equal(result.status, 'rejected');
  assert.equal(result.reply, 'maintenance');
  assert.equal(relocationStarted, false);
  assert.equal(manager.getState('alice').isMoving, false);
  assert.equal(manager.getState('alice').nativeActorRef.nodeRid.toHex(), rid('node-source').toHex());
});

function boundSessionCommand44Harness(overrides = {}) {
  const actorId = overrides.actorId ?? 'actor-route';
  const actor = { context: { actorId } };
  const actorRef = {
    nodeRid: rid('target-node'),
    actorId,
    generation: 9n
  };
  const serviceWireRelocation = {
    relocation: { high: 7n, low: 9n },
    coordinator: {
      ownerId: 'source-owner',
      leaseGeneration: 22n,
      nodeRid: 'source-node',
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'authority-source-1'
    },
    session: {
      sessionOwnerNodeRid: 'session-node',
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: 'session-rid',
      bindingGeneration: 5n
    }
  };
  const state = {
    nativeActorRef: actorRef,
    locationGeneration: 17n,
    spotId: 'room-target',
    remoteBoundSessionTarget: {
      routerChannelId: 'session.route',
      targetNodeRid: rid('session-node'),
      spotId: 'session-entry',
      sessionNodeRid: rid('session-node'),
      sessionRid: rid('session-rid'),
      bindingGeneration: 5n,
      previousAuthorityOwnerGeneration: 16n,
      previousOwnerLeaseGeneration: 22n,
      relocationSealId: 'seal-route',
      serviceWireRelocation
    }
  };
  const routes = [];
  const authority = overrides.authority ?? {
    kind: 'snapshot',
    storeVersion: { value: 'authority-target-1' },
    payload: Buffer.alloc(0),
    objectGeneration: 9n,
    authorityOwnerGeneration: 17n,
    ownerId: 'target-owner',
    ownerLeaseGeneration: 23n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'play', rid: rid('target-node') },
      descriptorLifecycleGeneration: 19n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(0)
  };
  const runtime = new ZLinkActorTransferRuntime({
    currentOwner: () => ({ ownerId: 'target-owner', leaseGeneration: 23n }),
    routeTransport: {
      async sendToSpot() { throw new Error('command 44 must use the service-wire path'); },
      requestToSpot() { return prepareZLinkRequestReply((async () => { throw new Error('command 44 must not use request/reply transport'); })(), identityRequestReply); }
    },
    spotManager: () => undefined,
    actorManager: () => ({ getState: () => state }),
    requireMeshNode: () => ({}),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {},
    authorityStore: () => ({
      async readAuthority() {
        return authority;
      }
    }),
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal() {
        throw new Error('command 44 must not request a command 42 seal');
      },
      async sendSessionRelocationRoute(meshName, targetNodeRid, route, signal) {
        routes.push({ meshName, targetNodeRid, route, signal });
        await overrides.send?.(routes.length, route, signal);
      }
    }),
    shutdownSignal: overrides.shutdownSignal,
    clearRemoteActorPacketTarget() {}
  });
  const sealedSession = state.remoteBoundSessionTarget;
  return {
    actor,
    actorRef,
    authority,
    routes,
    runtime,
    serviceWireRelocation,
    state,
    sealedSession
  };
}

test('target ownership publication submits one exact command 44 without a completion ACK', async () => {
  const { actor, routes, runtime, serviceWireRelocation, sealedSession } =
    boundSessionCommand44Harness();

  await runtime.publishRoutedActorOwnership(actor, sealedSession);

  assert.equal(routes.length, 1);
  assert.equal(routes[0].meshName, 'session.route');
  assert.equal(String(routes[0].targetNodeRid), 'session-node');
  assert.equal(routes[0].signal, undefined);
  assert.deepEqual(routes[0].route, {
    relocation: serviceWireRelocation.relocation,
    coordinator: serviceWireRelocation.coordinator,
    senderRole: 'target',
    actor: {
      actorId: 'actor-route',
      generation: 9n,
      nodeRid: rid('target-node')
    },
    session: serviceWireRelocation.session,
    route: {
      action: 'commit',
      previousAuthorityOwnerGeneration: 16n,
      targetAuthorityOwnerGeneration: 17n,
      targetOwnerLeaseGeneration: 23n,
      targetNodeRid: rid('target-node'),
      targetNodeGeneration: 19n
    }
  });
});

test('target ownership publication reports a one-way command 44 submit failure without retry', async () => {
  const { actor, routes, runtime, sealedSession } = boundSessionCommand44Harness({
    async send() {
      throw new Error('command 44 submit failed');
    }
  });

  await assert.rejects(
    runtime.publishRoutedActorOwnership(actor, sealedSession),
    /command 44 submit failed/
  );
  assert.equal(routes.length, 1);
});

test('target ownership publication rejects a stale target fence before command 44 submit', async () => {
  const { actor, routes, runtime, sealedSession } = boundSessionCommand44Harness({
    authority: {
      kind: 'snapshot',
      storeVersion: { value: 'authority-stale' },
      payload: Buffer.alloc(0),
      objectGeneration: 9n,
      authorityOwnerGeneration: 18n,
      ownerId: 'other-owner',
      ownerLeaseGeneration: 24n,
      allocation: {
        state: 'active',
        objectKind: 'actor',
        stableType: 'player',
        descriptor: { meshName: 'play', rid: rid('other-node') },
        descriptorLifecycleGeneration: 20n,
        capacity: { actors: 1, spots: 0 }
      },
      storeNow: new Date(0)
    }
  });

  await assert.rejects(
    runtime.publishRoutedActorOwnership(actor, sealedSession),
    /command 44 target authority fence is stale/
  );
  assert.equal(routes.length, 0);
});

test('target route opening is a no-op after one-way command 44 submission', async () => {
  const { actor, routes, runtime, sealedSession } = boundSessionCommand44Harness();

  await runtime.publishRoutedActorOwnership(actor, sealedSession);
  await runtime.openRoutedActorSession(actor);

  assert.equal(routes.length, 1);
});

test('target route opening remains a no-op when no relocation route was published', async () => {
  const actor = { context: { actorId: 'actor-no-route' } };
  let wireCalls = 0;
  const runtime = new ZLinkActorTransferRuntime({
    routeTransport: {
      requestToSpot() { return prepareZLinkRequestReply((async () => { wireCalls++; })(), identityRequestReply); },
      async sendToSpot() { wireCalls++; }
    },
    spotManager: () => undefined,
    actorManager: () => undefined,
    requireMeshNode: () => ({}),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {},
    authorityStore: () => undefined,
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal() { wireCalls++; },
      async sendSessionRelocationRoute() { wireCalls++; }
    }),
    clearRemoteActorPacketTarget() {}
  });

  await runtime.openRoutedActorSession(actor);

  assert.equal(wireCalls, 0);
});

test('ordinary remote Session binding does not publish command 44 before relocation', async () => {
  const actor = { context: { actorId: 'actor-initial-bind' } };
  let routeSubmissions = 0;
  const state = {
    nativeActorRef: { nodeRid: rid('play-node'), actorId: actor.context.actorId, generation: 9n },
    locationGeneration: 17n,
    ownerLeaseGeneration: 23n,
    spotId: rid('room-target'),
    remoteBoundSessionTarget: {
      routerChannelId: 'session.route',
      targetNodeRid: rid('session-node'),
      spotId: rid('session-entry'),
      sessionNodeRid: rid('session-node'),
      sessionRid: rid('session-rid'),
      bindingGeneration: 5n
    }
  };
  const runtime = new ZLinkActorTransferRuntime({
    routeTransport: {},
    spotManager: () => undefined,
    actorManager: () => ({ getState: () => state }),
    requireMeshNode: () => ({}),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {},
    authorityStore: () => undefined,
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal() {
        throw new Error('ordinary Session binding must not request a relocation seal');
      },
      async sendSessionRelocationRoute() {
        routeSubmissions += 1;
      }
    }),
    clearRemoteActorPacketTarget() {}
  });

  await runtime.publishRoutedActorOwnership(actor, undefined);
  assert.equal(routeSubmissions, 0);
});

test('source command 42 seal captures the exact fence and rollback submits one-way command 44 abort', async () => {
  const actor = { context: { actorId: 'actor-seal', meshName: 'play' } };
  let moving = false;
  let remoteTarget = {
    routerChannelId: 'session.route',
    targetNodeRid: rid('session-node'),
    spotId: 'session-entry',
    sessionNodeRid: rid('session-node'),
    sessionRid: rid('session-rid'),
    sessionOwnerNodeGeneration: 4n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 8n,
    bindingGeneration: 11n
  };
  const state = {
    actorType: 'player',
    nativeActorRef: { nodeRid: rid('source-node'), actorId: 'actor-seal', generation: 9n },
    locationGeneration: 3n,
    get boundSession() {
      return remoteTarget;
    },
    beginMove() {
      assert.equal(moving, false);
      moving = true;
    },
    endMove() {
      moving = false;
    }
  };
  const relocation = { high: 7n, low: 9n };
  const authority = {
    kind: 'snapshot',
    storeVersion: { value: 'authority-source-1' },
    payload: Buffer.alloc(0),
    objectGeneration: 9n,
    authorityOwnerGeneration: 3n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 5n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'play', rid: rid('source-node') },
      descriptorLifecycleGeneration: 2n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(0)
  };
  const seals = [];
  const routes = [];
  const runtime = new ZLinkActorTransferRuntime({
    currentOwner: () => ({ ownerId: 'source-owner', leaseGeneration: 5n }),
    routeTransport: {},
    spotManager: () => undefined,
    actorManager: () => ({ getState: () => state }),
    requireMeshNode: () => ({
      status() {
        return { routingId: rid('source-node'), lifecycleGeneration: 2n };
      }
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {
      begin() {},
      isActive() {
        return false;
      },
      sealConnectionBoundIngress() {},
      snapshot() {
        return [{ index: 0, header: 'aA==', payload: 'Yg==', returnResponse: false }];
      },
      cancel() {},
      pendingCount() {
        return 1;
      }
    },
    authorityStore: () => ({
      async readAuthority() {
        return authority;
      }
    }),
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal(meshName, targetNodeRid, request) {
        seals.push({ meshName, targetNodeRid, request });
        return {
          relocation: request.relocation,
          coordinator: request.coordinator,
          actor: request.actor,
          session: request.session
        };
      },
      async sendSessionRelocationRoute(meshName, targetNodeRid, route) {
        routes.push({ meshName, targetNodeRid, route });
      }
    }),
    clearRemoteActorPacketTarget() {}
  });

  const prepared = await runtime.prepareMaintenanceSession(
    actor,
    state,
    undefined,
    true,
    relocation,
    { rid: 'target', lifecycleGeneration: 4n }
  );
  assert.equal(seals.length, 1);
  assert.equal(seals[0].meshName, 'session.route');
  assert.equal(String(seals[0].targetNodeRid), 'session-node');
  assert.deepEqual(seals[0].request, {
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    relocation,
    coordinator: {
      ownerId: 'source-owner',
      leaseGeneration: 5n,
      nodeRid: rid('source-node'),
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'authority-source-1'
    },
    senderRole: 'source',
    actor: {
      actor: { actorId: 'actor-seal', generation: 9n, nodeRid: rid('source-node') },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 3n,
      ownerLeaseGeneration: 5n
    },
    session: {
      sessionOwnerNodeRid: rid('session-node'),
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: rid('session-rid'),
      bindingGeneration: 11n
    }
  });
  assert.equal(
    remoteTarget.serviceWireRelocation,
    undefined,
    'the relocation operation owns its seal; the Actor keeps only its current binding'
  );
  assert.equal(moving, true);

  await prepared.rollback();
  await Promise.resolve();
  assert.equal(routes.length, 1);
  assert.equal(routes[0].meshName, 'session.route');
  assert.equal(String(routes[0].targetNodeRid), 'session-node');
  assert.deepEqual(routes[0].route, {
    relocation,
    coordinator: seals[0].request.coordinator,
    senderRole: 'source',
    actor: { actorId: 'actor-seal', generation: 9n, nodeRid: rid('source-node') },
    session: seals[0].request.session,
    route: {
      action: 'abort',
      currentAuthorityOwnerGeneration: 3n
    }
  });
  assert.equal(moving, false);
});

test('precommit abort reopens source admission and replays backlog before one-way command 44 abort', async () => {
  const actor = { context: { actorId: 'actor-abort-reopen', meshName: 'play' } };
  const events = [];
  const mailbox = new ZLinkActorSerialExecutor(actor.context.actorId, rid('room-source'));
  const applicationQueue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      { maxQueuedApplicationJobs: 1n },
      () => 1n
    )
  );
  let replayAdmissions = 0;
  let prefixTerminal = Promise.resolve();
  let outerEnded = false;
  let moving = false;
  let remoteTarget = {
    routerChannelId: 'session.route',
    targetNodeRid: rid('session-node'),
    spotId: 'session-entry',
    sessionNodeRid: rid('session-node'),
    sessionRid: rid('session-rid'),
    sessionOwnerNodeGeneration: 4n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 8n,
    bindingGeneration: 11n
  };
  const state = {
    actorType: 'player',
    spotId: rid('room-source'),
    nativeActorRef: { nodeRid: rid('source-node'), actorId: 'actor-abort-reopen', generation: 9n },
    locationGeneration: 3n,
    get boundSession() {
      return remoteTarget;
    },
    beginMove() {
      moving = true;
    },
    endMove() {
      moving = false;
    }
  };
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 9n,
      ownerId: 'owner-source',
      ownerLeaseGeneration: 5n,
      nodeRid: 'source-node',
      nodeGeneration: 2n,
      authorityOwnerGeneration: 3n
    }),
    validateReplySource: () => true
  });
  const relocation = { high: 13n, low: 17n };
  const authority = {
    kind: 'snapshot',
    storeVersion: { value: 'authority-source-abort' },
    payload: Buffer.alloc(0),
    objectGeneration: 9n,
    authorityOwnerGeneration: 3n,
    ownerId: 'owner-source',
    ownerLeaseGeneration: 5n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'play', rid: rid('source-node') },
      descriptorLifecycleGeneration: 2n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(0)
  };
  const runtime = new ZLinkActorTransferRuntime({
    currentOwner: () => ({ ownerId: 'owner-source', leaseGeneration: 5n }),
    routeTransport: {},
    spotManager: () => ({
      async beginActorTransfer() { events.push('begin-transfer'); },
      async cancelActorTransfer() { events.push('cancel-transfer'); },
      admitSourceActorPacketPrefix(actorId, records) {
        return this.admitRoutedActorPacketPrefix(undefined, actorId, records);
      },
      admitRoutedActorPacketPrefix(_spotId, _actorId, records) {
        events.push('prefix-admitted');
        const terminals = mailbox.admitDurablePrefix(
          records.map(( record ) => ({
            operation: ( executeChild ) => record.drain((parts) =>
              executeChild(async () => {
                assert.equal(outerEnded, true, 'replay cannot overtake the Join failure turn');
                events.push(`replay:${parts[1].data().toString()}`);
              })),
            preparation: record.preparation,
            workOptions: {
              onWithdrawable: record.onWithdrawable
            }
          }))
        );
        prefixTerminal = Promise.all(terminals).then(() => undefined);
        return { terminal: prefixTerminal };
      },
      async dispatchRoutedActorPacket(_origin ) {
        throw new Error('handoff replay must bypass ordinary capture');
      },
      async dispatchRoutedActorPacketDirect(_origin, _spotId, _actorId, parts) {
        events.push(`replay:${parts[1].data().toString()}`);
      }
    }),
    async prepareApplicationJob(signal) {
      const permit = await applicationQueue.acquire(undefined, 'remote');
      permit.markApplicationQueued(0);
      replayAdmissions += 1;
      let ready = true;
      const abort = () => {
        if (!ready) return;
        ready = false;
        permit.releaseAfterInternalProcessing();
      };
      signal.addEventListener('abort', abort, { once: true });
      return {
        async run(operation) {
          assert.equal(ready, true);
          ready = false;
          signal.removeEventListener('abort', abort);
          return await runWithApplicationJobPermit(permit, operation);
        },
        cancel() {
          signal.removeEventListener('abort', abort);
          abort();
        }
      };
    },
    actorManager: () => ({ getState: () => state }),
    requireMeshNode: () => ({
      status() {
        return { routingId: rid('source-node'), lifecycleGeneration: 2n };
      }
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: coordinator,
    authorityStore: () => ({ async readAuthority() { return authority; } }),
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal(_meshName, _targetNodeRid, request) {
        events.push('session-sealed');
        return {
          relocation: request.relocation,
          coordinator: request.coordinator,
          actor: request.actor,
          session: request.session
        };
      },
      async sendSessionRelocationRoute(_meshName, _targetNodeRid, route) {
        assert.equal(route.route.action, 'abort');
        events.push('session-abort');
        const permit = await applicationQueue.acquire(undefined, 'remote');
        permit.markApplicationQueued(0);
        events.push('tail-permit-acquired');
        const parts = [zlink.Message.from('header:Q'), zlink.Message.from('Q')];
        try {
          await runWithApplicationJobPermit(permit, async () => {
            const captured = coordinator.capture('remote', 'actor-abort-reopen', parts, false);
            assert.notEqual(captured, undefined, 'rollback hold must retain later ingress');
            await captured;
            events.push('tail-captured');
          });
        } finally {
          parts.forEach(( part ) => part.close());
        }
      }
    }),
    clearRemoteActorPacketTarget() {}
  });

  try {
    let timeout;
    try {
      await Promise.race([
        mailbox.execute(async () => {
          const prepared = await runtime.prepareMaintenanceSession(
            actor,
            state,
            undefined,
            true,
            relocation,
    { rid: 'target', lifecycleGeneration: 4n }
          );
          for (const value of ['P1', 'P2']) {
            const parts = [zlink.Message.from(`header:${value}`), zlink.Message.from(value)];
            await coordinator.capture('remote', 'actor-abort-reopen', parts, false);
            parts.forEach((part) => part.close());
          }
          await prepared.rollback();
          events.push('rollback-returned');
          outerEnded = true;
        }),
        new Promise((_, reject) => {
          timeout = setTimeout(
            () => reject(new Error(`precommit rollback deadlocked: ${events.join(',')}`)),
            1_000
          );
        })
      ]);
    } finally {
      clearTimeout(timeout);
    }
    await prefixTerminal;
    // Relocation 04 §4.1: the Session seal precedes the source dispatch stop.
    assert.deepEqual(events, [
      'session-sealed',
      'begin-transfer',
      'cancel-transfer',
      'prefix-admitted',
      'session-abort',
      'tail-permit-acquired',
      'prefix-admitted',
      'tail-captured',
      'rollback-returned',
      'replay:P1',
      'replay:P2',
      'replay:Q'
    ]);
    assert.equal(replayAdmissions, 3);
    assert.equal(applicationQueue.snapshot().permitsInUse, 0n);
    assert.equal(applicationQueue.snapshot().peakPermitsInUse, 1n);
    assert.equal(moving, false);
    assert.equal(coordinator.isActive('actor-abort-reopen'), false);
  } finally {
    await mailbox.close();
  }
});

test('target route opening never submits a second route after command 44', async () => {
  const actor = { context: { actorId: 'actor-open-retry' } };
  let routeSubmissions = 0;
  const runtime = new ZLinkActorTransferRuntime({
    routeTransport: {
      requestToSpot() { return prepareZLinkRequestReply((async () => { throw new Error('route opening must not request an ACK'); })(), identityRequestReply); },
      async sendToSpot() { throw new Error('route opening must not use legacy routing'); }
    },
    spotManager: () => undefined,
    actorManager: () => undefined,
    requireMeshNode: () => ({}),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {},
    authorityStore: () => undefined,
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal() {
        throw new Error('route opening must not request a seal');
      },
      async sendSessionRelocationRoute() {
        routeSubmissions += 1;
      }
    }),
    clearRemoteActorPacketTarget() {}
  });

  await runtime.openRoutedActorSession(actor);

  assert.equal(routeSubmissions, 0);
});

test('one-way command 44 shutdown failure preserves the committed target without retry', async () => {
  const actor = { context: { actorId: 'alice' } };
  let released = 0;
  let routeSubmissions = 0;
  let ownsLocation = false;
  let locationGeneration;
  const shutdown = new AbortController();
  const state = {
    actorType: 'player',
    nativeActorRef: { nodeRid: rid('target-node'), actorId: 'alice', generation: 9n },
    remoteBoundSessionTarget: {
      routerChannelId: 'session.route',
      targetNodeRid: rid('source-node'),
      spotId: rid('source-entry'),
      sessionNodeRid: rid('source-node'),
      sessionRid: rid('session-alice'),
      bindingGeneration: 5n,
      previousAuthorityOwnerGeneration: 16n,
      previousOwnerLeaseGeneration: 22n,
      relocationSealId: 'seal-alice',
      serviceWireRelocation: {
        relocation: { high: 29n, low: 31n },
        coordinator: {
          ownerId: 'source-owner',
          leaseGeneration: 22n,
          nodeRid: 'source-node',
          nodeGeneration: 2n,
          expectedAuthorityStoreVersion: 'authority-source-alice'
        },
        session: {
          sessionOwnerNodeRid: 'source-node',
          sessionOwnerNodeGeneration: 2n,
          sessionOwnerId: 'session-owner',
          sessionOwnerLeaseGeneration: 8n,
          sessionRid: 'session-alice',
          bindingGeneration: 5n
        }
      }
    },
    clearAfterDestroy() {},
    setJoinedSpot() {},
    get locationGeneration() { return locationGeneration; },
    setLocationGeneration(value) { locationGeneration = value; },
    get ownsLocation() { return ownsLocation; },
    markLocationOwned() { ownsLocation = true; },
    markLocationReleased() { ownsLocation = false; }
  };
  const lifecycle = {
    async takeoverActorJoinedSpot(
      actorType,
      actorId,
      actorRef,
      meshName,
      spotId,
      spotGeneration,
      membershipEpoch,
      ownerNodeGeneration
    ) {
      assert.equal(actorType, 'player');
      assert.equal(actorId, 'alice');
      assert.equal(String(actorRef.nodeRid), 'target-node');
      assert.equal(meshName, 'play');
      assert.equal(String(spotId), 'room');
      assert.equal(spotGeneration, 9n);
      assert.equal(membershipEpoch, 12n);
      assert.equal(ownerNodeGeneration, 4n);
      return { status: 'claimed', generation: 17n, claimed: { leaseGeneration: 23n } };
    },
    async releaseActor() { released++; }
  };
  const targetAuthority = {
    kind: 'snapshot',
    storeVersion: { value: 'authority-target-alice' },
    payload: Buffer.alloc(0),
    objectGeneration: 9n,
    authorityOwnerGeneration: 17n,
    ownerId: 'target-owner',
    ownerLeaseGeneration: 23n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'play', rid: rid('target-node') },
      descriptorLifecycleGeneration: 4n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(0)
  };
  let authorityReads = 0;
  const runtime = new ZLinkActorTransferRuntime({
    currentOwner: () => ({ ownerId: 'target-owner', leaseGeneration: 23n }),
    routeTransport: {},
    spotManager: () => undefined,
    actorManager: () => ({
      getState: () => state,
      async rollbackTransferredActor() {}
    }),
    requireMeshNode: () => ({
      actorLookup() {
        return {
          actor: state.nativeActorRef,
          spotId: rid('room'),
          spotGeneration: 9n,
          membershipEpoch: 12n
        };
      },
      status() {
        return { routingId: rid('target-node'), lifecycleGeneration: 4n };
      }
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => lifecycle,
    authorityStore: () => ({
      async readAuthority() {
        authorityReads += 1;
        return authorityReads === 1
          ? { kind: 'missing', storeNow: new Date(0) }
          : targetAuthority;
      }
    }),
    actorHandoff: {},
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal() {
        throw new Error('target command 44 must not request a command 42 seal');
      },
      async sendSessionRelocationRoute(_meshName, _targetNodeRid, _route, signal) {
        routeSubmissions += 1;
        assert.equal(signal, shutdown.signal);
        shutdown.abort();
        throw new Error('command 44 submit unavailable during shutdown');
      }
    }),
    shutdownSignal: () => shutdown.signal,
    clearRemoteActorPacketTarget() {}
  });

  await assert.rejects(async () => {
      await runtime.claimRoutedActorLocation(actor, rid('room'), 'play');
    await runtime.publishRoutedActorOwnership(actor, state.remoteBoundSessionTarget);
  }, /command 44 submit unavailable during shutdown/);
  assert.equal(routeSubmissions, 1);
  assert.equal(released, 0);
  assert.equal(ownsLocation, true);
  assert.equal(locationGeneration, 17n);
});

test('native target actor location installs its enclosing User Spot Ready route', async () => {
  const actor = { context: { actorId: 'alice' } };
  let remoteActorPacketTarget;
  const state = {
    actorType: 'player',
    nativeActorRef: { nodeRid: rid('target-node'), actorId: 'alice', generation: 9n },
    clearAfterDestroy() {},
    setLocationGeneration() {},
    setJoinedSpot() {},
    markLocationOwned() {},
    setRemoteActorPacketTarget(target) { remoteActorPacketTarget = target; }
  };
  const readyRoute = {
    routerChannelId: 'play.route',
    targetNodeRid: rid('target-node'),
    spotId: rid('room'),
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 9n,
    targetNodeGeneration: 4n,
    authorityOwnerGeneration: 17n,
    targetOwnerId: 'spot-owner',
    ownerLeaseGeneration: 23n,
    authorityStoreVersion: 'spot-store-31'
  };
  let resolveCalls = 0;
  const runtime = new ZLinkActorTransferRuntime({
    routeTransport: {},
    spotManager: () => undefined,
    actorManager: () => ({ getState: () => state }),
    requireMeshNode: () => ({
      actorLookup() {
        return {
          actor: state.nativeActorRef,
          spotId: rid('room'),
          spotGeneration: 9n,
          membershipEpoch: 12n
        };
      },
      status() {
        return { routingId: rid('target-node'), lifecycleGeneration: 4n };
      }
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => ({
      actorLocationSnapshot() { return undefined; },
      async takeoverActorJoinedSpot() {
        return { status: 'claimed', generation: 17n, claimed: { leaseGeneration: 23n } };
      }
    }),
    spotRouteResolver: () => ({
      async resolve(spotId) {
        resolveCalls++;
        assert.equal(String(spotId), 'room');
        return readyRoute;
      }
    }),
    authorityStore: () => undefined,
    actorHandoff: {},
    clearRemoteActorPacketTarget() {}
  });

  await runtime.claimRoutedActorLocation(actor, rid('room'), 'play');

  assert.equal(resolveCalls, 1);
  assert.strictEqual(remoteActorPacketTarget, readyRoute);
});

test('transferred actor commit does not duplicate the native session binding restored by Core', () => {
  const actor = { context: { actorId: 'alice' } };
  const actorRef = { nodeRid: rid('target-node'), actorId: 'alice', generation: 9n };
  const sessionNodeRid = rid('session-node');
  const sessionRid = rid('session-rid');
  const binds = [];
  const state = {
    nativeActorRef: actorRef,
    remoteBoundSessionTarget: {
      routerChannelId: 'session.route',
      targetNodeRid: sessionNodeRid,
      spotId: sessionNodeRid,
      sessionNodeRid,
      sessionRid
    },
    setJoinedSpot(spotId, spot) {
      this.spotId = spotId;
      this.spot = spot;
    }
  };
  const runtime = new ZLinkActorTransferRuntime({
    routeTransport: {},
    spotManager: () => undefined,
    actorManager: () => ({ getState: () => state }),
    primarySpotNode: () => ({
      bindRemoteActorSession(boundActor, boundNodeRid, boundSessionRid) {
        binds.push({ boundActor, boundNodeRid, boundSessionRid });
      }
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {},
    clearRemoteActorPacketTarget() {}
  });

  runtime.commitRoutedActor(actor, rid('room'), { name: 'room' });

  assert.equal(binds.length, 0);
  assert.equal(state.spotId.toHex(), rid('room').toHex());
  assert.deepEqual(state.spot, { name: 'room' });
});



test('Entry actor transaction keeps committed entry state when joined callback rejects', async () => {
  const actor = { context: { actorId: 'alice' } };
  const previousSpot = { name: 'room' };
  const previousRef = { nodeRid: rid('old-node'), actorId: 'alice', generation: 4n };
  let spotId = rid('room-node');
  let spot = previousSpot;
  let nativeActorRef = previousRef;
  let clearedTargets = 0;
  const state = {
    actor,
    get spotId() { return spotId; },
    get spot() { return spot; },
    get nativeActorRef() { return nativeActorRef; },
    clearJoinedSpot() { spotId = undefined; spot = undefined; },
    setJoinedSpot(value, target) { spotId = value; spot = target; },
    setNativeActorRef(value) { nativeActorRef = value; }
  };
  const runtime = new ZLinkEntryActorRuntimeService({
    actorManager: () => ({ getState: () => state }),
    spotManager: () => undefined,
    spotNodeRuntime: () => ({
      primaryMeshNode: {
        status: () => ({ routingId: rid('entry-node') })
      },
      resolveMeshNode: () => ({
        status: () => ({ routingId: rid('entry-node') })
      })
    }),
    streamBindingRuntime: { async refreshActor() {} },
    boundSessionRelay: { clearRemoteActorPacketTarget() { clearedTargets++; } }
  });

  await assert.rejects(
    () => runtime.commitActorTransaction(actor, async () => { throw new Error('joined failed'); }),
    /joined failed/
  );
  assert.equal(spotId, undefined);
  assert.equal(spot, undefined);
  assert.equal(nativeActorRef.nodeRid.toHex(), rid('entry-node').toHex());
  assert.equal(clearedTargets, 1);
});

test('same-node Entry Join clears User membership and preserves Actor incarnation', async () => {
  const f = await localCoordinatorFixture({ entry: true });
  const result = await submitDeferredActorJoin(f.actor, f.actor.context.joinEntrySpot('entry'));
  assert.equal(result.status, 'accepted');
  assert.equal(result.actor.objectGeneration, 1n);
  assert.equal(f.manager.getState('alice').isJoined, false);
  assert.equal(f.actor.context.spotId, undefined);
  assert.deepEqual(f.events, ['store', 'membership', 'joined']);
});

test('same-node Entry Join obtains its generation from the native Entry Spot', async () => {
  const f = await localCoordinatorFixture({ entry: true });
  delete f.target.targetSpotGeneration;
  f.target.targetNodeGeneration = 19n;

  const result = await submitDeferredActorJoin(f.actor, f.actor.context.joinEntrySpot('entry'));

  assert.equal(result.status, 'accepted');
  assert.equal(f.location().spotGeneration, 1n);
  assert.equal(f.location().spotId, 'node-a');
  assert.deepEqual(f.events, ['store', 'membership', 'joined']);
});

test('public cross-node Entry Join reuses the Host relocation owner after admission without a commit reply or leave ACK', async () => {
  const events = [];
  const sourceRef = { nodeRid: rid('node-source'), actorId: 'alice', generation: 1n };
  const entryRef = { nodeRid: rid('node-entry'), actorId: 'alice', generation: 2n };
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      return new PlayerActor(context.actorId, context);
    }
  }
  const node = createMockSpotNode({
    // The replacement process is already the current Entry route, but the
    // ActorRef still identifies the source process until formal transfer.
    routingId: rid('node-entry'),
    createActor() {
      return sourceRef;
    },
    joinActorEntrySpot(actorRef, nodeRid, request, callback) {
      const wire = JSON.parse(request.getString('utf8'));
      assert.equal(wire.actorType, 'player');
      assert.equal(wire.sourceSpotId, 'room-1');
      assert.equal(wire.spotId, 'node-entry');
      assert.equal(typeof wire.transferId, 'string');
      assert.equal(wire.phase, 'admission');
      assert.equal(wire.transferState, undefined);
      events.push(`joinEntry:${String(nodeRid)}:${wire.phase}:${wire.sourceSpotId}`);
      callback({
        result: 0,
        joinResultCode: 0,
        actor: { ...actorRef, nodeRid, generation: entryRef.generation },
        joinedSpotId: nodeRid,
        joinEpoch: 8n
      }, [zlink.Message.from('entry-ok')]);
      return true;
    }
  });
  const joinCoordinator = new framework.ZLinkActorNativeJoinCoordinator({
    node,
    actorTransferTimeoutMs: 5000,
    entrySpotIdProvider: () => 'node-entry',
    completionTableProvider: () => node.completionTable,
    spotRouteResolver: {
      async resolve(spotId) {
        events.push(`resolve:${String(spotId)}`);
        return {
          routerChannelId: 'play.route',
          targetNodeRid: rid('node-entry'),
          spotId,
          spotKind: framework.ZLinkSpotKind.Entry,
          targetSpotGeneration: 7n,
          targetNodeGeneration: 3n,
          authorityOwnerGeneration: 4n,
          targetOwnerId: 'entry-owner',
          ownerLeaseGeneration: 5n,
          authorityStoreVersion: 'entry:7'
        };
      }
    },
    sourceTransfer: {},
    actorJoinRelocation: {
      async relocateActorJoin(input) {
        assert.ok(input.operationId.high !== 0n || input.operationId.low !== 0n);
        assert.equal(input.completionRequested, false);
        assert.ok(input.signal instanceof AbortSignal);
        assert.equal(input.signal.aborted, false);
        assert.ok(input.deadlineAtMs > performance.now());
        assert.ok(input.deadlineAtMs <= performance.now() + 5000);
        assert.notEqual(
          input.relocationId.replaceAll('-', ''),
          input.operationId.high.toString(16).padStart(16, '0') +
            input.operationId.low.toString(16).padStart(16, '0')
        );
        events.push(`relocate:${input.relocationId}:${input.target.spotId}`);
        return {
          actorRef: entryRef,
          membershipEpoch: 8n,
          spotGeneration: 7n
        };
      }
    },
    async remoteActorBinder(actorRef) {
      events.push(`bind:${String(actorRef.nodeRid)}`);
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  manager.getState('alice').setJoinedSpot(rid('room-1'), undefined, 3n, 6n);
  // The cached Entry owner may be stale after rolling replacement. The
  // resolver must win over the cached node passed to the coordinator.
  manager.getState('alice').setEntryNodeRid(rid('stale-entry'));

  const state = manager.getState('alice');
  const request = ZLinkBufferMessage.from('entry');
  try {
    const result = await joinCoordinator.joinEntrySpot(actor, state, state.entryNodeRid, request);
    result.reply?.close();
    assert.equal(result.accepted, true);
  } finally {
    request.close();
  }
  assert.deepEqual(events.slice(0, 2), [
    'resolve:node-entry',
    'joinEntry:node-entry:admission:room-1'
  ]);
  assert.match(events[2], /^relocate:[0-9a-f-]+:node-entry$/);
  assert.equal(events[3], 'bind:node-entry');
});

test('DefaultZLinkActorManager destroys only entry-owned actors and ignores stale instances', async () => {
  const events = [];
  const createdRef = { nodeRid: 'node-a', actorId: 'alice', generation: 1n };
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const node = createMockSpotNode({
    createActor(actorId) {
      events.push(`createNative:${actorId}`);
      return { ...createdRef, actorId };
    },
    async destroyActor(actorRef) {
      events.push(`destroyNative:${actorRef.actorId}:${actorRef.generation}`);
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    actorDestroyedCleanup(actorId) {
      events.push(`cleanup:${actorId}`);
    }
  });

  const actor = await manager.getOrCreateActor('alice', 'player');
  manager.getState('alice').ensureNativeActorRef(node);
  manager.getState('alice').setJoinedSpot('stage-1');

  await assert.rejects(
    () => manager.destroyActor(node, zlink.RoutingId.from('node-a'), actor),
    { kind: framework.ZLinkFrameworkErrorKind.NotFound }
  );
  assert.equal(await manager.findActor('alice'), actor);

  manager.getState('alice').clearJoinedSpot();
  await destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor);
  await destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor);
  assert.equal(await manager.find('alice'), undefined);
  assert.equal(await manager.find('alice'), undefined);

  const recreated = await manager.getOrCreateActor('alice', 'player');
  manager.getState('alice').ensureNativeActorRef(node);
  await destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor);
  assert.equal(await manager.findActor('alice'), recreated);

  assert.deepEqual(events, [
    'createNative:alice',
    'destroyNative:alice:1',
    'cleanup:alice',
    'createNative:alice'
  ]);
});

test('DefaultZLinkActorManager shares concurrent destroy completion', async () => {
  let releaseDestroy;
  let destroyStarted;
  const started = new Promise((resolve) => { destroyStarted = resolve; });
  const release = new Promise((resolve) => { releaseDestroy = resolve; });
  let nativeDestroyCalls = 0;
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return { actorId, context };
    }
  }
  const node = createMockSpotNode({
    createActor(actorId) {
      return { nodeRid: 'node-a', actorId, generation: 1n };
    },
    async destroyActor() {
      nativeDestroyCalls += 1;
      destroyStarted();
      await release;
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: node
  });
  const actor = await manager.getOrCreateActor('alice', 'player');

  const first = destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor);
  await started;
  let secondCompleted = false;
  const second = destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor)
    .then(() => { secondCompleted = true; });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(secondCompleted, false);
  assert.equal(nativeDestroyCalls, 1);
  releaseDestroy();
  await Promise.all([first, second]);
  assert.equal(await manager.findActor('alice'), undefined);
});

for (const self of [false, true]) {
  test(`DefaultZLinkActorManager shares the failed cleanup terminal without destroying the native actor twice (self=${self})`, async (t) => {
    const {
      ZLinkSpotSerialExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-executor');
    const {
      ZLinkSpotSerialTurnExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
    const serial = new ZLinkSpotSerialExecutor(
      new ZLinkSpotSerialTurnExecutor(false),
      framework.ZLinkUserSpotExecutionMode.PerActor,
      'entry'
    );
    let nativeDestroyCalls = 0;
    let releaseCalls = 0;
    const releaseError = new Error('location release failed');
    class PlayerFactory {
      create(context) {
        const { actorId } = context;
        return { actorId, context };
      }
    }
    const node = createMockSpotNode({
      createActor(actorId) {
        return { nodeRid: 'node-a', actorId, generation: 7n };
      },
      async destroyActor() {
        nativeDestroyCalls += 1;
      }
    });
    const options = {
      actorFactories: new Map([['player', PlayerFactory]]),
      nativeActorNode: node,
      terminateActorActivation: (actor, publishClosing, terminal) =>
        serial.terminateActor(actor.context.actorId, publishClosing, terminal)
    };
    const manager = createActorManager(options);
    const actor = await manager.getOrCreateActor('alice', 'player');
    const state = manager.getState('alice');
    const nativeRef = state.nativeActorRef;
    state.markLocationOwned();
    options.locationLifecycle = {
      async beginActorClosing(ref) {
        assert.equal(ref.objectGeneration, 7n);
      },
      forgetExecution(owner) {
        assert.strictEqual(owner, actor);
      },
      async releaseActor(_actorType, _actorId, releasedRef) {
        assert.equal(releasedRef.objectGeneration, 7n);
        releaseCalls += 1;
        throw releaseError;
      }
    };

    if (self) {
      const failed = new Promise((resolve) => {
        const unsubscribe = actorTaskRunner.errorSink.onRuntimeTaskException((event) => {
          if (event.error === releaseError) resolve(event.error);
        });
        t.after(unsubscribe);
      });
      await serial.executeActor('alice', () => manager.destroyActor(node, rid('node-a'), actor));
      assert.equal(await failed, releaseError);
    } else {
      await assert.rejects(
        () => destroyToTerminal(manager, node, rid('node-a'), actor),
        (error) => error === releaseError
      );
    }
    assert.equal(nativeDestroyCalls, 1);
    assert.equal(releaseCalls, 1);
    assert.strictEqual(manager.getState('alice'), state);
    assert.strictEqual(state.nativeActorRef, nativeRef);
    assert.equal(nativeRef.generation, 7n);
    assert.equal(actor.context.objectGeneration, 7n);
    assert.equal(await manager.find('alice'), undefined);
    await assert.rejects(
      () => destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor),
      (error) => error === releaseError
    );
    assert.equal(nativeDestroyCalls, 1);
    assert.equal(releaseCalls, 1);
  });
}

test('DefaultZLinkActorManager adopts native actor ref before creating routed actor instance', async () => {
  const events = [];
  const targetRef = { nodeRid: 'node-a', actorId: 'alice', generation: 9n };
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      events.push(`createApp:${actorId}`);
      return new PlayerActor(actorId, context);
    }
  }
  const node = createMockSpotNode({
    actorLookup(actorId) {
      events.push(`lookupNative:${actorId}`);
      return undefined;
    },
    createActor(actorId) {
      events.push(`createNative:${actorId}`);
      throw new Error('native actor must already be owned by core join admission');
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNodeProvider: () => node
  });

  const actor = await manager.getOrCreateWithNativeRef('alice', 'player', targetRef);
  const again = await manager.getOrCreateActor('alice', 'player');

  assert.equal(again, actor);
  assert.deepEqual(manager.getState('alice').nativeActorRef, targetRef);
  assert.deepEqual(events, ['createApp:alice']);
});

test('DefaultZLinkActorManager adopts remote native actor ref without claiming actor location', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const owner = await locationLifecycleNode(store, 'owner-a', 'node-a');
  const remote = await locationLifecycleNode(store, 'owner-b', 'node-b');

  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return { actorId, context };
    }
  }

  const ownerNode = createMockSpotNode({
    routingId: rid('node-a'),
    createActor(actorId) {
      return { nodeRid: rid('node-a'), actorId, generation: 1n };
    }
  });
  const ownerManager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNode: ownerNode,
    locationLifecycle: owner.lifecycle
  });

  await ownerManager.create('alice', 'player').inMesh('play').submit();
  const ownedRow = await store.resolveActor({ meshName: 'play', actorId: 'alice' });
  assert.equal(ownedRow.ownerId, 'owner-a');

  const remoteManager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    nativeActorNodeProvider: () => createMockSpotNode({ routingId: rid('node-b') }),
    locationLifecycle: remote.lifecycle
  });
  const actor = await remoteManager.getOrCreateWithNativeRef(
    'alice',
    'player',
    { nodeRid: rid('node-a'), actorId: 'alice', generation: 1n }
  );

  assert.equal(actor.actorId, 'alice');
  const rowAfterRemoteAdoption = await store.resolveActor({ meshName: 'play', actorId: 'alice' });
  assert.equal(rowAfterRemoteAdoption.ownerId, 'owner-a');
  assert.equal(remoteManager.getState('alice').ownsLocation, false);
});

test('DefaultZLinkActorManager runs destroy cleanup for local actors without native refs', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      const { actorId } = context;
      return new PlayerActor(actorId, context);
    }
  }
  const node = createMockSpotNode({
    async destroyActor(actorRef) {
      events.push(`destroyNative:${actorRef.actorId}`);
    }
  });
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    actorDestroyedCleanup(actorId) {
      events.push(`cleanup:${actorId}`);
    }
  });

  const actor = await manager.getOrCreateActor('local-alice', 'player');
  assert.equal(await manager.find('local-alice'), undefined);
  assert.throws(() => actor.context.objectGeneration, /lifecycle identity is not initialized/);
  await assert.rejects(
    () => manager.getOrCreate('local-alice', 'player').inMesh('play').submit(),
    /lifecycle identity is not initialized/
  );
  await destroyToTerminal(manager, node, zlink.RoutingId.from('node-a'), actor);

  assert.equal(await manager.find('local-alice'), undefined);
  assert.deepEqual(events, ['cleanup:local-alice']);
});

test('Actor context rejects a missing incarnation instead of inventing generation one', async () => {
  const manager = createActorManager({
    actorFactories: new Map([['player', { create: (context) => ({ context }) }]])
  });
  const actor = await manager.getOrCreateActor('uninitialized', 'player');
  assert.throws(() => actor.context.objectGeneration, /lifecycle identity is not initialized/);
});

test('ZLinkEntrySpotActivation destroyActor does not invoke Entry Spot lifecycle callbacks', async () => {
  const events = [];
  class EntrySpot {
    async onCreateActor(actor) {
      events.push(`entryCreate:${actor.context.actorId}`);
    }
    async onLeaveActor(actor) {
      events.push(`entryLeave:${actor.actorId}`);
    }
  }
  const nativeSpot = {
    routingId: 'entry-stage',
    async dispose() {}
  };
  const activation = new framework.ZLinkEntrySpotActivation({
    detachedTaskRunner: actorTaskRunner,
    entrySpotType: EntrySpot,
    nativeSpot,
    nativeNode: { routingId: 'node-a' },
    nodeRid: 'node-a',
    spotNodeName: 'node-a',
    entryActorRuntime: createEntryActorRuntime(
      () => undefined,
      async (_node, nodeRid, actor) => {
        events.push(`destroyHook:${nodeRid}:${actor.context.actorId}`);
      }
    )
  });

  await activation.create();
  await activation.notifyCreateActor(lifecycleActor('alice'), framework.ZLinkMessage.from({}));
  await activation.context.destroyActor(lifecycleActor('alice'));

  assert.deepEqual(events, [
    'entryCreate:alice',
    'destroyHook:node-a:alice'
  ]);
});

test('ZLinkEntrySpotActivation disposes native resources when onClosing fails', async () => {
  const events = [];
  class EntrySpot {
    async onClosing() {
      events.push('closing');
      throw new Error('entry close failed');
    }
  }
  const activation = new framework.ZLinkEntrySpotActivation({
    detachedTaskRunner: actorTaskRunner,
    entrySpotType: EntrySpot,
    nativeSpot: {
      routingId: 'entry-stage',
      async dispose() { events.push('native-dispose'); }
    },
    nativeNode: { routingId: 'node-a' },
    nodeRid: 'node-a',
    spotNodeName: 'node-a'
  });

  await activation.create();
  await activation.initialize();
  await assert.rejects(() => activation.dispose(), /entry close failed/);
  await activation.dispose();
  assert.deepEqual(events, ['closing', 'native-dispose']);
});

test('Entry actor commit keeps accepted state while stream binding retries post-commit', async () => {
  const actor = { context: { actorId: 'alice', meshName: 'play' } };
  let attempts = 0;
  let joinedSpotCleared = false;
  let installedRef;
  let remoteTargetCleared = false;
  let resolveRefreshed;
  const refreshed = new Promise((resolve) => { resolveRefreshed = resolve; });
  const state = {
    actor,
    meshName: 'play',
    nativeActorRef: { nodeRid: rid('old-node'), actorId: 'alice', generation: 4n },
    clearJoinedSpot() { joinedSpotCleared = true; },
    setNativeActorRef(actorRef) { installedRef = actorRef; }
  };
  const runtime = new ZLinkEntryActorRuntimeService({
    actorManager: () => ({ getState: () => state }),
    spotManager: () => undefined,
    spotNodeRuntime: () => ({
      primaryMeshNode: {
        status: () => ({ routingId: rid('entry-node') })
      },
      resolveMeshNode: () => ({
        status: () => ({ routingId: rid('entry-node') })
      })
    }),
    streamBindingRuntime: {
      async refreshActor(actorRef) {
        attempts++;
        if (attempts === 1) throw new Error('binding temporarily unavailable');
        resolveRefreshed(actorRef);
      }
    },
    boundSessionRelay: {
      clearRemoteActorPacketTarget(actorId) {
        remoteTargetCleared = actorId === 'alice';
      }
    }
  });

  await runtime.commitActorTransaction(actor, async () => {});
  const refreshedRef = await Promise.race([
    refreshed,
    new Promise((_, reject) => setTimeout(() => reject(new Error('binding retry timed out')), 500))
  ]);
  assert.equal(attempts, 2);
  assert.equal(joinedSpotCleared, true);
  assert.equal(remoteTargetCleared, true);
  assert.equal(String(installedRef.nodeRid), String(rid('entry-node')));
  assert.equal(refreshedRef.actorId, installedRef.actorId);
  assert.equal(refreshedRef.objectGeneration, installedRef.generation);
  assert.equal(refreshedRef.meshName, 'play');
  assert.equal(String(refreshedRef.nodeRid), String(installedRef.nodeRid));
});








test('same-node Join reports the local admission framework error through completion', async () => {
  const f = await localCoordinatorFixture({ admissionError: new framework.ZLinkFrameworkException(framework.ZLinkFrameworkErrorKind.NotFound, 'target absent') });
  await assert.rejects(() => submitDeferredActorJoin(f.actor, f.actor.context.joinSpot('stage-1')),
    ( error ) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound);
  assert.deepEqual(f.events, ['admission']);
});

test('ZLinkSpotActorDispatcher invokes send request and lifecycle handlers without fallback', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class MoveSendHandler {
    async handle(spot, actor, context, message) {
      assert.equal(spot.name, 'game');
      events.push(`send:${actor.context.actorId}:${context.packetName}:${message}`);
    }
  }
  class MoveRequestHandler {
    async handle(spot, actor, context, request) {
      assert.equal(spot.name, 'game');
      events.push(`request:${actor.context.actorId}:${context.packetName}:${request}`);
      return 'ok';
    }
  }
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime()
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'move',
      actorType: PlayerActor,
      handlerType: MoveSendHandler
    })
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Request,
      packetName: 'move',
      actorType: PlayerActor,
      handlerType: MoveRequestHandler
    });
  const actor = new PlayerActor('alice', lifecycleContext('alice'));
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry,
    spot: {
      name: 'game',
      async onJoinedActor(joinedActor) {
        events.push(`joined:game:${joinedActor.context.actorId}`);
      },
      async onLeaveActor(leftActor) {
        events.push(`left:game:${leftActor.context.actorId}`);
      },
      async onDisconnectActor(disconnectedActor) {
        events.push(`disconnected:game:${disconnectedActor.context.actorId}`);
      }
    }
  });

  await dispatcher.dispatchSend(actor, 'move', 'left');
  const reply = await dispatcher.dispatchRequest(actor, 'move', 'right');
  await dispatcher.notifyJoinActor(actor);
  await dispatcher.notifyLeaveActor(actor);
  await dispatcher.notifyDisconnectActor(actor);

  assert.equal(reply, 'ok');
  assert.deepEqual(events, [
    'send:alice:move:left',
    'request:alice:move:right',
    'joined:game:alice',
    'left:game:alice',
    'disconnected:game:alice'
  ]);
  await assert.rejects(
    () => dispatcher.dispatchRequest(actor, 'missing', 'payload'),
    (error) =>
      error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
});

test('ZLinkSpotActorDispatcher retains handler instances per actor activation', async () => {
  let creates = 0;
  let singletonGets = 0;
  class PlayerActor {
    constructor(actorId) {
      this.context = lifecycleContext(actorId);
    }
  }
  class MoveHandler {
    constructor() {
      this.id = ++creates;
    }

    async handle(_spot, _actor, _context, message) {
      return `${this.id}:${message}`;
    }
  }
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime()
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Request,
      packetName: 'move',
      actorType: PlayerActor,
      handlerType: MoveHandler
    });
  const singleton = new MoveHandler();
  creates = 0;
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry,
    spot: {},
    providerResolver: {
      get() {
        singletonGets += 1;
        return singleton;
      },
      create(type) {
        return new type();
      }
    }
  });
  const alice = new PlayerActor('alice');
  const bob = new PlayerActor('bob');

  assert.equal(await dispatcher.dispatchRequest(alice, 'move', 'one'), '1:one');
  assert.equal(await dispatcher.dispatchRequest(alice, 'move', 'two'), '1:two');
  assert.equal(await dispatcher.dispatchRequest(bob, 'move', 'one'), '2:one');
  assert.equal(creates, 2);
  assert.equal(singletonGets, 0);
});

test('spot actor dispatch rejects malformed JSON as PayloadDecodeFailed before invoking the handler', async () => {
  const errors = [];
  let handlerInvocations = 0;
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class BrokenPayloadHandler {
    async handle() {
      handlerInvocations += 1;
    }
  }
  const actor = new PlayerActor('alice');
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Send,
    packetName: 'BrokenPayload',
    actorType: PlayerActor,
    handlerType: BrokenPayloadHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry,
    resolveActor: () => actor,
    onDisconnectActor: async () => {},
    dispatchErrors: {
      flow: {
        accepts: () => false,
        flowCreationEnabled: () => false
      },
      report(error) {
        errors.push(error);
      }
    }
  });
  const header = zlink.Message.from(Buffer.from(framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Send,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    name: 'BrokenPayload',
    metadata: new Map()
  })));

  await assert.rejects(
    () => dispatch.dispatch(undefined, 'remote', 'alice', [header, zlink.Message.from(Buffer.from('{'))]),
    (error) => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
  );
  assert.equal(handlerInvocations, 0);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].reason, 'decode_error');
  assert.equal(errors[0].action, 'drop');
});

test('spot actor dispatch rejects a missing handler before payload deserialization', async () => {
  let deserializeCalls = 0;
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  const actor = new PlayerActor('alice');
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry: new framework.ZLinkSpotActorHandlerRegistryRuntime(),
    resolveActor: () => actor,
    onDisconnectActor: async () => {},
    messageSerializers: new Map([['application/x-test', {
      serialize() {
        throw new Error('serialize must not be called');
      },
      deserialize() {
        deserializeCalls += 1;
        return { decoded: true };
      }
    }]])
  });
  const header = zlink.Message.from(Buffer.from(framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Send,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    name: 'MissingPacket',
    metadata: new Map()
  })));
  const payload = zlink.Message.from(Buffer.from('{not-json'));

  await assert.rejects(
    () => dispatch.dispatch(undefined, 'remote', 'alice', [header, payload]),
    (error) => error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  assert.equal(deserializeCalls, 0);
  header.close();
  payload.close();
});

test('Remote Actor request skips only a deadline reached during the hold', async () => {
  const {
    actorRequestBudget
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const calls = [];
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class MoveHandler {
    async handle() {
      calls.push('handled');
      return 1;
    }
  }
  const actor = new PlayerActor('alice');
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Request,
    packetName: 'Move',
    actorType: PlayerActor,
    handlerType: MoveHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry,
    resolveActor: () => actor,
    onDisconnectActor: async () => {},
    admission: { lastReopenedMonotonicMs: 5000, executionAllowed: () => true }
  });
  const header = zlink.Message.from(
    Buffer.from(
      framework.encodeStreamHeader({
        kind: framework.ZLinkStreamMessageKind.Request,
        codec: framework.ZLinkStreamCodec.Json,
        flags: framework.ZLinkStreamHeaderFlags.None,
        requestSeq: 17n,
        name: 'Move',
        metadata: streamProtocol.actorRequestDeadlineMetadata(1)
      })
    )
  );
  const payload = zlink.Message.from(Buffer.from('{}'));
  const delivery = {
    origin: 'remote',
    actorId: 'alice',
    parts: [header, payload],
    returnResponse: true
  };
  try {
    const queue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
    );
    const permit = await queue.acquire(undefined, 'remote');
    permit.markApplicationQueued(0);
    const errors = [];
    await runWithApplicationJobPermit(permit, () =>
      dispatch.dispatchDelivery(undefined, {
        ...delivery,
        messageFollowOrigin: actorRequestBudget(9000n, 5000, 1000)
      })
    ).catch((error) => errors.push(error.kind));
    assert.deepEqual(errors, [framework.ZLinkFrameworkErrorKind.DeadlineExceeded]);
    assert.equal(queue.snapshot().permitsInUse, 0n);
    assert.deepEqual(calls, []);
    for (const deadline of [undefined, 4999n, 5000n, 9001n]) {
      await dispatch.dispatchDelivery(undefined, {
        ...delivery,
        messageFollowOrigin: actorRequestBudget(deadline, 5000, 1000)
      });
    }
    assert.deepEqual(calls, Array(4).fill('handled'));
  } finally {
    header.close();
    payload.close();
  }
});

test('queued bound-session Actor request reports DeadlineExceeded before handler admission', async () => {
  let handlerInvocations = 0;
  const terminalErrors = [];
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class MoveHandler {
    async handle() {
      handlerInvocations += 1;
    }
  }
  const actor = new PlayerActor('alice');
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Request,
    packetName: 'Move',
    actorType: PlayerActor,
    handlerType: MoveHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry,
    resolveActor: () => actor,
    onDisconnectActor: async () => {},
    actorErrorSender: async (_actorId, _packetName, _requestSeq, error) => {
      terminalErrors.push(error);
    }
  });
  const deadlineUnixMs = Date.now() + 20;
  const header = zlink.Message.from(Buffer.from(framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Request,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    requestSeq: 17n,
    name: 'Move',
    metadata: streamProtocol.actorRequestDeadlineMetadata(deadlineUnixMs)
  })));
  const payload = zlink.Message.from(Buffer.from('{}'));
  const mailbox = new ZLinkActorSerialExecutor('alice', 'room-1');
  let releaseBlocker;
  let markStarted;
  const started = new Promise(( resolve ) => { markStarted = resolve; });
  const blocked = new Promise(( resolve ) => { releaseBlocker = resolve; });

  try {
    const blocker = mailbox.execute(async () => {
      markStarted();
      await blocked;
    });
    await started;
    const queued = mailbox.execute(() => dispatch.dispatch(undefined, 'remote',
      'alice',
      [header, payload],
      false
    ));
    await new Promise(( resolve ) => setTimeout(resolve, 30));
    releaseBlocker();
    await blocker;
    assert.equal(await queued, undefined);
    assert.equal(handlerInvocations, 0);
    assert.equal(terminalErrors.length, 1);
    assert.equal(
      terminalErrors[0] instanceof framework.ZLinkFrameworkException
        ? terminalErrors[0].kind
        : undefined,
      framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
  } finally {
    header.close();
    payload.close();
    releaseBlocker?.();
    await mailbox.close();
  }
});

test('closed owner admission rejects Actor request as ShuttingDown and drops Actor send', async () => {
  let handlerInvocations = 0;
  const terminalErrors = [];
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class PacketHandler {
    async handle() {
      handlerInvocations += 1;
    }
  }
  const actor = new PlayerActor('alice');
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime()
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Request,
      packetName: 'Move',
      actorType: PlayerActor,
      handlerType: PacketHandler
    })
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'MoveOneWay',
      actorType: PlayerActor,
      handlerType: PacketHandler
    });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry,
    resolveActor: () => actor,
    onDisconnectActor: async () => {},
    admission: { executionAllowed: () => false, ownerAdmissionOpen: () => false },
    actorErrorSender: async (_actorId, _packetName, _requestSeq, error) =>
      terminalErrors.push(error)
  });
  const makeMessages = (kind, name) => [
    zlink.Message.from(
      Buffer.from(
        framework.encodeStreamHeader({
          kind,
          codec: framework.ZLinkStreamCodec.Json,
          flags: framework.ZLinkStreamHeaderFlags.None,
          requestSeq: kind === framework.ZLinkStreamMessageKind.Request ? 21n : undefined,
          name,
          metadata: new Map()
        })
      )
    ),
    zlink.Message.from(Buffer.from('{}'))
  ];
  const request = makeMessages(framework.ZLinkStreamMessageKind.Request, 'Move');
  const send = makeMessages(framework.ZLinkStreamMessageKind.Send, 'MoveOneWay');
  try {
    await dispatch.dispatch(undefined, 'remote', 'alice', request);
    assert.equal(handlerInvocations, 0);
    assert.equal(terminalErrors.length, 1);
    assert.equal(terminalErrors[0].kind, framework.ZLinkFrameworkErrorKind.ShuttingDown);
    await assert.rejects(
      () => dispatch.dispatch(undefined, 'remote', 'alice', send),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
    );
    assert.equal(handlerInvocations, 0);
    assert.equal(terminalErrors.length, 1);
  } finally {
    for (const message of [...request, ...send]) message.close();
  }
});

test('Message Follow replay keeps its captured Session route packet-scoped', async () => {
  const received = [];
  const rememberedTargets = [];
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class StateHandler {
    async handle(_spot, _actor, _context, value) {
      received.push(value);
    }
  }
  const actor = new PlayerActor('alice');
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Send,
    packetName: 'State',
    actorType: PlayerActor,
    handlerType: StateHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry,
    resolveActor: () => actor,
    onRemoteBoundSessionTarget: (_actorId, target) => rememberedTargets.push(target),
    onDisconnectActor: async () => {}
  });
  const header = zlink.Message.from(Buffer.from(framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Send,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    name: 'State',
    metadata: new Map()
  })));
  const payload = zlink.Message.from(Buffer.from('{"position":45}'));
  const actorRef = {
    nodeRid: zlink.RoutingId.from('actor-node'),
    actorId: 'alice',
    objectGeneration: 1n,
    meshName: 'play'
  };
  const context = messageFollow.createInitialActorMessageFollowContext({
    actorRef,
    ownerId: 'actor-owner',
    ownerLeaseGeneration: 1n,
    ownerNodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  }, [header, payload], false);
  const replayRef = messageFollow.attachActorMessageFollowContext(actorRef, context);
  const predecessorTarget = {
    routerChannelId: 'play.route',
    targetNodeRid: zlink.RoutingId.from('session-node'),
    spotId: zlink.RoutingId.from('session-entry'),
    bindingGeneration: 100n
  };

  try {
    await dispatch.dispatch(undefined, 'remote',
      'alice',
      [header, payload],
      false,
      predecessorTarget,
      replayRef
    );
    assert.deepEqual(received, [{ position: 45 }]);
    assert.deepEqual(rememberedTargets, []);
  } finally {
    header.close();
    payload.close();
  }
});

test('spot actor dispatch selects the decoder from the packet codec header', async () => {
  const received = [];
  let deserializeCalls = 0;
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class PackedHandler {
    async handle(_spot, _actor, _context, request) {
      received.push(request);
    }
  }
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Send,
    packetName: 'Packed',
    actorType: PlayerActor,
    handlerType: PackedHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'play' } },
    spotId: () => 'room-1',
    registry,
    resolveActor: () => new PlayerActor('alice'),
    onDisconnectActor: async () => {},
    messageSerializers: new Map([['application/x-msgpack', {
      serialize() {
        throw new Error('serialize must not be called');
      },
      deserialize(payload) {
        deserializeCalls += 1;
        return { packed: Buffer.from(payload.data()).toString('utf8') };
      }
    }]])
  });
  const header = zlink.Message.from(Buffer.from(framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Send,
    codec: framework.ZLinkStreamCodec.MessagePack,
    flags: framework.ZLinkStreamHeaderFlags.None,
    name: 'Packed',
    metadata: new Map()
  })));
  const payload = zlink.Message.from(Buffer.from('not-json'));

  await dispatch.dispatch(undefined, 'remote', 'alice', [header, payload]);

  assert.equal(deserializeCalls, 1);
  assert.deepEqual(received, [{ packed: 'not-json' }]);
  header.close();
  payload.close();
});

test('ZLinkSpotActorHandlerRegistryRuntime resolves actor packets registered without actor type', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }
  class MoveRequestHandler {
    async handle(_spot, actor, context, request) {
      events.push(`${actor.actorId}:${context.packetName}:${request}`);
      return 'ok';
    }
  }
  const actorHandlers = new framework.ZLinkSpotActorHandlerRegistryRuntime();
  const registry = new framework.DefaultZLinkSpotHandlerRegistry(actorHandlers);
  registry.actorRequest('move', MoveRequestHandler);

  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry: actorHandlers,
    spot: { name: 'game' }
  });

  assert.equal(await dispatcher.dispatchRequest(new PlayerActor('alice'), 'move', 'x'), 'ok');
  assert.deepEqual(events, ['alice:move:x']);
});

test('ZLinkSpotActorDispatcher commits actor join only when onActorJoin accepts', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  const actor = new PlayerActor('alice', lifecycleContext('alice'));
  let accept = true;
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry: new framework.ZLinkSpotActorHandlerRegistryRuntime(),
    spot: {
      async onActorJoin(actorId, request) {
        events.push(`join:${actorId}:${request.decode()}`);
        return accept
          ? { accepted: true, reply: 'accept-reply' }
          : { accepted: false, reply: 'reject-reply' };
      },
      async onJoinedActor(joinedActor) {
        events.push(`post:${joinedActor.context.actorId}`);
      }
    }
  });

  const acceptedRequest = zlink.Message.from('"accept"');
  const accepted = await dispatcher.admitActorJoin(actor, acceptedRequest, () => {
    events.push('commit:accept');
  });
  accept = false;
  const rejectedRequest = zlink.Message.from('"reject"');
  const rejected = await dispatcher.admitActorJoin(actor, rejectedRequest, () => {
    events.push('commit:reject');
  });

  assert.equal(accepted.accepted, true);
  assert.equal(accepted.reply, 'accept-reply');
  assert.equal(rejected.accepted, false);
  assert.equal(rejected.reply, 'reject-reply');
  assert.deepEqual(events, [
    'join:alice:accept',
    'commit:accept',
    'post:alice',
    'join:alice:reject'
  ]);
  acceptedRequest.close();
  rejectedRequest.close();
});

test('ZLinkSpotActorDispatcher rejects actor join by default when onActorJoin is absent', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  const actor = new PlayerActor('alice', {});
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry: new framework.ZLinkSpotActorHandlerRegistryRuntime(),
    spot: {
      async onJoinedActor(joinedActor) {
        events.push(`post:${joinedActor.actorId}`);
      }
    }
  });

  const request = zlink.Message.from('join');
  const result = await dispatcher.admitActorJoin(actor, request, () => {
    events.push('commit');
  });

  assert.equal(result.accepted, false);
  assert.equal(result.reply, undefined);
  assert.deepEqual(events, []);
  request.close();
});

test('ZLinkSpotActorDispatcher does not fallback actor requests to send handlers', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class MoveSendHandler {
    async handle(_spot, actor, context, message) {
      events.push(`send:${actor.context.actorId}:${context.packetName}:${message}`);
    }
  }
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime()
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'move',
      actorType: PlayerActor,
      handlerType: MoveSendHandler
    });
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry,
    spot: {}
  });
  const actor = new PlayerActor('alice', {});

  await assert.rejects(
    () => dispatcher.dispatchRequest(actor, 'move', 'right'),
    (error) =>
      error instanceof framework.ZLinkFrameworkException
      && error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  assert.deepEqual(events, []);
});

test('ZLinkSpotActorDispatcher keeps reply transport options internal', async () => {
  let replyOptions;
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class MoveRequestHandler {
    async handle(_spot, _actor, context, request) {
      assert.equal(context.packetName, 'move');
      assert.equal('reply' in context, false);
      return { accepted: true };
    }
  }
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime()
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Request,
      packetName: 'move',
      actorType: PlayerActor,
      handlerType: MoveRequestHandler
    });
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry,
    spot: {}
  });
  const actor = new PlayerActor('alice', {});

  const reply = await dispatcher.dispatchRequestThen(
    actor,
    'move',
    'trace-101',
    {},
    (value, options) => {
      replyOptions = options;
      return value;
    }
  );

  assert.deepEqual(reply, { accepted: true });
  assert.equal(replyOptions.compressPayload, false);
  assert.deepEqual([...replyOptions.metadata.entries()], []);
  assert.equal(framework.DefaultZLinkSpotActorReplyOptions, undefined);
});

test('ZLinkSpotActorDispatcher serializes user spot actor handlers on provided serial executor', async () => {
  const events = [];
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class MoveSendHandler {
    async handle(_spot, _actor, _context, message) {
      events.push(`handler:${message}`);
    }
  }
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime()
    .addPacket({
      kind: framework.ZLinkActorPacketKind.Send,
      packetName: 'move',
      actorType: PlayerActor,
      handlerType: MoveSendHandler
    });
  const serial = new framework.ZLinkSpotSerialTurnExecutor();
  const dispatcher = new framework.ZLinkSpotActorDispatcher({
    registry,
    spot: {},
    serial
  });
  const actor = new PlayerActor('alice', {});

  const first = serial.execute(async () => {
    events.push('spot:start');
    await new Promise((resolve) => setTimeout(resolve, 5));
    events.push('spot:end');
  });
  const send = dispatcher.dispatchSend(actor, 'move', 'left');
  await Promise.all([first, send]);

  assert.deepEqual(events, ['spot:start', 'spot:end', 'handler:left']);
});

async function locationLifecycleNode(store, ownerId, nodeRid) {
  const runtime = new framework.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: store
    },
    ownerId,
    now: () => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)),
    setTimer() {
      return 0;
    },
    clearTimer() {}
  });
  await runtime.start(rid(nodeRid));
  return {
    runtime,
    lifecycle: new framework.ZLinkLocationLifecycle(runtime, store, 'play')
  };
}

function rid(value) {
  return zlink.RoutingId.from(value);
}

function createMockSpotNode(overrides) {
  let nextOperation = 1n;
  const completions = new Map();
  const node = {
    routingId: 'node-a',
    setRoutingId() {},
    setRouterBind() {},
    setPubBind() {},
    attachDiscovery() {},
    connectPeer() {},
    disconnectPeer() {},
    createSpot() { throw new Error('not used'); },
    getOrCreateSpot() { throw new Error('not used'); },
    status() {
      return {
        routingId: this.routingId instanceof zlink.RoutingId
          ? this.routingId
          : rid(String(this.routingId)),
        lifecycleGeneration: 1n
      };
    },
    peers() { return []; },
    subjects() { return []; },
    entrySpot() { throw new Error('not used'); },
    createActor(actorId) {
      return { nodeRid: 'node-a', actorId, generation: 1n };
    },
    actorLookup() {
      return undefined;
    },
    joinActor() {
      throw new Error('not used');
    },
    joinActorEntrySpot() {
      throw new Error('not used');
    },
    leaveActor() {
      const operationId = { high: 0n, low: nextOperation++ };
      completions.set(operationId.low, {
        terminalResult: 0,
        failureCode: 0,
        operationKind: 8,
        kindData: null,
        parts: []
      });
      return operationId;
    },
    destroyActor() {
      throw new Error('not used');
    },
    sendActorBoundSession() {
      throw new Error('not used');
    },
    closeActorBoundSession() {
      throw new Error('not used');
    },
    async dispose() {},
    nativeInstance: {},
    ...overrides
  };
  node.completionTable = {
    async submit(operation) {
      const operationId = operation();
      const completion = completions.get(operationId.low);
      if (completion === undefined) throw new Error(`missing completion ${operationId.low}`);
      completions.delete(operationId.low);
      return completion;
    }
  };
  node.joinActorSpot ??= (actor, targetNodeRid, targetSpotId, _targetGeneration, request, timeoutMs) => {
    const operationId = { high: 0n, low: nextOperation++ };
    const submitted = node.joinActor(
      actor,
      targetNodeRid,
      targetSpotId,
      request,
      (result, parts) => {
        completions.set(operationId.low, legacyJoinCompletion(result, parts, targetSpotId));
      },
      timeoutMs
    );
    if (!submitted) throw new Error('formal actor join submit failed');
    return operationId;
  };
  if (node.canonicalJoin === true) {
    node.joinActorSpotCanonical ??= (
      actor,
      targetNodeRid,
      targetSpotId,
      targetGeneration,
      request,
      _actorFence,
      _local,
      timeoutMs
    ) => node.joinActorSpot(
      actor,
      targetNodeRid,
      targetSpotId,
      targetGeneration,
      request,
      timeoutMs
    );
  }
  const legacyJoinActorEntrySpot = node.joinActorEntrySpot.bind(node);
  node.joinActorEntrySpot = (actor, targetNodeRid, request, timeoutMs) => {
    const operationId = { high: 0n, low: nextOperation++ };
    const submitted = legacyJoinActorEntrySpot(
      actor,
      targetNodeRid,
      request,
      (result, parts) => {
        completions.set(operationId.low, legacyJoinCompletion(result, parts, result.joinedSpotId ?? null));
      },
      timeoutMs
    );
    if (!submitted) throw new Error('formal entry actor join submit failed');
    return operationId;
  };
  return node;
}

function legacyJoinCompletion(result, parts, spotId) {
  return {
    terminalResult: result.result,
    failureCode: result.failureCode ?? (result.result === 0 ? code.none : code.actorRouteNotFound),
    operationKind: 7,
    kindData: {
      kind: 'actorJoinCompletion',
      joinResult: result.joinResultCode === 0 || result.joinResultCode === 7 ? 0 : 1,
      actor: result.actor,
      location: {
        actor: result.actor,
        spotId,
        spotGeneration: 1n,
        membershipEpoch: result.joinEpoch ?? 1n
      }
    },
    parts
  };
}

function foundBlob(bytes) {
  const storeNow = new Date();
  return {
    kind: 'found',
    bytes: Buffer.from(bytes),
    expiresAt: new Date(storeNow.getTime() + 60_000),
    storeNow
  };
}

function missingBlob() {
  return {
    kind: 'missing',
    storeNow: new Date()
  };
}

async function localCoordinatorFixture({ entry = false, admissionError } = {}) {
  const events = [];
  const actorRef = { nodeRid: 'node-a', actorId: 'alice', generation: 1n };
  let location = { actor: actorRef, spotId: entry ? 'stage-1' : 'node-a', spotGeneration: 1n, membershipEpoch: 1n };
  const target = { routerChannelId: 'play', targetNodeRid: 'node-a', spotId: entry ? 'node-a' : 'stage-1', spotKind: entry ? framework.ZLinkSpotKind.Entry : framework.ZLinkSpotKind.User, targetSpotGeneration: 1n, targetNodeGeneration: 1n, authorityOwnerGeneration: 2n, ownerLeaseGeneration: 3n, authorityStoreVersion: 'ready' };
  const node = createMockSpotNode({
    actorLookup() { return location; },
    entrySpot() {
      return { routingId: 'node-a', status() { return { lifecycleGeneration: 1n }; } };
    },
    restoreActorAuthority(_id, _type, _generation, _owner, spotId, spotGeneration, membershipEpoch) {
      events.push('membership');
      const entry = spotId === undefined ? this.entrySpot() : undefined;
      location = {
        actor: actorRef,
        spotId: entry?.routingId ?? spotId,
        spotGeneration: entry?.status().lifecycleGeneration ?? spotGeneration,
        membershipEpoch
      };
      return actorRef;
    }
  });
  class PlayerFactory { create(context) { return { context }; } }
  const manager = createActorManager({
    actorFactories: new Map([['player', PlayerFactory]]),
    joinCoordinator: new framework.ZLinkActorNativeJoinCoordinator({
      node, completionTableProvider: () => node.completionTable,
      reportSourceLeaveError(error) { throw error; },
      spotRouteResolver: { async resolve() { return target; } },
      entrySpotIdProvider: () => 'node-a',
      locationLifecycle: { async commitActorMembership() { events.push('store'); } },
      async localSpotJoin(_spot, _actor, _request, commit) {
        events.push('admission');
        if (admissionError) throw admissionError;
        await commit({});
        events.push('joined');
        return { accepted: true, reply: zlink.Message.from(JSON.stringify('joined')) };
      },
      async localEntryJoin() { events.push('joined'); }
    })
  });
  const actor = await manager.getOrCreateActor('alice', 'player');
  if (entry) manager.getState('alice').setJoinedSpot('stage-1');
  return { actor, manager, events, target, location: () => location };
}

function createEntryActorRuntime(resolveActor, destroyActor = async () => {}) {
  return {
    resolveActor,
    async commitActorTransaction(_actor, onJoined) { await onJoined(); },
    destroyActor,
  };
}


test('discardCreatedActor cleans metrics, execution tracking, and Entry Spot activation', async () => {
  const {
    METRIC_NAMES
  } = require('../../packages/framework/dist/runtime/diagnostics/runtime-metrics');
  const metricChanges = [];
  const tracked = [];
  const forgotten = [];
  const discardedActivations = [];
  const destroyedCleanups = [];
  const destroyedNativeRefs = [];

  class RollbackFactory {
    create(context) {
      return { context };
    }
  }

  const nativeNode = createMockSpotNode({
    async destroyActor(ref) {
      destroyedNativeRefs.push(ref);
    }
  });

  const manager = createActorManager({
    actorFactories: new Map([['player', RollbackFactory]]),
    actorMeshNameProvider: () => 'play',
    nativeActorNode: nativeNode,
    metrics: {
      change(name, value) {
        metricChanges.push([name, value]);
      }
    },
    locationLifecycle: {
      trackExecution(actor) {
        tracked.push(actor);
      },
      bindActorExecution() {},
      forgetExecution(actor) {
        forgotten.push(actor);
      }
    },
    discardActorActivation(actor, error) {
      discardedActivations.push({ actor, error });
    },
    actorDestroyedCleanup(actorId) {
      destroyedCleanups.push(actorId);
    }
  });

  const createdRef = { nodeRid: 'node-a', actorId: 'actor-rollback', generation: 7n };
  const result = await manager.createReservedActorResult(
    'actor-rollback',
    'player',
    undefined,
    undefined,
    () => createdRef
  );
  assert.equal(result.status, 'created');
  const createdActor = manager.getState('actor-rollback').actor;
  assert.notEqual(createdActor, undefined);

  const netActorCount = () =>
    metricChanges
      .filter(([name]) => name === METRIC_NAMES.ActorCount)
      .reduce((sum, [, delta]) => sum + delta, 0);
  assert.equal(netActorCount(), 1);

  await manager.discardCreatedActor('actor-rollback', 7n);

  assert.equal(destroyedNativeRefs.length, 1);
  assert.equal(destroyedNativeRefs[0].generation, 7n);
  assert.deepEqual(destroyedCleanups, ['actor-rollback']);
  assert.equal(netActorCount(), 0);
  assert.deepEqual(forgotten, [createdActor]);
  assert.equal(discardedActivations.length, 1);
  assert.equal(discardedActivations[0].actor, createdActor);
  assert.equal(manager.getState('actor-rollback'), undefined);
  assert.equal(manager.activeActorCount('play'), 0);

  // Repeated rollback is a no-op and does not decrement zlink.actor.count twice.
  await manager.discardCreatedActor('actor-rollback', 7n);
  assert.equal(netActorCount(), 0);
});

test('discardCreatedActor does not remove a newer Actor created concurrently for the same id', async () => {
  const {
    METRIC_NAMES
  } = require('../../packages/framework/dist/runtime/diagnostics/runtime-metrics');
  const metricChanges = [];
  const netActorCount = () =>
    metricChanges
      .filter(([name]) => name === METRIC_NAMES.ActorCount)
      .reduce((sum, [, delta]) => sum + delta, 0);

  class RaceFactory {
    create(context) {
      return { context };
    }
  }

  // Case A: stale discard arrives while a new creation is waiting before setNativeActorRef (nativeActorRef === undefined).
  let releaseAcquire;
  const acquireEntered = new Promise((resolve) => {
    releaseAcquire = resolve;
  });
  let continueAcquire;
  const acquireGate = new Promise((resolve) => {
    continueAcquire = resolve;
  });
  let destroyCalls = 0;
  const managerA = createActorManager({
    actorFactories: new Map([['player', RaceFactory]]),
    actorMeshNameProvider: () => 'play',
    nativeActorNode: createMockSpotNode({
      async destroyActor() {
        destroyCalls += 1;
      }
    }),
    metrics: {
      change(name, value) {
        metricChanges.push([name, value]);
      }
    },
    activationAdmission: {
      async acquire() {
        releaseAcquire();
        await acquireGate;
        return () => {};
      }
    }
  });

  const creatingA = managerA.createReservedActorResult(
    'actor-race-a',
    'player',
    undefined,
    undefined,
    () => ({ nodeRid: 'node-a', actorId: 'actor-race-a', generation: 2n })
  );
  await acquireEntered;
  assert.equal(managerA.getState('actor-race-a')?.nativeActorRef, undefined);
  await managerA.discardCreatedActor('actor-race-a', 1n);
  continueAcquire();
  const resultA = await creatingA;
  assert.equal(resultA.status, 'created');
  assert.equal(destroyCalls, 0);
  assert.equal(managerA.getState('actor-race-a')?.nativeActorRef?.generation, 2n);
  assert.equal(netActorCount(), 1);

  // Case B: while discardCreatedActor awaits destroyActor, a replacement state is registered for the same id.
  metricChanges.length = 0;
  let markDestroyEntered;
  const destroyEntered = new Promise((resolve) => {
    markDestroyEntered = resolve;
  });
  let finishDestroy;
  const destroyGate = new Promise((resolve) => {
    finishDestroy = resolve;
  });
  let discardExecutionCallback;
  const managerB = createActorManager({
    actorFactories: new Map([['player', RaceFactory]]),
    actorMeshNameProvider: () => 'play',
    nativeActorNode: createMockSpotNode({
      async destroyActor() {
        markDestroyEntered();
        await destroyGate;
      }
    }),
    metrics: {
      change(name, value) {
        metricChanges.push([name, value]);
      }
    },
    locationLifecycle: {
      confirmAuthority() {},
      trackExecution(_actor, _isReady, onDiscard) {
        discardExecutionCallback = onDiscard;
      },
      bindActorExecution() {},
      forgetExecution() {}
    }
  });

  const first = await managerB.createReservedActorResult(
    'actor-race-b',
    'player',
    undefined,
    undefined,
    () => ({ nodeRid: 'node-a', actorId: 'actor-race-b', generation: 1n })
  );
  assert.equal(first.status, 'created');
  managerB.adoptCreatedAuthority('actor-race-b', {
    authorityOwnerGeneration: 1n,
    objectGeneration: 1n
  });
  assert.equal(netActorCount(), 1);

  const discarding = managerB.discardCreatedActor('actor-race-b', 1n);
  await destroyEntered;

  // Simulate lease-loss detaching generation 1 and a new generation 2 Actor being created for the same id.
  await discardExecutionCallback(new Error('lease ended'));
  assert.equal(managerB.getState('actor-race-b'), undefined);
  assert.equal(netActorCount(), 0);

  const second = await managerB.createReservedActorResult(
    'actor-race-b',
    'player',
    undefined,
    undefined,
    () => ({ nodeRid: 'node-a', actorId: 'actor-race-b', generation: 2n })
  );
  assert.equal(second.status, 'created');
  assert.equal(netActorCount(), 1);

  finishDestroy();
  await discarding;

  assert.equal(managerB.getState('actor-race-b')?.nativeActorRef?.generation, 2n);
  assert.equal(netActorCount(), 1);
});
