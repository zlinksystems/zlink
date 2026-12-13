const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkMessage,
  ZLinkEncodedPayload
} = require('../../packages/framework/dist');
const {
  DefaultZLinkActorManager,
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/internal');
const {
  ZLinkActorRuntimeOptionsFactory
} = require('../../packages/framework/dist/runtime/host/actor-runtime-options-factory');
const {
  ZLinkBoundSessionService
} = require('../../packages/framework/dist/runtime/streams/bound-session-service');
const {
  ServiceStatefulRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-registry');

const {
  ZLinkActorSessionBindingRegistry
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry');
const {
  ZLinkStreamFrameMessageFactory
} = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');

const actorId = 'player';
const actorType = 'Player';

async function fixture({ reject = false, routePresent = false } = {}) {
  const refs = new Map();
  const registry = new ServiceStatefulRegistry('source', 1n);
  const entry = registry.createEntrySpot().ref;
  const statefulNode = {
    status: () => ({ routingId: 'source' }),
    actorLookup: () => undefined,
    actorSessionBinding: (actor) => registry.binding(actor),
    createActor: (id) => registry.createActor(id, actorType).ref,
    restoreActorAuthority: (id, type, generation, owner, spotId, spotGeneration, epoch) =>
      registry.restoreActor(
        { actorId: id, nodeRid: 'source', generation },
        type,
        spotId === undefined ? entry : { spotId, generation: spotGeneration },
        epoch,
        owner
      ).ref,
    destroyActor: (actor) => registry.destroyActor(actor),
    discardRelocatedActor: (actor) => registry.destroyActor(actor)
  };
  const completions = {
    async submit(operation) {
      operation();
      return { terminalResult: 0, failureErrno: 0, parts: [] };
    }
  };
  let manager;
  let bound;
  let discard;
  let submissions = 0;
  const routes = new ZLinkActorSessionBindingRegistry();
  const service = new ZLinkBoundSessionService(routes, new ZLinkStreamFrameMessageFactory({}), {});
  if (routePresent) {
    const submit = async () => {
      submissions += 1;
      return { status: 'submitted' };
    };
    const context = {
      bindLocal() {},
      stream: { submitRaw: submit, submitUnreliableFrame: submit }
    };
    await routes.bind(
      context,
      { actorId, ref: { actorId, nodeRid: 'target', objectGeneration: 1n } },
      'binding',
      undefined,
      'session'
    );
  }
  const options = {
    registration: { messageSerializers: new Map(), requestTimeoutMs: 1000 },
    streamBindingRuntime: {
      submitLocalBoundSession: service.submitLocalBoundSession.bind(service),
      sendBoundSession: service.sendBoundSession.bind(service),
      disconnectBoundSession: service.disconnectBoundSession.bind(service),
      unbindActor: (id) => routes.unbindActor(id)
    },
    admission: undefined,
    metrics: undefined,
    terminateActorActivation: undefined,
    actorManager: () => manager,
    actorMeshName: () => 'mesh',
    locationLifecycle: () => ({
      bindActorExecution() {},
      trackExecution(_actor, ready, callback) {
        assert.equal(ready(), true);
        discard = callback;
      },
      forgetExecution() {}
    }),
    primaryMeshNodeOrUndefined: () => statefulNode,
    primaryMeshCompletions: () => completions,
    primaryMeshName: () => 'mesh',
    hasDestroyedActorRef: (id) => refs.has(id),
    forgetDestroyedActorRef: (id) => refs.delete(id),
    rememberDestroyedActorRef: (id, ref) => refs.set(id, ref),
    notifyEntrySpotActorCreated: async () => ({ accepted: !reject })
  };
  const factory = new ZLinkActorRuntimeOptionsFactory(
    new Proxy(options, { get: (target, key) => (key in target ? target[key] : () => undefined) })
  );
  manager = new DefaultZLinkActorManager(
    {
      ...factory.createActorManagerOptions(),
      actorFactories: new Map([
        [
          actorType,
          {
            create(context) {
              bound = context.boundSession;
              return { context };
            }
          }
        ]
      ])
    },
    new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal)
  );
  return {
    manager,
    statefulNode,
    completions,
    bound: () => bound,
    submissions: () => submissions,
    discard: () => discard(new Error('Location owner was fenced'))
  };
}

const cases = {
  'creation-reject': {
    expected: 'NotFound',
    options: { reject: true },
    async finish({ manager }) {
      assert.equal(
        (await manager.createReservedActorResult(actorId, actorType)).status,
        'rejected'
      );
    }
  },
  'transferred-actor-rollback': {
    expected: 'NotFound',
    async finish({ manager }) {
      await manager.prepareRelocationActor(actorId, actorType, 1n, 2n, undefined, 0n, 1n);
      await manager.abortRelocationActor(actorId);
    }
  },
  'ownership-loss': {
    expected: 'Unavailable',
    async finish({ manager, discard }) {
      await manager.createReservedActorResult(actorId, actorType);
      manager.getState(actorId).markLocationOwned();
      await discard();
    }
  },
  'relocation-source-dispose': {
    expected: 'Unavailable',
    options: { routePresent: true },
    async finish({ manager }) {
      await manager.createReservedActorResult(actorId, actorType);
      const source = manager.getState(actorId);
      manager.detachRelocationSource(source);
      await manager.completeCoreRelocationSource(actorId, source);
    }
  },
  'standalone-relocation-source': {
    expected: 'Unavailable',
    options: { routePresent: true },
    async finish({ manager }) {
      await manager.createReservedActorResult(actorId, actorType);
      const source = manager.getState(actorId);
      await manager.completeRelocationSource(actorId, source.nativeActorRef);
    }
  },
  'coordinator-transferred-actor-rollback': {
    expected: 'NotFound',
    async finish({ manager }) {
      const state = ZLinkMessage.fromEncoded(ZLinkEncodedPayload.from(Buffer.alloc(0)));
      const { actor } = await manager.materializeTransferredActor(
        actorId,
        actorType,
        undefined,
        state
      );
      await manager.rollbackTransferredActor(actor);
    }
  },
  destroy: {
    expected: 'NotFound',
    async finish({ manager, statefulNode }) {
      const { actor } = await manager.createReservedActorResult(actorId, actorType);
      await manager.destroyActor(statefulNode, 'source', actor);
    }
  },
  'current-binding-absent': {
    expected: 'InvalidOperation',
    async finish({ manager }) {
      await manager.createReservedActorResult(actorId, actorType);
    }
  }
};

const operations = {
  send: (bound) => bound.send({}).packetName('Push').submit(),
  unreliable: (bound) => bound.send({}).packetName('Push').unreliable(1).submit(),
  disconnect: (bound) => bound.disconnect()
};

for (const [path, scenario] of Object.entries(cases)) {
  for (const [operation, invoke] of Object.entries(operations)) {
    test(`${path} / ${operation}`, async (t) => {
      const runtime = await fixture(scenario.options);
      await scenario.finish(runtime);
      assert.equal(
        runtime.manager.getState(actorId) !== undefined,
        path === 'current-binding-absent'
      );
      const bound = runtime.bound();
      assert.ok(bound);
      const kind = await invoke(bound).then(
        () => 'Submitted',
        (error) => {
          assert.equal(typeof error.kind, 'number', error.stack);
          return ZLinkFrameworkErrorKind[error.kind];
        }
      );
      t.diagnostic(`public kind=${kind}`);
      assert.equal(kind, scenario.expected);
      assert.equal(runtime.submissions(), 0);
    });
  }
}
test('Session owner fences the retired source on the committed binding', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const source = { nodeRid: 'source', objectGeneration: 1n, bindingGeneration: 2n };
  const target = { ...source, nodeRid: 'target' };
  const actor = { actorId, ref: { actorId, ...source } };
  const context = { bindLocal() {} };
  const sessionRid = 'session';
  const token = 'binding-token';
  await registry.bind(context, actor, token, undefined, sessionRid);
  const previous = await registry.route(actorId);
  assert.equal(await registry.routeForSessionBinding(actorId, sessionRid, 2n, source), previous);

  await registry.replace(previous, context, actor, token, undefined, sessionRid, () => {
    actor.ref = { actorId, ...target };
  });
  const current = await registry.route(actorId);
  assert.equal(await registry.routeForSessionBinding(actorId, sessionRid, 2n, source), undefined);
  assert.equal(await registry.routeForSessionBinding(actorId, sessionRid, 2n, target), current);

  const submit = async () => 'submitted';
  assert.equal(await registry.submitCurrent(actorId, token, submit, source), undefined);
  assert.equal(await registry.submitCurrent(actorId, token, submit, target), 'submitted');
});
