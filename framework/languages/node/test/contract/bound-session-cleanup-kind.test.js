const assert = require('node:assert/strict');
const test = require('node:test');
const { destroyToTerminal } = require('../helpers/actor-destroy-terminal');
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

const {
  resolveLifecycleHandler
} = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');

const {
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const actorId = 'player';
const actorType = 'Player';

async function fixture({ reject = false, routePresent = false } = {}) {
  const restoreError = new Error('Transfer restore failed');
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
    discardRelocatedActor: (actor) => registry.destroyActor(actor),
    sendActorBoundSession(actor, generation) {
      assert.equal(actor.actorId, actorId);
      assert.equal(generation, 2n);
      attempts.push('native send');
      return 0;
    },
    closeActorBoundSession(actor, generation) {
      assert.equal(actor.actorId, actorId);
      assert.equal(generation, 2n);
      attempts.push('native close');
    }
  };
  const completions = {
    async submit(operation) {
      operation();
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        parts: []
      };
    }
  };
  let manager;
  let bound;
  let discard;
  const attempts = [];
  const routes = new ZLinkActorSessionBindingRegistry();
  const frames = new ZLinkStreamFrameMessageFactory({});
  const service = new ZLinkBoundSessionService(routes, frames, {
    transport: {
      async disconnect(id, { bindingToken }) {
        assert.equal(id, actorId);
        assert.equal(bindingToken, 'binding');
        attempts.push('stream close');
      }
    }
  });
  if (routePresent) {
    const submit = async () => {
      attempts.push('stream');
      return { status: 'submitted' };
    };
    const context = {
      routingId: 'session',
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
      async submitLocalBoundSession(...args) {
        attempts.push('local submit');
        return await service.submitLocalBoundSession(...args);
      },
      async sendBoundSession(...args) {
        attempts.push('fallback send');
        return await service.sendBoundSession(...args);
      },
      async disconnectBoundSession(...args) {
        attempts.push('fallback disconnect');
        return await service.disconnectBoundSession(...args);
      },
      createJsonFrameMessage: frames.createJsonFrameMessage.bind(frames),
      sendNativeBoundSession: service.sendNativeBoundSession.bind(service),
      disconnectNativeBoundSession: service.disconnectNativeBoundSession.bind(service),
      unbindActor: (id) => routes.unbindActor(id)
    },
    routeTransport: {
      submitInfrastructure() {
        attempts.push('routed submit');
        return { status: 'submitted' };
      }
    },
    actorTransferRegistry: {
      async restore() { throw restoreError; }
    },
    boundSessionRoute: (sessionNodeRid) => ({
      routerChannelId: 'mesh',
      targetNodeRid: sessionNodeRid,
      spotId: 'entry'
    }),
    actorPacketTargetForState: () => undefined,
    createLocationSpotRouteResolver: () => undefined,
    shutdownSignal: () => undefined,
    invalidateActorRoute() {},
    meshNode: () => statefulNode,
    meshCompletions: () => completions,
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
    forgetDestroyedActorRef() {},
    rememberDestroyedActorRef() {},
    notifyEntrySpotActorCreated: async () => ({ accepted: !reject })
  };
  const factory = new ZLinkActorRuntimeOptionsFactory(options);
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
    registry,
    routes,
    restoreError,
    bound: () => bound,
    attempts,
    discard: () => discard(new Error('Location owner was fenced'))
  };
}

const transferState = () => ZLinkMessage.fromEncoded(ZLinkEncodedPayload.from(Buffer.alloc(0)));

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
  'relocation-transfer-restore-failure': {
    expected: 'NotFound',
    async finish({ manager, restoreError }) {
      await assert.rejects(
        manager.prepareRelocationActor(actorId, actorType, 1n, 2n, undefined, 0n, 1n, undefined, {
          adapterKey: 'adapter',
          state: transferState()
        }),
        (error) => error === restoreError
      );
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
      await manager.completeRelocationSource(source);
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
      await destroyToTerminal(manager, statefulNode, 'source', actor);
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
      const kind = await publicKind(invoke(bound));
      t.diagnostic(`public kind=${kind}`);
      assert.equal(kind, scenario.expected);
      if (path === 'current-binding-absent') {
        assert.deepEqual(runtime.attempts, [
          operation === 'disconnect' ? 'fallback disconnect' : 'local submit'
        ]);
      } else {
        assert.deepEqual(runtime.attempts, []);
      }
    });
  }
}
async function publicKind(result) {
  return await result.then(
    () => 'Submitted',
    (error) => {
      assert.equal(typeof error.kind, 'number', error.stack);
      return ZLinkFrameworkErrorKind[error.kind];
    }
  );
}

for (const [operation, invoke] of Object.entries(operations)) {
  test(`failed materialization followed by ActorId reuse / ${operation}`, async (t) => {
    const { manager, bound, attempts, restoreError } = await fixture();
    await assert.rejects(
      manager.materializeTransferredActor(actorId, actorType, 'adapter', transferState()),
      (error) => error === restoreError
    );
    const rejectedBoundSession = bound();
    const state = manager.getState(actorId);
    const { actor } = await manager.materializeTransferredActor(
      actorId, actorType, undefined, transferState()
    );
    assert.equal(manager.getState(actorId), state);
    assert.notEqual(actor.context.boundSession, rejectedBoundSession);
    const kind = await publicKind(invoke(rejectedBoundSession));
    t.diagnostic(`public kind=${kind}`);
    assert.equal(kind, 'NotFound');
    assert.deepEqual(attempts, []);
    assert.equal(await publicKind(invoke(actor.context.boundSession)), 'InvalidOperation');
  });

  test(`standalone source retires before handler disposal / ${operation}`, async (t) => {
    const { manager, routes, attempts } = await fixture({ routePresent: true });
    const { actor } = await manager.createReservedActorResult(actorId, actorType);
    let entered;
    let release;
    const disposing = new Promise((resolve) => { entered = resolve; });
    const finishDisposal = new Promise((resolve) => { release = resolve; });
    class Handler {
      async dispose() {
        entered();
        await finishDisposal;
      }
    }
    await resolveLifecycleHandler(actor, Handler);
    const completion = manager.completeRelocationSource(manager.getState(actorId));
    try {
      await disposing;
      assert.ok(await routes.route(actorId));
      const kind = await publicKind(invoke(actor.context.boundSession));
      t.diagnostic(`public kind=${kind}`);
      assert.equal(kind, 'Unavailable');
      assert.deepEqual(attempts, []);
    } finally {
      release();
      await completion;
    }
  });
}

for (const [operation, invoke] of Object.entries(operations)) {
  test(`remote Session route shares the Actor owner fence / ${operation}`, async () => {
    const { manager, registry, attempts, discard } = await fixture();
    const { actor } = await manager.createReservedActorResult(actorId, actorType);
    const state = manager.getState(actorId);
    state.markLocationOwned();
    registry.installSessionBinding({
      actor: state.nativeActorRef,
      sessionOwnerNodeRid: 'remote-session-owner',
      sessionRid: 'remote-session',
      sessionOwnerNodeGeneration: 1n,
      sessionOwnerId: 'owner',
      sessionOwnerLeaseGeneration: 1n,
      bindingGeneration: 2n
    });

    const unreliable = operation === 'unreliable';
    assert.equal(
      await publicKind(invoke(actor.context.boundSession)),
      unreliable ? 'InvalidOperation' : 'Submitted'
    );
    const submissions = unreliable
      ? []
      : operation === 'disconnect'
        ? ['native close']
        : ['native send'];
    assert.deepEqual(attempts, submissions);

    await discard();
    assert.equal(await publicKind(invoke(actor.context.boundSession)), 'Unavailable');
    assert.deepEqual(attempts, submissions);
  });
}
