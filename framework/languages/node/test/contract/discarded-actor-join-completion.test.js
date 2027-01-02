'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');

const { Message } = require('@zlink-systems/zlink');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotKind
} = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const { ZLinkLocationRuntime } = require('../../packages/framework/dist/runtime/locations/runtime');
const {
  runActorHandlerWithDeferredJoins
} = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  ZLinkHostServiceRelocationRuntime,
  classifyPreReadyUnknownActorJoinFailure
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  encodeActorAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  messageFlowDelivery
} = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function createDiscardedJoinHarness(t) {
  let now = 1_000;
  const storeNow = () => new Date(now);
  const provider = createEmptyInMemoryLocationStoreForTesting(storeNow);
  const repository = new internal.ZLinkLocationStoreRepository(
    provider,
    storeNow,
    undefined,
    () => now,
    100
  );
  const runtime = new ZLinkLocationRuntime({
    ownerId: 'owner-discarded-join',
    stores: {
      locationStore: repository,
      authorityStore: repository,
      peerStore: repository,
      spotStore: repository,
      actorStore: repository,
      routeStore: repository,
      ownerLeaseStore: repository,
      meshNodeStore: repository
    },
    options: {
      ownerLeaseTtlMs: 1_000,
      ownerLeaseRenewIntervalMs: 250,
      ownerLeaseFencingMarginMs: 100
    },
    now: () => new Date(now),
    monotonicNowMs: () => now,
    setTimer: () => ({ dispose() {} })
  });
  await runtime.start('owner-discarded-join');
  t.after(async () => {
    await runtime.stop();
  });
  const lifecycle = new internal.ZLinkLocationLifecycle(
    runtime,
    repository,
    'mesh',
    repository,
    repository
  );
  t.after(() => lifecycle.dispose());

  const completions = [];
  const flowErrors = [];
  const joinEntered = deferred();
  const releaseJoin = deferred();
  let activeJoinOperationId;
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-1', generation: 1n };

  const coordinator = {
    messageFlow: () => ({
      begin: () => ({
        trace: (event) => {
          flowErrors.push(event);
        }
      })
    }),
    async joinSpot(_actor, _state, _spotId, _request, _timeoutMs, _signal, operationId) {
      activeJoinOperationId = operationId;
      joinEntered.resolve();
      const outcome = await releaseJoin.promise;
      if (outcome === 'accepted') {
        return { accepted: true, actor: actorRef, reply: Message.from('ok') };
      }
      if (outcome === 'rejected') {
        return { accepted: false, reply: Message.from('no') };
      }
      if (outcome === 'failed') {
        throw new Error('Controlled Join failure.');
      }
      if (outcome === 'canceled') {
        const error = new Error('Controlled Join cancellation.');
        error.name = 'AbortError';
        throw error;
      }
      throw new Error(`Unknown outcome: ${outcome}`);
    },
    async joinEntrySpot() {
      throw new Error('Unexpected Entry Spot join');
    }
  };

  class JoinActor {
    constructor(context) {
      this.context = context;
    }

    async onJoinCompleted(completion) {
      completions.push(completion);
    }
  }

  const actors = new internal.DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'JoinActor',
          {
            async create(context) {
              return new JoinActor(context);
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => 'node-a',
      joinCoordinator: coordinator,
      locationLifecycle: lifecycle
    },
    {
      runDetached(_name, task) {
        void Promise.resolve().then(task);
      }
    }
  );

  const created = await actors.createReservedActorResult(
    'actor-1',
    'JoinActor',
    undefined,
    undefined,
    actorRef
  );
  assert.equal(created.status, 'created');
  const state = actors.getState('actor-1');
  assert.ok(state);
  state.markLocationOwned();

  return {
    actors,
    actor: created.actor,
    actorRef: {
      actorId: 'actor-1',
      objectGeneration: 1n,
      meshName: 'mesh',
      nodeRid: 'node-a'
    },
    state,
    lifecycle,
    completions,
    flowErrors,
    joinEntered,
    releaseJoin,
    get activeJoinOperationId() {
      return activeJoinOperationId;
    },
    async loseLeaseAndReclaim() {
      const lostGeneration = runtime.currentOwnerToken.leaseGeneration;
      now += 2_000;
      await runtime.renewOwnerLeaseOnce();
      assert.notEqual(runtime.currentOwnerToken.leaseGeneration, lostGeneration);
    }
  };
}

for (const outcome of ['accepted', 'rejected', 'failed', 'canceled']) {
  test(`Location runtime §5.1: discard before Join completion omits onJoinCompleted (${outcome})`, async (t) => {
    const h = await createDiscardedJoinHarness(t);

    const joinTask = runActorHandlerWithDeferredJoins(() => {
      h.actor.context.joinSpot('room-1').defer();
    });
    await h.joinEntered.promise;

    await h.loseLeaseAndReclaim();
    assert.equal(h.state.actor, undefined);

    h.releaseJoin.resolve(outcome);
    await joinTask;

    assert.equal(h.completions.length, 0);
    assert.equal(h.flowErrors.length, 0);
    assert.equal(h.state.hasPendingMembershipTransition, false);
  });

  test(`Location runtime §5.1: Join completion before discard invokes onJoinCompleted once (${outcome})`, async (t) => {
    const h = await createDiscardedJoinHarness(t);

    const joinTask = runActorHandlerWithDeferredJoins(() => {
      h.actor.context.joinSpot('room-1').defer();
    });
    await h.joinEntered.promise;

    h.releaseJoin.resolve(outcome);
    await joinTask;

    assert.equal(h.completions.length, 1);
    const expectedStatus =
      outcome === 'accepted' ? 'accepted' : outcome === 'rejected' ? 'rejected' : 'failed';
    assert.equal(h.completions[0].status, expectedStatus);
    assert.equal(h.state.hasPendingMembershipTransition, false);

    await h.loseLeaseAndReclaim();
    assert.equal(h.state.actor, undefined);
    assert.equal(h.completions.length, 1);
  });
}

test('Location runtime §5.1: latched execution loss suppresses onJoinCompleted before actorValue is cleared', async (t) => {
  const h = await createDiscardedJoinHarness(t);

  const joinTask = runActorHandlerWithDeferredJoins(() => {
    h.actor.context.joinSpot('room-1').defer();
  });
  await h.joinEntered.promise;

  // While moving, steadyReady() is false so clearAfterDestroy() is deferred, but execution loss
  // is latched immediately in the location runtime.
  h.state.beginMove(h.activeJoinOperationId);
  try {
    await h.loseLeaseAndReclaim();
    assert.equal(h.state.actor, h.actor);
    assert.equal(h.lifecycle.executionDecision(h.actor), 'lost');

    h.releaseJoin.resolve('accepted');
    await joinTask;

    assert.equal(h.completions.length, 0);
    assert.equal(h.flowErrors.length, 0);
  } finally {
    h.state.endMove();
  }
  assert.equal(h.state.hasPendingMembershipTransition, false);
});

for (const status of ['accepted', 'failed']) {
  test(`Location runtime §5.1: transferred Actor discard before mailbox turn omits onJoinCompleted (${status})`, async (t) => {
    const h = await createDiscardedJoinHarness(t);
    const transfer = new ZLinkActorTransferRuntime({
      actorManager: () => h.actors
    });
    const operationId = { high: 1n, low: status === 'accepted' ? 2n : 3n };
    const accepted = transfer.prepareDeferredJoinAccepted(
      'actor-1',
      operationId,
      h.actorRef,
      Buffer.alloc(0)
    );
    const completion =
      status === 'accepted'
        ? accepted
        : { ...accepted, status: 'failed', kind: ZLinkFrameworkErrorKind.InternalFailure };

    const mailboxEntered = deferred();
    const releaseMailbox = deferred();
    const delivery = transfer.deliverDeferredJoinCompletion(
      completion,
      h.actor,
      h.actorRef,
      async (operation) => {
        mailboxEntered.resolve();
        await releaseMailbox.promise;
        await operation();
      }
    );

    await mailboxEntered.promise;
    await h.loseLeaseAndReclaim();
    releaseMailbox.resolve();
    await delivery;

    assert.equal(h.completions.length, 0);
  });

  test(`Location runtime §5.1: transferred Actor delivery before discard invokes onJoinCompleted once (${status})`, async (t) => {
    const h = await createDiscardedJoinHarness(t);
    const transfer = new ZLinkActorTransferRuntime({
      actorManager: () => h.actors
    });
    const operationId = { high: 1n, low: status === 'accepted' ? 4n : 5n };
    const accepted = transfer.prepareDeferredJoinAccepted(
      'actor-1',
      operationId,
      h.actorRef,
      Buffer.alloc(0)
    );
    const completion =
      status === 'accepted'
        ? accepted
        : { ...accepted, status: 'failed', kind: ZLinkFrameworkErrorKind.InternalFailure };

    await transfer.deliverDeferredJoinCompletion(
      completion,
      h.actor,
      h.actorRef,
      async (operation) => await operation()
    );
    assert.equal(h.completions.length, 1);
    assert.equal(h.completions[0].status, status);

    await h.loseLeaseAndReclaim();
    assert.equal(h.completions.length, 1);
  });
}

async function runSourcePreservedCoordinatorRecovery(
  t,
  {
    discardBeforeRecovery,
    sendControlOverride,
    sendRelocationStateChunksOverride,
    deadlineAtMs,
    realSettleSourceAuthority = false,
    holdPreserve = false
  }
) {
  const h = await createDiscardedJoinHarness(t);
  const diagnostics = [];
  t.mock.method(messageFlowDelivery(), 'submit', (_lease, record) => {
    diagnostics.push(record);
  });
  let claimReleased = 0;
  let sourceAborted = 0;
  let preserveCalls = 0;
  const preserveStarted = deferred();
  const releasePreserve = deferred();
  h.state.setJoinedSpot('entry', undefined, 1n, 1n);

  const key = encodeAuthorityKey('actor', 'actor-1');
  let currentAuthority = {
    kind: 'snapshot',
    key,
    storeVersion: { value: 'source-version' },
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    payload: encodeActorAuthorityPayload({
      state: 'ready',
      stableType: 'JoinActor',
      actorId: 'actor-1',
      currentSpotId: 'entry',
      currentSpotGeneration: 1n,
      currentSpotKind: ZLinkSpotKind.Entry,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n
    }),
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'JoinActor',
      descriptor: { meshName: 'mesh', rid: 'node-a' },
      descriptorLifecycleGeneration: 1n
    }
  };
  let authorityVersion = 1;
  const target = {
    rid: 'target',
    lifecycleGeneration: 2n,
    ownerId: 'target-owner',
    leaseGeneration: 2n,
    applicationVersion: 1n,
    entrySpotId: 'entry-target'
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    registration: {
      spotNodes: new Map([
        [
          'mesh',
          {
            actorFactoryRegistrations: {
              JoinActor: { relocation: { kind: 'recreate' } }
            }
          }
        ]
      ])
    },
    meshNode: () => ({
      status: () => ({ routingId: 'node-a', lifecycleGeneration: 1n })
    }),
    currentOwner: () => ({ ownerId: 'source-owner', leaseGeneration: 1n }),
    actorTransfer: {
      async prepareMaintenanceSession() {
        return {
          handoffBacklog: [],
          takeRelocationRelay: () => {
            throw new Error('Relocation aborted.');
          },
          rollback: async () => {
            sourceAborted += 1;
          },
          commit: async () => {},
          discard: async () => {}
        };
      }
    },
    spotManager: () => ({
      executeActorTurn: (_mesh, _spotId, _actorId, operation) => operation(),
      formalRemoteActorAdmissions: {
        discardUnclaimedAccepted() {}
      }
    }),
    liveDescriptors: async () => [target],
    locationStore: () => ({
      async readAuthority() {
        return currentAuthority;
      },
      async readOwnerLease(ownerId) {
        return {
          kind: 'found',
          token: { ownerId, leaseGeneration: currentAuthority.ownerLeaseGeneration },
          storeNow: new Date(0),
          leaseExpiresAt: new Date(60_000)
        };
      },
      async compareExchangeAuthority(_key, _expectedVersion, mutation) {
        if (
          mutation.generationTransition === 'preserve' &&
          mutation.relocation?.phase === 'aborted'
        ) {
          preserveCalls += 1;
          preserveStarted.resolve();
          if (holdPreserve) {
            await releasePreserve.promise;
          }
        }
        authorityVersion += 1;
        const storeVersion = { value: `source-version-${authorityVersion}` };
        currentAuthority = {
          ...currentAuthority,
          storeVersion,
          relocation: mutation.relocation
        };
        return {
          ...currentAuthority,
          kind: 'stored',
          storeVersion,
          snapshot: currentAuthority,
          storeNow: new Date(0)
        };
      }
    })
  });
  t.after(() => runtime.dispose());
  runtime.waitForRelocationBudgetHeadroom = async () => {};
  runtime.sendRelocationStateChunks = sendRelocationStateChunksOverride ?? (async () => {});
  const recoveryEntered = deferred();
  const releaseRecovery = deferred();
  runtime.sendControl =
    sendControlOverride ??
    (async (_mesh, _targetRid, request, signal, _deadline, onSubmitted) => {
      await onSubmitted(signal);
      return {
        kind: 'ready',
        relocation: request.relocation,
        targetAttemptGeneration: request.targetAttemptGeneration,
        coordinator: request.coordinator,
        target: request.target,
        object: request.object,
        senderRole: 'target'
      };
    });
  if (!realSettleSourceAuthority) {
    runtime.settleSourceAuthority = async () => 'source';
  }
  runtime.releaseSourceAuthority = async (_envelope, _primary, onRelease) => {
    recoveryEntered.resolve();
    await releaseRecovery.promise;
    await onRelease();
    return true;
  };

  const movedPromise = runtime.relocateActorJoin({
    meshName: 'mesh',
    actor: h.actor,
    state: h.state,
    target: {
      routerChannelId: 'mesh',
      targetNodeRid: target.rid,
      targetNodeGeneration: target.lifecycleGeneration,
      spotId: 'spot-target',
      spotKind: ZLinkSpotKind.User,
      targetSpotGeneration: 1n
    },
    relocationId: '00000000-0000-0000-0000-000000000001',
    operationId: { high: 9n, low: discardBeforeRecovery ? 1n : 2n },
    completionRequested: true,
    deadlineAtMs,
    releaseClaim: () => {
      claimReleased += 1;
    }
  });
  movedPromise.catch(() => {});
  if (holdPreserve) {
    await Promise.race([
      preserveStarted.promise,
      new Promise((_, reject) =>
        setTimeout(() => reject(new Error('Timed out waiting for immediate Preserve')), 1_500)
      )
    ]);
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(h.completions.length, 0);
    assert.equal(sourceAborted, 0);
    releasePreserve.resolve();
  }
  await recoveryEntered.promise;
  if (discardBeforeRecovery) {
    await h.loseLeaseAndReclaim();
  }
  releaseRecovery.resolve();
  if (sendControlOverride === undefined && sendRelocationStateChunksOverride === undefined) {
    const moved = await movedPromise;
    await assert.rejects(moved.sourceCleanup(), /Relocation aborted\./);
  } else {
    await assert.rejects(movedPromise, (err) => err instanceof ZLinkBackendResultError);
  }

  return { h, diagnostics, claimReleased, sourceAborted, preserveCalls, runtime };
}

test('Location runtime §5.1: source-preserved Join failure omits onJoinCompleted after discard and releases claim', async (t) => {
  const { h, diagnostics, claimReleased, sourceAborted } =
    await runSourcePreservedCoordinatorRecovery(t, { discardBeforeRecovery: true });

  assert.equal(h.completions.length, 0);
  assert.equal(
    diagnostics.filter((d) =>
      String(d.marker ?? d.message ?? '').includes('source_join_preserved_after_failure')
    ).length,
    0
  );
  assert.equal(claimReleased, 1);
  assert.equal(sourceAborted, 1);
});

test('Location runtime §5.1: source-preserved Join failure before discard invokes onJoinCompleted once and releases claim', async (t) => {
  const { h, diagnostics, claimReleased, sourceAborted } =
    await runSourcePreservedCoordinatorRecovery(t, { discardBeforeRecovery: false });

  assert.equal(h.completions.length, 1);
  assert.equal(h.completions[0].status, 'failed');
  assert.equal(h.completions[0].kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
  assert.equal(
    diagnostics.filter((d) =>
      String(d.marker ?? d.message ?? '').includes('source_join_preserved_after_failure')
    ).length,
    1
  );
  assert.equal(claimReleased, 1);
  assert.equal(sourceAborted, 1);
});

test('Relocation flow §9: pre-ready connection loss preserved on source reports Unavailable even after deadline', async (t) => {
  const { h } = await runSourcePreservedCoordinatorRecovery(t, {
    discardBeforeRecovery: false,
    deadlineAtMs: performance.now() - 1_000,
    sendControlOverride: async (_mesh, _targetRid, _request, signal, _deadline, onSubmitted) => {
      await onSubmitted(signal);
      throw new ZLinkBackendResultError('request', RequestResult.NotConnected);
    }
  });
  assert.equal(h.completions.length, 1);
  assert.equal(h.completions[0].status, 'failed');
  assert.equal(h.completions[0].kind, ZLinkFrameworkErrorKind.Unavailable);
});

test('Relocation flow §9: pre-ready deadline expiry preserved on source reports DeadlineExceeded', async (t) => {
  const { h } = await runSourcePreservedCoordinatorRecovery(t, {
    discardBeforeRecovery: false,
    deadlineAtMs: performance.now() - 1_000,
    sendControlOverride: async (_mesh, _targetRid, _request, signal, _deadline, onSubmitted) => {
      await onSubmitted(signal);
      throw new ZLinkBackendResultError('request', RequestResult.TimedOut);
    }
  });
  assert.equal(h.completions.length, 1);
  assert.equal(h.completions[0].status, 'failed');
  assert.equal(h.completions[0].kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
});

test('Relocation flow §9: pre-ready chunk disconnect failing before prepare timeout reports Unavailable', async (t) => {
  const { h } = await runSourcePreservedCoordinatorRecovery(t, {
    discardBeforeRecovery: false,
    deadlineAtMs: performance.now() - 1_000,
    sendRelocationStateChunksOverride: async () => {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
    },
    sendControlOverride: async (_mesh, _targetRid, _request, signal, _deadline, onSubmitted) => {
      await onSubmitted(signal);
      throw new ZLinkBackendResultError('request', RequestResult.TimedOut);
    }
  });
  assert.equal(h.completions.length, 1);
  assert.equal(h.completions[0].status, 'failed');
  assert.equal(h.completions[0].kind, ZLinkFrameworkErrorKind.Unavailable);

  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkBackendResultError('submit', SubmitResult.NotFound)
    ),
    ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkBackendResultError('request', RequestResult.NotFound)
    ),
    ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkBackendResultError('submit', SubmitResult.NotAdmitted)
    ),
    ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NotFound, 'target missing', {
        cause: new ZLinkBackendResultError('request', RequestResult.NotFound)
      })
    ),
    ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NotFound, 'chunk target missing', {
        cause: new ZLinkBackendResultError('submit', SubmitResult.NotFound)
      })
    ),
    ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'backpressured', {
        cause: new ZLinkBackendResultError('submit', SubmitResult.Backpressured)
      })
    ),
    ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(
    classifyPreReadyUnknownActorJoinFailure(
      new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'RouteNotConnected')
    ),
    ZLinkFrameworkErrorKind.Unavailable
  );
});

test('Relocation flow §9: pre-ready connection loss starts Preserve before restore deadline and resumes only after Preserve', async (t) => {
  const { h, sourceAborted, preserveCalls } = await runSourcePreservedCoordinatorRecovery(t, {
    discardBeforeRecovery: false,
    deadlineAtMs: performance.now() + 15_000,
    realSettleSourceAuthority: true,
    holdPreserve: true,
    sendControlOverride: async (_mesh, _targetRid, _request, signal, _deadline, onSubmitted) => {
      await onSubmitted(signal);
      throw new ZLinkBackendResultError('request', RequestResult.NotConnected);
    }
  });
  assert.equal(preserveCalls, 1);
  assert.equal(sourceAborted, 1);
  assert.equal(h.completions.length, 1);
  assert.equal(h.completions[0].status, 'failed');
  assert.equal(h.completions[0].kind, ZLinkFrameworkErrorKind.Unavailable);
});

test('Relocation flow §9: after READY non-retriable cutover submit error waits for restore deadline without Preserve', async (t) => {
  const h = await createDiscardedJoinHarness(t);
  h.state.setJoinedSpot('entry', undefined, 1n, 1n);
  const key = encodeAuthorityKey('actor', 'actor-1');
  let preserveCalls = 0;
  let authorityReads = 0;
  let authorityVersion = 1;
  const firstSettlementRead = deferred();
  const stopController = new AbortController();
  const target = {
    rid: 'target',
    lifecycleGeneration: 2n,
    ownerId: 'target-owner',
    leaseGeneration: 2n,
    applicationVersion: 1n,
    entrySpotId: 'entry-target'
  };
  let currentAuthority = {
    kind: 'snapshot',
    key,
    storeVersion: { value: 'source-version-1' },
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'JoinActor',
      descriptor: { meshName: 'mesh', rid: 'node-a' },
      descriptorLifecycleGeneration: 1n
    },
    payload: encodeActorAuthorityPayload({
      state: 'ready',
      stableType: 'JoinActor',
      actorId: 'actor-1',
      currentSpotId: 'entry',
      currentSpotGeneration: 1n,
      currentSpotKind: ZLinkSpotKind.Entry,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n
    })
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    registration: {
      spotNodes: new Map([
        [
          'mesh',
          {
            actorFactoryRegistrations: {
              JoinActor: { relocation: { kind: 'recreate' } }
            }
          }
        ]
      ])
    },
    meshNode: () => ({
      status: () => ({ routingId: 'node-a', lifecycleGeneration: 1n }),
      observePeerRoute: () => ({ ready: false, generation: 1n })
    }),
    currentOwner: () => ({ ownerId: 'source-owner', leaseGeneration: 1n }),
    shutdownDeadline: () => stopController.signal,
    actorTransfer: {
      async prepareMaintenanceSession() {
        return {
          handoffBacklog: [],
          takeRelocationRelay: () => [],
          rollback: async () => {},
          commit: async () => {},
          discard: async () => {}
        };
      }
    },
    spotManager: () => ({
      executeActorTurn: (_mesh, _spotId, _actorId, fn) => fn(),
      formalRemoteActorAdmissions: {
        discardUnclaimedAccepted() {}
      }
    }),
    liveDescriptors: async () => [target],
    locationStore: () => ({
      async readAuthority() {
        authorityReads += 1;
        if (currentAuthority.relocation !== undefined) {
          firstSettlementRead.resolve();
        }
        return currentAuthority;
      },
      async readOwnerLease(ownerId) {
        return {
          kind: 'found',
          token: { ownerId, leaseGeneration: 1n },
          storeNow: new Date(0),
          leaseExpiresAt: new Date(60_000)
        };
      },
      async compareExchangeAuthority(_key, _expectedVersion, mutation) {
        if (mutation.relocation?.phase === 'aborted') {
          preserveCalls += 1;
        }
        authorityVersion += 1;
        const storeVersion = { value: `source-version-${authorityVersion}` };
        currentAuthority = {
          ...currentAuthority,
          storeVersion,
          relocation: mutation.relocation
        };
        return {
          ...currentAuthority,
          kind: 'stored',
          storeVersion,
          snapshot: currentAuthority,
          storeNow: new Date(0)
        };
      }
    })
  });
  t.after(() => runtime.dispose());
  runtime.waitForRelocationBudgetHeadroom = async () => {};
  runtime.sendRelocationStateChunks = async () => {};
  runtime.sendControl = async (_mesh, _targetRid, request, signal, _deadline, onSubmitted) => {
    await onSubmitted(signal);
    return {
      kind: 'ready',
      relocation: request.relocation,
      targetAttemptGeneration: request.targetAttemptGeneration,
      coordinator: request.coordinator,
      target: request.target,
      object: request.object,
      senderRole: 'target'
    };
  };
  let cutoverSubmitted = 0;
  runtime.submitControlFrame = async (_mesh, _targetRid, _frame, kind) => {
    if (kind === 'cutover') {
      cutoverSubmitted += 1;
    }
    throw new Error('non-retriable cutover submit failure');
  };

  const restoreDeadlineAtMs = performance.now() + 15_000;
  const movedPromise = runtime.relocateActorJoin({
    meshName: 'mesh',
    actor: h.actor,
    state: h.state,
    target: {
      routerChannelId: 'mesh',
      targetNodeRid: target.rid,
      targetNodeGeneration: target.lifecycleGeneration,
      spotId: 'spot-target',
      spotKind: ZLinkSpotKind.User,
      targetSpotGeneration: 1n
    },
    relocationId: '00000000-0000-0000-0000-000000000002',
    operationId: { high: 9n, low: 3n },
    completionRequested: true,
    deadlineAtMs: restoreDeadlineAtMs,
    releaseClaim: () => {}
  });
  movedPromise.catch(() => {});

  const moved = await movedPromise;
  const cleanupPromise = moved.sourceCleanup();
  cleanupPromise.catch(() => {});

  await Promise.race([
    firstSettlementRead.promise,
    new Promise((_, reject) =>
      setTimeout(
        () => reject(new Error('Timed out waiting for first settlement Store read')),
        3_000
      )
    )
  ]);
  // Yield one turn so any immediate Preserve write after the first read would have been issued.
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(cutoverSubmitted, 1);
  assert.ok(authorityReads >= 1);
  assert.equal(preserveCalls, 0);
  stopController.abort();
  await assert.rejects(cleanupPromise);
  assert.equal(preserveCalls, 0);
});
