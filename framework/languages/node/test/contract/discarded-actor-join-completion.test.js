'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const { Message } = require('@zlink-systems/zlink');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkLocationRuntime
} = require('../../packages/framework/dist/runtime/locations/runtime');
const {
  runActorHandlerWithDeferredJoins
} = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  notifySourcePreservedActorJoinFailure
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');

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
  const provider = new internal.ZLinkInMemoryProviderLocationStore(storeNow);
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
    const completion =
      status === 'accepted'
        ? transfer.prepareDeferredJoinAccepted('actor-1', operationId, h.actorRef, Buffer.alloc(0))
        : transfer.prepareDeferredJoinFailed(
            'actor-1',
            operationId,
            h.actorRef,
            ZLinkFrameworkErrorKind.InternalFailure
          );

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
    const completion =
      status === 'accepted'
        ? transfer.prepareDeferredJoinAccepted('actor-1', operationId, h.actorRef, Buffer.alloc(0))
        : transfer.prepareDeferredJoinFailed(
            'actor-1',
            operationId,
            h.actorRef,
            ZLinkFrameworkErrorKind.InternalFailure
          );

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

test('Location runtime §5.1: source-preserved Join failure omits onJoinCompleted after discard and releases claim', async (t) => {
  const h = await createDiscardedJoinHarness(t);
  const diagnostics = [];
  let claimReleased = 0;
  const profile = {
    actor: h.actor,
    state: h.state,
    operationId: { high: 9n, low: 1n },
    releaseClaim: () => {
      claimReleased += 1;
    }
  };

  await h.loseLeaseAndReclaim();
  await notifySourcePreservedActorJoinFailure(
    profile,
    { error: new Error('Relocation aborted.') },
    (level, message, details) => diagnostics.push({ level, message, details })
  );

  assert.equal(profile.sourcePreservedNotified, true);
  assert.equal(h.completions.length, 0);
  assert.equal(diagnostics.length, 0);
  assert.equal(claimReleased, 1);
});

test('Location runtime §5.1: source-preserved Join failure before discard invokes onJoinCompleted once and releases claim', async (t) => {
  const h = await createDiscardedJoinHarness(t);
  const diagnostics = [];
  let claimReleased = 0;
  const profile = {
    actor: h.actor,
    state: h.state,
    operationId: { high: 9n, low: 2n },
    releaseClaim: () => {
      claimReleased += 1;
    }
  };

  await notifySourcePreservedActorJoinFailure(
    profile,
    { error: new Error('Relocation aborted.') },
    (level, message, details) => diagnostics.push({ level, message, details })
  );

  assert.equal(profile.sourcePreservedNotified, true);
  assert.equal(h.completions.length, 1);
  assert.equal(h.completions[0].status, 'failed');
  assert.equal(h.completions[0].kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
  assert.equal(diagnostics.length, 1);
  assert.equal(claimReleased, 1);
});
