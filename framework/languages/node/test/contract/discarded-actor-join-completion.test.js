'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const { Message } = require('@zlink-systems/zlink');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkLocationRuntime
} = require('../../packages/framework/dist/runtime/locations/runtime');
const {
  runActorHandlerWithDeferredJoins
} = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');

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
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-1', generation: 1n };

  const coordinator = {
    messageFlow: () => ({
      begin: () => ({
        trace: (event) => {
          flowErrors.push(event);
        }
      })
    }),
    async joinSpot() {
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
    actor: created.actor,
    state,
    completions,
    flowErrors,
    joinEntered,
    releaseJoin,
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
