'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const { ZLinkSpotCreateState } = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkInstanceActivationAuthority
} = require('../../packages/framework/dist/runtime/host/instance-activation-authority');
const {
  ZLinkLocationRuntime
} = require('../../packages/framework/dist/runtime/locations/runtime');
const {
  encodeServiceInstanceAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  ZLinkPlacementExclusions
} = require('../../packages/framework/dist/runtime/locations/placement-exclusions');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function startLocationRuntime(t, ownerId) {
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
    ownerId,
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
  await runtime.start(ownerId);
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
  return {
    runtime,
    lifecycle,
    async loseLeaseAndReclaim() {
      const lostGeneration = runtime.currentOwnerToken.leaseGeneration;
      now += 2_000;
      await runtime.renewOwnerLeaseOnce();
      assert.notEqual(runtime.currentOwnerToken.leaseGeneration, lostGeneration);
    }
  };
}

test('Location runtime §5.1: blocked Actor creation detaches on lease loss and late callback does not touch new generation', async (t) => {
  const { runtime, lifecycle, loseLeaseAndReclaim } = await startLocationRuntime(
    t,
    'owner-actor-order'
  );
  const firstEntered = deferred();
  const releaseFirst = deferred();
  let calls = 0;
  class Player {
    constructor(context, generation) {
      this.context = context;
      this.generation = generation;
    }
  }
  const actors = new internal.DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'Player',
          {
            async create(context) {
              const call = ++calls;
              if (call === 1) {
                firstEntered.resolve();
                await releaseFirst.promise;
              }
              return new Player(context, call);
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => 'node',
      locationLifecycle: lifecycle
    },
    {
      runDetached(_name, task) {
        void Promise.resolve().then(task);
      }
    }
  );

  try {
    const firstCreate = actors.createReservedActorResult(
      'actor-1',
      'Player',
      undefined,
      undefined,
      { nodeRid: 'node', actorId: 'actor-1', generation: 1n }
    );
    firstCreate.catch(() => {});
    await firstEntered.promise;

    await loseLeaseAndReclaim();

    // While the first factory is still blocked, the second generation succeeds.
    const secondResult = await actors.createReservedActorResult(
      'actor-1',
      'Player',
      undefined,
      undefined,
      { nodeRid: 'node', actorId: 'actor-1', generation: 2n }
    );
    assert.equal(secondResult.status, 'created');
    const secondActor = secondResult.actor;
    assert.equal(secondActor.generation, 2);
    assert.equal(await actors.findActor('actor-1'), secondActor);
    assert.equal(runtime.localDiscardSlotCount(), 0);

    // Late completion of the blocked first factory must not disturb the second generation.
    releaseFirst.resolve();
    await Promise.allSettled([firstCreate]);
    assert.equal(await actors.findActor('actor-1'), secondActor);
    assert.equal(runtime.localDiscardSlotCount(), 0);
  } finally {
    releaseFirst.resolve();
  }
});

test('Location runtime §5.1: blocked Spot creation detaches on lease loss and late callback does not touch new generation', async (t) => {
  const { runtime, lifecycle, loseLeaseAndReclaim } = await startLocationRuntime(
    t,
    'owner-spot-order'
  );
  const firstEntered = deferred();
  const releaseFirst = deferred();
  let firstEnteredSettled = false;
  let calls = 0;
  class Room {
    async onInitialize() {
      const call = ++calls;
      if (call === 1) {
        firstEnteredSettled = true;
        firstEntered.resolve();
        await releaseFirst.promise;
      }
    }
  }
  const spots = new internal.DefaultZLinkSpotManager({
    spotFactories: [Room],
    locationLifecycle: lifecycle,
    nodeRid: 'node',
    nodeRidProvider: () => 'node',
    nodeGenerationProvider: () => 1n,
    createNativeSpot: (_mesh, spotId) => ({
      routingId: spotId,
      lifecycleGeneration: BigInt(Math.max(1, calls)),
      async dispose() {}
    }),
    createTopicMessage: () => ({}),
    detachedTaskRunner: {
      runDetached(_name, task) {
        void Promise.resolve().then(task);
      }
    }
  });

  try {
    const firstCreate = spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n
    });
    firstCreate.catch((err) => {
      if (!firstEnteredSettled) firstEntered.reject(err);
    });
    await firstEntered.promise;

    await loseLeaseAndReclaim();

    // While the first Spot onInitialize is still blocked, the second generation succeeds.
    const secondResult = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 2n,
      authorityOwnerGeneration: 2n
    });
    assert.equal(secondResult.state, ZLinkSpotCreateState.Created);
    assert.ok(await spots.find('mesh', 'spot-1'));
    assert.equal(runtime.localDiscardSlotCount(), 0);

    // Late completion of the blocked first Spot callback must not disturb the second generation.
    releaseFirst.resolve();
    await Promise.allSettled([firstCreate]);
    assert.ok(await spots.find('mesh', 'spot-1'));
    assert.equal(runtime.localDiscardSlotCount(), 0);
  } finally {
    releaseFirst.resolve();
  }
});

test('Location runtime §5.1: discarding slots are removed after local detach for many IDs', async () => {
  const runtime = new ZLinkLocationRuntime({
    ownerId: 'owner-slots',
    stores: {
      locationStore: { setStoreObserver() {} },
      ownerLeaseStore: {},
      meshNodeStore: {}
    }
  });
  assert.equal(typeof runtime.beginLocalDiscard, 'function');
  assert.equal(typeof runtime.awaitLocalDiscard, 'function');
  assert.equal(typeof runtime.localDiscardSlotCount, 'function');

  for (let i = 0; i < 64; i += 1) {
    const key = `authority\0actor\0id-${i}`;
    const finish = runtime.beginLocalDiscard(key);
    assert.equal(runtime.localDiscardSlotCount(), 1);
    let resumed = false;
    const wait = runtime.awaitLocalDiscard(key).then(() => {
      resumed = true;
    });
    await Promise.resolve();
    assert.equal(resumed, false);
    finish();
    await wait;
    assert.equal(resumed, true);
    assert.equal(runtime.localDiscardSlotCount(), 0);
  }
});

test('Host relocation §14: Instance Spot Ready commit receives host shutdown signal and re-checks authority on cancel', async () => {
  const shutdown = new AbortController();
  const owner = { ownerId: 'owner-a', leaseGeneration: 1n };
  let observedSignal;
  let readAuthorityCalls = 0;
  const readyPayload = encodeServiceInstanceAuthorityPayload({
    state: 'ready',
    stableType: 'room',
    spotId: 'inst-1',
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    ownerMeshName: 'play',
    ownerNodeRid: 'node-a',
    ownerNodeGeneration: 7n
  });
  const creatingSnapshot = {
    kind: 'snapshot',
    authorityKey: 'authority\0spot\0inst-1',
    storeVersion: { value: 1n },
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    pendingCreation: { reservationId: 'res-1' },
    payload: Buffer.alloc(0),
    allocation: {
      state: 'reserved',
      objectKind: 'instance_spot',
      stableType: 'room',
      descriptor: {
        meshName: 'play',
        rid: 'node-a'
      },
      descriptorLifecycleGeneration: 7n,
      target: {
        meshName: 'play',
        nodeRid: 'node-a',
        nodeLifecycleGeneration: 7n,
        owner
      }
    }
  };
  const readySnapshot = {
    ...creatingSnapshot,
    storeVersion: { value: 2n },
    payload: readyPayload,
    allocation: { ...creatingSnapshot.allocation, state: 'active' }
  };
  const store = {
    async reserve() {
      return {
        kind: 'reserved',
        creating: creatingSnapshot
      };
    },
    async commit(_request, signal) {
      observedSignal = signal;
      shutdown.abort(new Error('host stop deadline'));
      signal?.throwIfAborted();
      return { kind: 'committed', ready: readySnapshot };
    },
    async readAuthority() {
      readAuthorityCalls += 1;
      return readySnapshot;
    }
  };
  const authority = new ZLinkInstanceActivationAuthority({
    store,
    meshName: 'play',
    owner: () => owner,
    shutdownSignal: shutdown.signal
  });
  const target = {
    stableType: 'room',
    targetSpotId: 'inst-1',
    targetNodeRid: 'node-a',
    targetNodeGeneration: 7n,
    deadlineUnixMs: BigInt(Date.now() + 5_000)
  };
  const reserved = await authority.reserve(target, target.deadlineUnixMs);
  assert.equal(reserved.kind, 'reserved');
  const committed = await authority.commit(target, reserved.reservation, {
    kind: 'instance',
    stableType: 'room',
    ref: { spotId: 'inst-1', generation: 1n },
    authorityOwnerGeneration: 1n
  });
  assert.equal(observedSignal, shutdown.signal);
  assert.equal(readAuthorityCalls, 1);
  assert.equal(committed.kind, 'committed');
});

test('MeshNode §5.2: placement exclusions allow at most one discovery refresh per creation attempt', () => {
  const exclusions = new ZLinkPlacementExclusions();
  assert.equal(exclusions.consumeRefresh(), true);
  assert.equal(exclusions.consumeRefresh(), false);
  assert.equal(exclusions.consumeRefresh(), false);
});
