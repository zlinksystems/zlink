'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ZLinkSpotCreateState,
  ZLinkSpotActorRequest,
  ZLinkSpotRequest
} = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  InstanceReadyDrain,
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
  const provider = createEmptyInMemoryLocationStoreForTesting(storeNow);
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

    // Late completion of the blocked first factory must not disturb the second generation.
    releaseFirst.resolve();
    await Promise.allSettled([firstCreate]);
    assert.equal(await actors.findActor('actor-1'), secondActor);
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

    // Late completion of the blocked first Spot callback must not disturb the second generation.
    releaseFirst.resolve();
    await Promise.allSettled([firstCreate]);
    assert.ok(await spots.find('mesh', 'spot-1'));
  } finally {
    releaseFirst.resolve();
  }
});

test('Location runtime §5.1: same-ID User Spot recreates while discarded member Actor handler blocks', async (t) => {
  const { Message } = require('@zlink-systems/zlink');
  const { lifecycle, loseLeaseAndReclaim } = await startLocationRuntime(
    t,
    'owner-spot-member-order'
  );
  const handlerEntered = deferred();
  const releaseHandler = deferred();
  let handlerExited = false;
  let roomInstances = 0;

  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class PingHandler {
    async handle(_spot, _actor) {
      handlerEntered.resolve();
      try {
        await releaseHandler.promise;
        return { ok: true };
      } finally {
        handlerExited = true;
      }
    }
  }
  class Room {
    constructor(context) {
      this.context = context;
      this.instance = ++roomInstances;
    }
    configure() {
      ZLinkSpotActorRequest('Ping')(
        PingHandler.prototype,
        'handle',
        Object.getOwnPropertyDescriptor(PingHandler.prototype, 'handle')
      );
      this.context.handlers.addActorPacket(PingHandler, Player);
    }
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor() {}
    async onLeaveActor() {}
  }

  const detachedTaskRunner = {
    runDetached(_name, task) {
      void Promise.resolve().then(task);
    }
  };
  const actors = new internal.DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        ['Player', { async create(context) { return new Player(context); } }]
      ]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => 'node',
      locationLifecycle: lifecycle
    },
    detachedTaskRunner
  );
  const spots = new internal.DefaultZLinkSpotManager({
    spotFactories: [Room],
    locationLifecycle: lifecycle,
    nodeRid: 'node',
    nodeRidProvider: () => 'node',
    nodeGenerationProvider: () => 1n,
    createNativeSpot: (_mesh, spotId) => ({
      routingId: spotId,
      lifecycleGeneration: BigInt(Math.max(1, roomInstances)),
      async dispose() {}
    }),
    createTopicMessage: () => ({}),
    detachedTaskRunner
  });

  try {
    const firstSpot = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n
    });
    assert.equal(firstSpot.state, ZLinkSpotCreateState.Created);

    const actorResult = await actors.createReservedActorResult(
      'actor-1',
      'Player',
      undefined,
      undefined,
      { nodeRid: 'node', actorId: 'actor-1', generation: 1n }
    );
    assert.equal(actorResult.status, 'created');

    const joinResult = await spots.admitActorJoin(
      'spot-1',
      actorResult.actor,
      Message.from(Buffer.alloc(0)),
      () => {}
    );
    assert.equal(joinResult.accepted, true);

    const {
      encodeStreamHeader,
      ZLinkStreamMessageKind,
      ZLinkStreamCodec,
      ZLinkStreamHeaderFlags
    } = require('../../packages/framework/dist/runtime/streams/protocol');
    const header = encodeStreamHeader({
      kind: ZLinkStreamMessageKind.Request,
      codec: ZLinkStreamCodec.Json,
      flags: ZLinkStreamHeaderFlags.None,
      name: 'Ping',
      requestSeq: 1n,
      metadata: new Map()
    });
    const blockedRequest = spots.dispatchRoutedActorPacket(
      'local',
      'spot-1',
      'actor-1',
      [Message.from(Buffer.from(header)), Message.from(Buffer.from('{}'))],
      true
    );
    let entered = false;
    handlerEntered.promise.then(() => {
      entered = true;
    });
    blockedRequest.catch((err) => {
      if (!entered) handlerEntered.reject(err);
    });
    await handlerEntered.promise;

    await loseLeaseAndReclaim();

    // While the discarded member Actor's handler is still blocked, recreating the same-ID User
    // Spot succeeds because local registration detached without waiting for member callbacks.
    const secondSpot = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 2n,
      authorityOwnerGeneration: 2n
    });
    assert.equal(secondSpot.state, ZLinkSpotCreateState.Created);
    assert.equal(roomInstances, 2);
    assert.equal(handlerExited, false);
    const activeAfterRecreate = await spots.find('mesh', 'spot-1');
    assert.ok(activeAfterRecreate);
    assert.equal(activeAfterRecreate.spotId, 'spot-1');

    releaseHandler.resolve();
    await Promise.allSettled([blockedRequest]);
    assert.equal(handlerExited, true);
    const activeAfterRelease = await spots.find('mesh', 'spot-1');
    assert.ok(activeAfterRelease);
    assert.equal(activeAfterRelease.spotId, 'spot-1');
    assert.equal(roomInstances, 2);
  } finally {
    releaseHandler.resolve();
  }
});

test('Location runtime §5.1: same-ID User Spot recreates while discarded Spot message handler blocks', async (t) => {
  const { lifecycle, loseLeaseAndReclaim } = await startLocationRuntime(
    t,
    'owner-spot-message-order'
  );
  const handlerEntered = deferred();
  const releaseHandler = deferred();
  let handlerExited = false;
  let roomInstances = 0;

  class SpotPingHandler {
    async handle(spot) {
      if (spot.instance === 1) {
        handlerEntered.resolve();
        try {
          await releaseHandler.promise;
        } finally {
          handlerExited = true;
        }
      }
      return { instance: spot.instance };
    }
  }
  class Room {
    constructor(context) {
      this.context = context;
      this.instance = ++roomInstances;
    }
    configure() {
      ZLinkSpotRequest('SpotPing')(
        SpotPingHandler.prototype,
        'handle',
        Object.getOwnPropertyDescriptor(SpotPingHandler.prototype, 'handle')
      );
      this.context.handlers.addPacket(SpotPingHandler, 'SpotPing');
    }
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor() {}
    async onLeaveActor() {}
  }

  const detachedTaskRunner = {
    runDetached(_name, task) {
      void Promise.resolve().then(task);
    }
  };
  const spots = new internal.DefaultZLinkSpotManager({
    spotFactories: [Room],
    locationLifecycle: lifecycle,
    nodeRid: 'node',
    nodeRidProvider: () => 'node',
    nodeGenerationProvider: () => 1n,
    createNativeSpot: (_mesh, spotId) => ({
      routingId: spotId,
      lifecycleGeneration: BigInt(Math.max(1, roomInstances)),
      async dispose() {}
    }),
    createTopicMessage: () => ({}),
    detachedTaskRunner
  });

  try {
    const firstSpot = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n
    });
    assert.equal(firstSpot.state, ZLinkSpotCreateState.Created);

    const blockedRequest = spots.dispatchRoutedSpotRequest('spot-1', 'SpotPing', {}, {
      channelName: 'local'
    });
    let entered = false;
    handlerEntered.promise.then(() => {
      entered = true;
    });
    blockedRequest.catch((err) => {
      if (!entered) handlerEntered.reject(err);
    });
    await handlerEntered.promise;

    await loseLeaseAndReclaim();

    const secondSpot = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 2n,
      authorityOwnerGeneration: 2n
    });
    assert.equal(secondSpot.state, ZLinkSpotCreateState.Created);
    assert.equal(roomInstances, 2);
    assert.equal(handlerExited, false);

    const replyDuring = await spots.dispatchRoutedSpotRequest('spot-1', 'SpotPing', {}, {
      channelName: 'local'
    });
    assert.equal(replyDuring.instance, 2);

    releaseHandler.resolve();
    await Promise.allSettled([blockedRequest]);
    assert.equal(handlerExited, true);

    const replyAfter = await spots.dispatchRoutedSpotRequest('spot-1', 'SpotPing', {}, {
      channelName: 'local'
    });
    assert.equal(replyAfter.instance, 2);
  } finally {
    releaseHandler.resolve();
    await spots.closeAll?.();
  }
});

test('Location runtime §5.1: same-ID User Spot recreates while discarded Spot timer handler blocks', async (t) => {
  const { lifecycle, loseLeaseAndReclaim } = await startLocationRuntime(
    t,
    'owner-spot-timer-order'
  );
  const timerEntered = deferred();
  const releaseTimer = deferred();
  let timerExited = false;
  let roomInstances = 0;

  class SpotTickHandler {
    async handle(spot) {
      if (spot.instance === 1) {
        timerEntered.resolve();
        try {
          await releaseTimer.promise;
        } finally {
          timerExited = true;
        }
      }
    }
  }
  class SpotPingHandler {
    async handle(spot) {
      return { instance: spot.instance };
    }
  }
  const createdTimers = [];
  class Room {
    constructor(context) {
      this.context = context;
      this.instance = ++roomInstances;
    }
    configure() {
      ZLinkSpotRequest('SpotPing')(
        SpotPingHandler.prototype,
        'handle',
        Object.getOwnPropertyDescriptor(SpotPingHandler.prototype, 'handle')
      );
      this.context.handlers.addPacket(SpotPingHandler, 'SpotPing');
    }
    async onCreate() {
      createdTimers.push(await this.context.addTimer('spot-tick', 10, SpotTickHandler));
      return { accepted: true };
    }
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor() {}
    async onLeaveActor() {}
  }

  const detachedTaskRunner = {
    runDetached(_name, task) {
      void Promise.resolve().then(task);
    }
  };
  const spots = new internal.DefaultZLinkSpotManager({
    spotFactories: [Room],
    locationLifecycle: lifecycle,
    nodeRid: 'node',
    nodeRidProvider: () => 'node',
    nodeGenerationProvider: () => 1n,
    createNativeSpot: (_mesh, spotId) => ({
      routingId: spotId,
      lifecycleGeneration: BigInt(Math.max(1, roomInstances)),
      async dispose() {}
    }),
    createTopicMessage: () => ({}),
    detachedTaskRunner
  });

  try {
    const firstSpot = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n
    });
    assert.equal(firstSpot.state, ZLinkSpotCreateState.Created);

    await timerEntered.promise;
    await loseLeaseAndReclaim();

    const secondSpot = await spots.getOrCreateWithAuthority('mesh', Room, 'spot-1', undefined, {
      stableType: 'Room',
      objectGeneration: 2n,
      authorityOwnerGeneration: 2n
    });
    assert.equal(secondSpot.state, ZLinkSpotCreateState.Created);
    assert.equal(roomInstances, 2);
    assert.equal(timerExited, false);

    const replyDuring = await spots.dispatchRoutedSpotRequest('spot-1', 'SpotPing', {}, {
      channelName: 'local'
    });
    assert.equal(replyDuring.instance, 2);

    releaseTimer.resolve();
    const deadline = Date.now() + 5_000;
    while (!timerExited && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(timerExited, true);

    const replyAfter = await spots.dispatchRoutedSpotRequest('spot-1', 'SpotPing', {}, {
      channelName: 'local'
    });
    assert.equal(replyAfter.instance, 2);
  } finally {
    releaseTimer.resolve();
    await Promise.allSettled(createdTimers.map((timer) => timer.dispose()));
  }
});

async function instanceReadyAttempt(blockRead, draining = false) {
  const readyDrain = new InstanceReadyDrain();
  const retrying = deferred();
  const resume = deferred();
  let writes = 0;
  const shutdown = new AbortController();
  const reading = deferred();
  let held = true;
  let lose;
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
      if (draining) {
        if (++writes === 1) {
          shutdown.abort(new Error('stop admission'));
          return { kind: 'stale' };
        }
        retrying.resolve(signal);
        await resume.promise;
      } else {
        readyDrain.expire(new Error('host stop deadline'));
      }
      signal?.throwIfAborted();
      return { kind: 'committed', ready: readySnapshot };
    },
    async readAuthority(_key, signal) {
      readAuthorityCalls += 1;
      if (draining) return creatingSnapshot;
      if (blockRead) {
        reading.resolve(signal);
        return new Promise(() => {});
      }
      return readySnapshot;
    }
  };
  const authority = new ZLinkInstanceActivationAuthority({
    store,
    meshName: 'play',
    owner: () => (held ? owner : undefined),
    subscribeLeaseEnded(callback) {
      lose = () => {
        held = false;
        callback();
      };
      return () => {
        lose = undefined;
      };
    },
    shutdownSignal: shutdown.signal,
    readyDrain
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
  const committed = authority.commit(target, reserved.reservation, {
    kind: 'instance',
    stableType: 'room',
    ref: { spotId: 'inst-1', generation: 1n },
    authorityOwnerGeneration: 1n
  });
  return {
    committed,
    reading: reading.promise,
    readyDrain,
    retrying: retrying.promise,
    resume: () => resume.resolve(),
    lose: () => lose(),
    check() {
      assert.equal(observedSignal, readyDrain.signal);
      assert.equal(readAuthorityCalls, 1);
      assert.equal(lose, undefined);
    }
  };
}

test(
  'Instance Ready can finish while the host drains admitted work',
  { timeout: 3000 },
  async () => {
    const attempt = await instanceReadyAttempt(false, true);
    const signal = await attempt.retrying;
    assert.equal(signal.aborted, false);
    let drained = false;
    const drain = attempt.readyDrain.drain().then(() => {
      drained = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(drained, false);
    attempt.resume();
    assert.equal((await attempt.committed).kind, 'committed');
    await drain;
    attempt.check();
  }
);

test(
  'Instance Ready leaves drain at the host deadline even with a silent retry',
  { timeout: 3000 },
  async () => {
    const attempt = await instanceReadyAttempt(false, true);
    const signal = await attempt.retrying;
    const drain = attempt.readyDrain.drain();
    const rejected = assert.rejects(attempt.committed, /Instance activation commit failed: stale/);
    attempt.readyDrain.expire();
    await Promise.all([drain, rejected]);
    assert.equal(signal.aborted, true);
    attempt.resume();
    attempt.check();
  }
);

test('Instance Spot confirms a Ready write when cancellation follows its application', async () => {
  const attempt = await instanceReadyAttempt(false);
  assert.equal((await attempt.committed).kind, 'committed');
  attempt.check();
});

for (const end of ['deadline', 'lease loss']) {
  test(
    `Instance Ready stops a silent cancellation read on ${end}`,
    { timeout: 3000 },
    async (t) => {
      const {
        DEFAULT_CREATION_CLEANUP_TIMEOUT_MS
      } = require('../../packages/framework/dist/runtime/host/object-operation-deadline');
      t.mock.timers.enable({ apis: ['setTimeout'] });
      const attempt = await instanceReadyAttempt(true);
      const rejected = assert.rejects(attempt.committed, /Ready commit Store operation failed/);
      const signal = await attempt.reading;
      assert.equal(signal.aborted, false);
      if (end === 'deadline') t.mock.timers.tick(DEFAULT_CREATION_CLEANUP_TIMEOUT_MS);
      else attempt.lose();
      await rejected;
      assert.equal(signal.aborted, true);
      attempt.check();
    }
  );
}

test('MeshNode §5.2: placement exclusions allow at most one discovery refresh per creation attempt', () => {
  const exclusions = new ZLinkPlacementExclusions();
  assert.equal(exclusions.consumeRefresh(), true);
  assert.equal(exclusions.consumeRefresh(), false);
  assert.equal(exclusions.consumeRefresh(), false);
});
