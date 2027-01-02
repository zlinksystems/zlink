'use strict';
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const { holdJobMemory } = require('./helpers/job-memory');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkPublicSpotManager
} = require('../../packages/framework/dist/runtime/spots/spot-manager-public');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  ZLinkInMemoryAuthorityStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-authority-store');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

for (const generatedIdentity of [false, true]) {
  test('User Spot placement follows execution admission', async () => {
    const targets = [];
    const remoteTargets = [];
    const waitEntered = deferred();
    const resumed = deferred();
    let executionPaused = false;
    const ownerToken = { ownerId: 'owner', leaseGeneration: 3n };
    const coordinator = new ZLinkUserSpotCreationCoordinator({
      admission: {
        requireSpotCreate() {},
        runMembershipOperation: (_operation, work) => work(),
        captureExecutionTerm: () => 1,
        checkExecutionTerm: () => (executionPaused ? 'paused' : 'allowed'),
        waitForExecutionTerm: () => {
          waitEntered.resolve();
          return resumed.promise;
        }
      },
      store: {
        async readAuthority() {
          return { kind: 'missing' };
        },
        async reserve(request) {
          return {
            kind: 'reserved',
            creating: {
              kind: 'snapshot',
              objectGeneration: 1n,
              authorityOwnerGeneration: 2n,
              ownerId: ownerToken.ownerId,
              ownerLeaseGeneration: ownerToken.leaseGeneration,
              storeVersion: { value: `version-${request.target.nodeRid}` },
              pendingCreation: { reservationId: `reservation-${request.target.nodeRid}` },
              payload: Buffer.alloc(0),
              allocation: {
                state: 'reserved',
                objectKind: 'user_spot',
                stableType: 'room',
                descriptor: request.target,
                descriptorLifecycleGeneration: request.target.nodeLifecycleGeneration,
                capacity: {
                  actors: 0,
                  spots: 1,
                  spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
                }
              }
            }
          };
        }
      },
      leaseTracker: {
        async isOwnerTokenLive() {
          return true;
        }
      },
      target: async (_request, _signal, excluded) => {
        const targetId = excluded?.contains({ rid: 'node-a', lifecycleGeneration: 4n })
          ? 'node-b'
          : 'node-a';
        targets.push(targetId);
        return {
          meshName: 'mesh',
          nodeRid: targetId,
          nodeGeneration: 4n,
          descriptorRevision: 5n,
          owner: ownerToken,
          isLocal: false
        };
      },
      remoteCreate: async (_mesh, targetNodeRid) => {
        remoteTargets.push(targetNodeRid);
        if (targetNodeRid === 'node-a') {
          executionPaused = true;
          return {
            terminalResult: RequestResult.InternalError,
            failureCode: ServiceWireFrameworkErrorCode.routeNotConnected
          };
        }
        return {
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none,
          tail: {
            kind: 'userSpotCreate',
            createResult: 'created',
            objectGeneration: 2n
          }
        };
      }
    });

    const creation = coordinator.getOrCreate(
      {
        meshName: 'mesh',
        spotId: 'framework-or-user-id',
        stableType: 'room',
        requestPayload: Buffer.from('{}'),
        timeoutMs: 10_000,
        generatedIdentity
      },
      async () => ({ state: framework.ZLinkSpotCreateState.Created })
    );
    await waitEntered.promise;
    assert.deepEqual(targets, ['node-a']);
    executionPaused = false;
    resumed.resolve();
    const result = await creation;
    assert.equal(result.result.state, framework.ZLinkSpotCreateState.Created);
    assert.deepEqual(targets, ['node-a', 'node-b']);
    assert.deepEqual(remoteTargets, ['node-a', 'node-b']);
  });
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

test('User Spot reservation outcome remains consistent', async () => {
  let aborts = 0;
  const owner = { ownerId: 'owner', leaseGeneration: 3n };
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store: {
      async readAuthority() {
        return { kind: 'missing' };
      },
      async reserve(request) {
        return {
          kind: 'reserved',
          creating: {
            kind: 'snapshot',
            objectGeneration: 1n,
            authorityOwnerGeneration: 2n,
            ownerId: owner.ownerId,
            ownerLeaseGeneration: owner.leaseGeneration,
            storeVersion: { value: 'version-1' },
            pendingCreation: { reservationId: 'reservation-1' },
            payload: Buffer.alloc(0),
            allocation: {
              state: 'reserved',
              objectKind: 'user_spot',
              stableType: 'room',
              descriptor: request.target,
              descriptorLifecycleGeneration: request.target.nodeLifecycleGeneration,
              capacity: {
                actors: 0,
                spots: 1,
                spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
              }
            }
          }
        };
      },
      async abort() {
        aborts += 1;
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node',
      nodeGeneration: 4n,
      descriptorRevision: 5n,
      owner,
      isLocal: false
    }),
    remoteCreate: async () => {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected, undefined, {
        phase: 'submit'
      });
    }
  });

  await assert.rejects(() =>
    coordinator.getOrCreate(
      {
        meshName: 'mesh',
        spotId: 'held-room',
        stableType: 'room',
        requestPayload: Buffer.from('{}'),
        timeoutMs: 10_000
      },
      async () => ({ state: framework.ZLinkSpotCreateState.Created })
    )
  );
  // Under target-owned creation (Location runtime §7), the requester does not
  // reserve in the Store before sending the remote create command.
  assert.equal(aborts, 0);
});

test('User Spot creation preserves the accepted Ready authority', async () => {
  const releaseReply = deferred();
  const commitEntered = deferred();
  const controller = new AbortController();
  const requestPayload = Buffer.from('{}');
  const snapshot = {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 2n,
    ownerId: 'owner',
    ownerLeaseGeneration: 3n,
    storeVersion: { value: 'version-1' },
    pendingCreation: {
      reservationId: 'reservation-1',
      requestContentReference: 'record-v1',
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
    },
    payload: Buffer.alloc(0),
    allocation: {
      state: 'reserved',
      objectKind: 'user_spot',
      stableType: 'room',
      descriptor: { meshName: 'mesh', rid: 'node' },
      descriptorLifecycleGeneration: 4n,
      capacity: {
        actors: 0,
        spots: 1,
        spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
      }
    }
  };
  let storedTerminal;
  const calls = { abort: 0, commit: 0, published: 0, publicationAborted: 0, reads: 0 };
  const store = {
    async reserve() {
      return { kind: 'reserved', reservationId: 'reservation-1', creating: snapshot };
    },
    async readAuthority() {
      if (calls.commit > 0 && calls.reads++ === 0) throw new Error('first authority read failed');
      return snapshot;
    },
    async readCreationTerminal() {
      if (storedTerminal !== undefined) {
        return { kind: 'found', terminalEnvelope: storedTerminal, storeNow: new Date() };
      }
      return { kind: 'missing', storeNow: new Date() };
    },
    async completeCreation(request) {
      calls.commit += 1;
      commitEntered.resolve();
      snapshot.allocation.state = 'active';
      snapshot.pendingCreation = undefined;
      storedTerminal = request.completion.terminal.terminalEnvelope;
      await releaseReply.promise;
      throw new Error('commit response was lost');
    },
    async abort() {
      calls.abort += 1;
      return { kind: 'aborted' };
    }
  };
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store,
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: 'node',
      nodeGeneration: 4n,
      owner: () => ({ ownerId: 'owner', leaseGeneration: 3n }),
      state: () => framework.ZLinkFrameworkRuntimeState.Serving,
      canHostSpot: () => true
    }),
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => undefined
  });
  const record = {
    kind: 'userSpotCreate',
    meshName: 'mesh',
    correlation: 7n,
    operation: { high: 1n, low: 8n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    spotId: 'held-room',
    stableType: 'room',
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    targetNodeRid: 'node',
    targetNodeGeneration: 4n
  };
  const creation = coordinator.handleRemoteCreate(
    record,
    requestPayload,
    async () => ({
      state: framework.ZLinkSpotCreateState.Created,
      publication: {
        async publish() {
          calls.published += 1;
        },
        async abort() {
          calls.publicationAborted += 1;
        }
      }
    }),
    undefined,
    controller.signal
  );
  await commitEntered.promise;
  controller.abort(new Error('request deadline'));
  releaseReply.resolve();

  const result = await creation;
  assert.equal(result.result.state, framework.ZLinkSpotCreateState.Created);
  assert.equal(calls.commit, 1);
  assert.equal(calls.abort, 0);
  assert.equal(calls.published, 1);
  assert.equal(calls.publicationAborted, 0);
  assert.equal(snapshot.allocation.state, 'active');
});

test('User Spot creation aborts an uncommitted Ready write so the same ID can be recreated', async () => {
  const requestPayload = Buffer.from('{}');
  const ownerToken = { ownerId: 'owner', leaseGeneration: 3n };
  const makeAuthority = (reservationId) => ({
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 2n,
    ownerId: ownerToken.ownerId,
    ownerLeaseGeneration: ownerToken.leaseGeneration,
    storeVersion: { value: 'version-1' },
    pendingCreation: {
      reservationId,
      requestContentReference: 'record-v1',
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
    },
    payload: Buffer.alloc(0),
    allocation: {
      state: 'reserved',
      objectKind: 'user_spot',
      stableType: 'room',
      descriptor: { meshName: 'mesh', rid: 'node' },
      descriptorLifecycleGeneration: 4n,
      capacity: {
        actors: 0,
        spots: 1,
        spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
      }
    }
  });
  let authority = makeAuthority('reservation-1');
  let commits = 0;
  let materializations = 0;
  let discarded = 0;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: 'node',
      nodeGeneration: 4n,
      owner: () => ownerToken,
      state: () => framework.ZLinkFrameworkRuntimeState.Serving,
      canHostSpot: () => true
    }),
    store: {
      async reserve() {
        return {
          kind: 'reserved',
          reservationId: authority.pendingCreation.reservationId,
          creating: authority
        };
      },
      async readAuthority() {
        return authority;
      },
      async readCreationTerminal() {
        return { kind: 'missing', storeNow: new Date() };
      },
      async completeCreation() {
        commits += 1;
        if (commits === 1) {
          authority = { kind: 'missing' };
          return { kind: 'stale' };
        }
        authority = {
          ...authority,
          pendingCreation: undefined,
          allocation: { ...authority.allocation, state: 'active' },
          payload: encodeServiceUserSpotAuthorityPayload({
            state: 'ready',
            stableType: 'room',
            spotId: 'held-room',
            ownerId: ownerToken.ownerId,
            ownerLeaseGeneration: ownerToken.leaseGeneration,
            ownerMeshName: 'mesh',
            ownerNodeRid: 'node',
            ownerNodeGeneration: 4n
          })
        };
        return { kind: 'created', ready: authority };
      },
      async abort() {
        authority = { kind: 'missing' };
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => undefined
  });
  const record = (low) => ({
    kind: 'userSpotCreate',
    meshName: 'mesh',
    correlation: 7n,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    spotId: 'held-room',
    stableType: 'room',
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    targetNodeRid: 'node',
    targetNodeGeneration: 4n
  });
  const materialize = async () => {
    materializations += 1;
    return {
      state: framework.ZLinkSpotCreateState.Created,
      publication: { async publish() {}, async abort() {} }
    };
  };

  await assert.rejects(
    () =>
      coordinator.handleRemoteCreate(
        record(8n),
        requestPayload,
        materialize,
        async () => {
          discarded += 1;
        },
        new AbortController().signal
      ),
    /reservation ended before settlement/
  );
  assert.equal(authority.kind, 'missing');
  assert.equal(discarded, 1);

  authority = makeAuthority('reservation-2');
  const recreated = await coordinator.handleRemoteCreate(
    record(9n),
    requestPayload,
    materialize,
    async () => {
      discarded += 1;
    },
    new AbortController().signal
  );
  assert.equal(recreated.result.state, framework.ZLinkSpotCreateState.Created);
  assert.equal(materializations, 2);
  assert.equal(discarded, 1);
});

test('User Spot creation keeps the accepted authority', async () => {
  const remote = deferred();
  const remoteEntered = deferred();
  const controller = new AbortController();
  const owner = { ownerId: 'owner', leaseGeneration: 3n };
  const creating = {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 2n,
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    storeVersion: { value: 'version-1' },
    pendingCreation: { reservationId: 'reservation-1' },
    payload: Buffer.alloc(0),
    allocation: {
      state: 'reserved',
      objectKind: 'user_spot',
      stableType: 'room',
      descriptor: { meshName: 'mesh', rid: 'node' },
      descriptorLifecycleGeneration: 4n,
      capacity: {
        actors: 0,
        spots: 1,
        spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
      }
    }
  };
  let authority = { kind: 'missing' };
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store: {
      async readAuthority() {
        return authority;
      },
      async reserve() {
        authority = creating;
        return { kind: 'reserved', creating };
      },
      async abort() {
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node',
      nodeGeneration: 4n,
      descriptorRevision: 5n,
      owner,
      isLocal: false
    }),
    remoteCreate: async () => {
      remoteEntered.resolve();
      return await remote.promise;
    }
  });
  const request = {
    meshName: 'mesh',
    spotId: 'held-room',
    stableType: 'room',
    requestPayload: Buffer.from('{}'),
    timeoutMs: 10_000,
    signal: controller.signal
  };
  controller.signal.addEventListener(
    'abort',
    () => {
      authority = {
        ...creating,
        pendingCreation: undefined,
        allocation: { ...creating.allocation, state: 'active' },
        payload: encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'room',
          spotId: 'held-room',
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration,
          ownerMeshName: 'mesh',
          ownerNodeRid: 'node',
          ownerNodeGeneration: 4n
        })
      };
      remote.resolve({
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: { kind: 'userSpotCreate', createResult: 'created', objectGeneration: 1n }
      });
    },
    { once: true }
  );
  const caller = coordinator.getOrCreate(request, async () => ({
    state: framework.ZLinkSpotCreateState.Created
  }));
  await remoteEntered.promise;
  controller.abort(new Error('request ended'));
  await assert.rejects(caller);
  const existing = await coordinator.getOrCreate({ ...request, signal: undefined }, async () => ({
    state: framework.ZLinkSpotCreateState.Created
  }));
  assert.equal(existing.result.state, framework.ZLinkSpotCreateState.Existing);
});
function clock() {
  let now = 0;
  const scheduled = new Set();
  return {
    now: () => now,
    utcNow: () => 1800000000000 + now,
    setTimeout(callback, delay) {
      const handle = { callback, at: now + Number(delay) };
      scheduled.add(handle);
      return handle;
    },
    clearTimeout(handle) {
      scheduled.delete(handle);
    },
    advance(ms) {
      now += ms;
    },
    fire() {
      const handle = [...scheduled].sort((a, b) => a.at - b.at)[0];
      assert.ok(handle);
      scheduled.delete(handle);
      now = Math.max(now, handle.at);
      handle.callback();
    }
  };
}
const {
  ZLinkUnconfirmedReservationTracker
} = require('../../packages/framework/dist/runtime/locations/target-creation-settlement');

function owner(options = {}) {
  const timerClock = clock();
  const ready = deferred();
  const release = deferred();
  const closeEntered = deferred();
  const closeReleased = deferred();
  const ticks = [];
  let close;
  let spot;
  let timer;
  let coordinator;
  class Tick {
    handle(room, tick) {
      ticks.push(tick);
      if (options.tickClose) close = room.context.close();
      options.delivered?.resolve();
    }
  }
  async function requestClose(room, phase) {
    if (options.phase !== phase) return;
    closeEntered.resolve(room.context);
    await closeReleased.promise;
  }
  class Room {
    async configure() {
      spot = this;
      await requestClose(this, 'configure');
    }
    async onCreate() {
      await requestClose(this, 'create');
      if (options.timer) {
        timer = await this.context.addTimer('ready', 100, Tick, {
          overrunPolicy: options.policy,
          maxCatchUpTicks: 2
        });
        if (options.dueInCreate) timerClock.fire();
      }
      return { accepted: options.failure !== 'reject' };
    }
    async onInitialize() {
      await requestClose(this, 'initialize');
      if (options.failure === 'initialize') throw new Error('initialization failed');
    }
  }
  const base = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: () => true
  });
  const store = Object.create(base);
  store.completeCreation = async (...args) => {
    ready.resolve();
    if (options.hold) await release.promise;
    if (options.failure === 'commit') {
      throw new framework.ZLinkFrameworkException(
        framework.ZLinkFrameworkErrorKind.DataLost,
        'Ready commit failed'
      );
    }
    return base.completeCreation(...args);
  };
  const manager = new framework.DefaultZLinkSpotManager(
    {
      detachedTaskRunner: new ZLinkRuntimeTaskRunner(
        new ZLinkRuntimeTaskErrorSink(),
        new AbortController().signal
      ),
      spotFactories: [Room],
      userSpotExecutionMode: () => options.mode ?? framework.ZLinkUserSpotExecutionMode.SpotWide,
      beginUserClosingAuthority: (meshName, spotId, objectGeneration, onCommitted) =>
        coordinator.beginOwnerClose(
          { meshName, spotId, objectGeneration, nodeRid: 'node' },
          onCommitted
        )
    },
    timerClock
  );
  coordinator = new ZLinkUserSpotCreationCoordinator({
    reservationTracker: options.tracker,
    store,
    leaseTracker: { isOwnerTokenLive: async () => true },
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: 'node',
      nodeGeneration: 1n,
      owner: () => ({ ownerId: 'owner', leaseGeneration: 1n }),
      state: () => 1,
      canHostSpot: () => true
    }),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node',
      nodeGeneration: 1n,
      owner: { ownerId: 'owner', leaseGeneration: 1n },
      isLocal: true
    })
  });
  const spots = new ZLinkPublicSpotManager({
    local: manager,
    coordinator,
    factories: new Map([['mesh', new Map([['room', { implementation: Room }]])]]),
    resolver: () => undefined,
    isLocalNode: () => true,
    defaultTimeoutMs: 1000
  });
  return {
    store,
    timerClock,
    ticks,
    ready,
    release,
    manager,
    get close() {
      return close;
    },
    get timer() {
      return timer;
    },
    get spot() {
      return spot;
    },
    create: () => {
      const creation = spots.getOrCreate('ready-room', 'room').inMesh('mesh').submit();
      if (options.phase === undefined) return creation;
      const submitted = closeEntered.promise.then((context) => {
        try {
          close = context.close();
        } finally {
          closeReleased.resolve();
        }
      });
      return Promise.all([creation, submitted]).then(([created]) => created);
    },
    async dispose() {
      closeReleased.resolve();
      release.resolve();
      await timer?.cancel();
      await manager.abortUserSpotPublication('mesh', 'ready-room');
      const activation = manager.resolveRelocationActivation('mesh', 'ready-room');
      if (activation)
        await manager.closeUserWithAuthority('mesh', 'ready-room', (onCommitted) =>
          coordinator.beginOwnerClose(
            {
              meshName: 'mesh',
              spotId: 'ready-room',
              objectGeneration: activation.objectGeneration,
              nodeRid: 'node'
            },
            onCommitted
          )
        );
    }
  };
}
async function drainDue(owner) {
  const activation = owner.manager.activations.activationForClose('mesh', 'ready-room');
  assert.ok(activation);
  // A real due notification must either reach admission or expose the old callback.
  for (
    let i = 0;
    i < 10000 &&
    activation.executionBarrier.admissionWaiters.length === 0 &&
    owner.ticks.length === 0;
    i++
  )
    await Promise.resolve();
  assert.ok(activation.executionBarrier.admissionWaiters.length > 0 || owner.ticks.length > 0);
  await activation.serial.postBarrierTurn(() => undefined);
}
for (const mode of [
  framework.ZLinkUserSpotExecutionMode.SpotWide,
  framework.ZLinkUserSpotExecutionMode.PerActor
]) {
  for (const phase of ['configure', 'create', 'initialize']) {
    for (const failure of [undefined, 'initialize'])
      test(`External context Close during preparation: ${mode}/${phase}/${failure ?? 'success'}`, async (t) => {
        const runtime = owner({
          mode,
          phase,
          failure,
          timer: !!failure,
          dueInCreate: !!failure,
          hold: !failure
        });
        t.after(() => runtime.dispose());
        if (failure)
          await assert.rejects(runtime.create(), /initialization|materialization|creation/i);
        else {
          const creation = runtime.create();
          await runtime.ready.promise;
          let settled = false;
          runtime.close.then(() => {
            settled = true;
          });
          await runtime.manager.activations
            .activationForClose('mesh', 'ready-room')
            .serial.postBarrierTurn(() => undefined);
          assert.equal(settled, false);
          runtime.release.resolve();
          await creation;
        }
        assert.ok(runtime.close);
        assert.equal(await runtime.close, !failure);
        if (failure) {
          assert.equal(runtime.timer.isDisposed, true);
          assert.equal(runtime.ticks.length, 0);
        }
      });
  }
  for (const failure of ['reject', 'commit'])
    test(`Ready failure discards due timer and Close: ${mode}/${failure}`, async (t) => {
      const runtime = owner({ mode, phase: 'create', failure, timer: true, dueInCreate: true });
      t.after(() => runtime.dispose());
      if (failure === 'commit') await assert.rejects(runtime.create(), /Ready commit.*failed/i);
      else await runtime.create();
      assert.equal(await runtime.close, false);
      assert.equal(runtime.timer.isDisposed, true);
      assert.equal(runtime.ticks.length, 0);
    });
  for (const policy of [
    framework.ZLinkTimerOverrunPolicy.DelayNextTick,
    framework.ZLinkTimerOverrunPolicy.SkipLateTicks,
    framework.ZLinkTimerOverrunPolicy.CatchUpBounded
  ])
    test(`Ready commit holds due timer: ${mode}/${policy}`, async (t) => {
      const delivered = deferred();
      const runtime = owner({ mode, timer: true, hold: true, policy, delivered, tickClose: true });
      t.after(() => runtime.dispose());
      const creation = runtime.create();
      await runtime.ready.promise;
      runtime.timerClock.advance(500);
      runtime.timerClock.fire();
      await drainDue(runtime);
      assert.equal(runtime.ticks.length, 0);
      runtime.release.resolve();
      await creation;
      await delivered.promise;
      assert.equal(runtime.ticks.length, 1);
      assert.equal(runtime.ticks[0].deliveryIndex, 1n);
      assert.equal(
        runtime.ticks[0].scheduledIndex,
        policy === framework.ZLinkTimerOverrunPolicy.SkipLateTicks
          ? 5n
          : policy === framework.ZLinkTimerOverrunPolicy.CatchUpBounded
            ? 4n
            : 1n
      );
      assert.equal(await runtime.close, true);
    });
  test(`Ready pending timer cancellation preserves generation: ${mode}`, async (t) => {
    const runtime = owner({ mode, timer: true, hold: true });
    t.after(() => runtime.dispose());
    const creation = runtime.create();
    await runtime.ready.promise;
    runtime.timerClock.fire();
    await drainDue(runtime);
    const stale = runtime.timer;
    await stale.cancel();
    const delivered = deferred();
    class Replacement {
      handle() {
        runtime.ticks.push('replacement');
        delivered.resolve();
      }
    }
    const replacement = await runtime.spot.context.addTimer('ready', 100, Replacement);
    t.after(() => replacement.cancel());
    runtime.timerClock.fire();
    await drainDue(runtime);
    assert.equal(runtime.ticks.length, 0);
    runtime.release.resolve();
    await creation;
    await delivered.promise;
    await stale.timer.running;
    assert.deepEqual(runtime.ticks, ['replacement']);
  });
}

for (const handled of [true, false])
  test(`Instance initialization Close waits for Ready and the end of the first message (handler=${handled})`, async (t) => {
    const {
      ZLinkInstanceActivationAuthority
    } = require('../../packages/framework/dist/runtime/host/instance-activation-authority');
    const {
      ServiceStatefulRuntime
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
    const {
      ZLinkSpotLocationClaims
    } = require('../../packages/framework/dist/runtime/locations/spot-location-claims');
    const {
      encodeAuthorityKey
    } = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
    const {
      ApplicationJobQueue,
      resolveApplicationJobQueueConfiguration
    } = require('../../packages/framework/dist/runtime/host/application-job-queue');
    const {
      ApplicationIngressRecordOwner
    } = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
    const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
    const {
      decodeRouteMeshIngress
    } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
    const errors = [];
    const store = new ZLinkInMemoryAuthorityStore({
      isOwnerLive: () => true,
      isTargetLive: () => true
    });
    const key = encodeAuthorityKey('instance_spot', 'cold-ready');
    const held = { ready: deferred() };
    const release = { ready: deferred(), handler: deferred() };
    const commit = store.commit.bind(store);
    store.commit = async (...args) => {
      held.ready.resolve();
      await release.ready.promise;
      return commit(...args);
    };
    let ingress;
    const admitted = deferred();
    const foundation = new ServiceStatefulRuntime(
      {
        topology: {},
        setServiceIngress(handler) {
          ingress = handler;
        },
        mailbox: {
          tryEnqueue(record) {
            admitted.resolve(record);
            return true;
          }
        }
      },
      'node',
      1n
    );
    foundation.setDispatchErrorReporter(
      {
        captureEnabled: () => true,
        flow: { flowCreationEnabled: () => false, accepts: () => false },
        report: (e) => errors.push(String(e.error))
      },
      'mesh'
    );
    const claims = new ZLinkSpotLocationClaims({}, store);
    let close;
    let closeContext;
    let closing = false;
    class Instance {
      onInitialize() {
        closeContext = this.context;
      }
      async onClosing() {
        closing = true;
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner: new ZLinkRuntimeTaskRunner(
        new ZLinkRuntimeTaskErrorSink(),
        new AbortController().signal
      ),
      spotFactories: [],
      instanceSpotFactories: new Map([['mesh', new Map([['instance', Instance]])]]),
      instanceSpotApplicationTargetProvider: (_, spotId) =>
        foundation.instanceSpotApplicationTarget(spotId),
      beginInstanceClosingAuthority: (...args) => claims.beginInstanceClosing(...args)
    });
    const host = new framework.ZLinkFrameworkRuntimeHost(
      { registration: framework.createFrameworkRegistrationWithBuilder(() => {}) },
      { spotNodeRuntime: { meshNodesByName: new Map([['mesh', foundation]]) } }
    );
    host.setSpotManager(manager);
    foundation.registerAsyncInstanceActivationAuthority(
      new ZLinkInstanceActivationAuthority({
        store,
        meshName: 'mesh',
        owner: () => ({ ownerId: 'owner', leaseGeneration: 1n }),
        onReady: (target, route) =>
          claims.trackInstanceAuthority({
            meshName: 'mesh',
            spotId: target.targetSpotId,
            stableType: target.stableType,
            nodeRid: route.targetNodeRid,
            nodeGeneration: route.targetNodeGeneration,
            objectGeneration: route.objectGeneration,
            authorityOwnerGeneration: route.authorityOwnerGeneration,
            ownerId: route.ownerId,
            ownerLeaseGeneration: route.leaseGeneration,
            storeVersion: route.storeVersion
          })
      })
    );
    const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({}, () => 1n));
    const job = ApplicationIngressRecordOwner.create(
      queue,
      await queue.acquire(undefined, 'remote'),
      { close() {} },
      100
    );
    t.after(() => {
      for (const gate of Object.values(release)) gate.resolve();
      job.close();
      foundation.close();
    });
    const target = {
      targetSpotId: 'cold-ready',
      stableType: 'instance',
      targetNodeRid: 'node',
      targetNodeGeneration: 1n,
      targetMeshName: 'mesh',
      descriptorVersion: '1'
    };
    const payload = {
      packetName: 'Notice',
      contentType: 'application/json',
      payload: Buffer.from('{}')
    };
    const parts = [
      wire.encodeInstanceSpotActivationHeader(
        target,
        1n,
        'node',
        undefined,
        'send',
        { high: 1n, low: 2n },
        BigInt(Date.now() + 10000),
        undefined,
        undefined,
        payload
      ),
      payload.payload
    ];
    const ingressed = ingress({
      ...decodeRouteMeshIngress(parts, false),
      parts,
      sourceRoutingId: 'node',
      applicationJobOwner: job
    });
    await Promise.race([held.ready.promise, ingressed.then(() => held.ready.promise)]);
    close = closeContext.close();
    assert.ok(close instanceof Promise, 'External Close must be admitted before Ready completes.');
    let settled = false;
    close.then(() => {
      settled = true;
    });
    assert.equal(settled, false);
    assert.equal(closing, false);
    // The first request is already in memory, so it counts now and is admitted without a new permit.
    const waitingBytes = 4096 + 200;
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
    assert.equal(queue.jobMemoryBytes, waitingBytes);
    const memory = holdJobMemory(queue);
    const heldBytes = queue.jobMemoryBytes;
    release.ready.resolve();
    const mailbox = await admitted.promise;
    assert.equal(queue.snapshot().queuedApplicationJobs, 2n);
    assert.equal(queue.jobMemoryBytes, heldBytes);
    assert.equal(queue.snapshot().capacityWaitCount, 0n);
    memory.releaseBeforeHandler();
    if (handled) {
      const handlerEntered = deferred();
      const handler = manager.executeOnSpot(Instance, 'cold-ready', async () => {
        handlerEntered.resolve();
        await release.handler.promise;
      });
      await handlerEntered.promise;
      assert.equal(settled, false);
      assert.equal(closing, false);
      release.handler.resolve();
      await handler;
    }
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(settled, false);
    assert.equal(closing, false);
    await mailbox.stateful.onTerminalCompletion();
    assert.equal(await close, true);
    assert.equal(closing, true);
    assert.equal((await store.readAuthority(key)).kind, 'missing');
    mailbox.applicationJob.close();
    assert.deepEqual(errors, []);
  });

for (const mode of [
  framework.ZLinkUserSpotExecutionMode.SpotWide,
  framework.ZLinkUserSpotExecutionMode.PerActor
]) {
  for (const phase of ['configure', 'initialize'])
    for (const members of [0, 1]) {
      test(`Target staging Close stays behind Ready and preserves membership: ${mode}/${phase}/${members}`, async (t) => {
        const timerClock = clock();
        let close;
        let closeContext;
        let authorityCalls = 0;
        let closing = 0;
        const ticks = [];
        class Tick {
          handle(_spot, tick) {
            ticks.push(tick);
          }
        }
        class Target {
          async configure() {
            if (phase === 'configure') closeContext = this.context;
            await this.context.addTimer('restored', 100, Tick);
          }
          async onInitialize() {
            if (phase === 'initialize') closeContext = this.context;
            await this.context.addTimer('fresh', 100, Tick);
          }
          onClosing() {
            closing++;
          }
        }
        const manager = new framework.DefaultZLinkSpotManager(
          {
            detachedTaskRunner: new ZLinkRuntimeTaskRunner(
              new ZLinkRuntimeTaskErrorSink(),
              new AbortController().signal
            ),
            spotFactories: [Target],
            userSpotExecutionMode: () => mode,
            beginUserClosingAuthority: async (_mesh, _spot, generation, onCommitted) => {
              assert.equal(generation, 7n);
              authorityCalls++;
              onCommitted();
              return { release: async () => undefined };
            }
          },
          timerClock
        );
        const activation = await manager.prepareRelocationSpot(
          'mesh',
          'user_spot',
          'target',
          Target,
          'target-ready',
          7n,
          9n,
          [
            {
              name: 'restored',
              handlerType: 'Tick',
              periodMs: 100,
              overrunPolicy: framework.ZLinkTimerOverrunPolicy.CatchUpBounded,
              maxCatchUpTicks: 2,
              stopOnUnhandledException: true,
              startedAtUnixMs: timerClock.utcNow() - 700,
              deliveryIndex: 5n,
              lastScheduledIndex: 5n,
              nextDueAtUnixMs: timerClock.utcNow() - 100,
              pendingTicks: [
                {
                  deliveryIndex: 6n,
                  scheduledIndex: 6n,
                  scheduledAtUnixMs: timerClock.utcNow() - 100,
                  skippedTicks: 0n
                }
              ]
            }
          ]
        );
        t.after(() => manager.abortRelocationSpot(activation));
        if (phase === 'configure') close = closeContext.close();
        if (members)
          activation.commitActorJoin({ actorId: 'member', context: { actorId: 'member' } });
        let settled = false;
        if (close)
          close.then(() => {
            settled = true;
          });
        await activation.serial.postBarrierTurn(() => undefined);
        assert.equal(settled, false);
        assert.equal(authorityCalls, 0);
        assert.equal(closing, 0);
        assert.deepEqual(ticks, []);
        const published = manager.publishRelocationSpot(activation, async () => {
          if (phase === 'initialize') close = closeContext.close();
          assert.ok(close);
          close.then(() => {
            settled = true;
          });
          assert.equal(settled, false);
          assert.equal(authorityCalls, 0);
          assert.deepEqual(ticks, []);
          const snapshots = await activation.timers.captureRelocation();
          assert.equal(
            snapshots.find((timer) => timer.name === 'restored').pendingTicks[0].deliveryIndex,
            6n
          );
        });
        await published;
        assert.equal(await close, members === 0);
        assert.equal(authorityCalls, members === 0 ? 1 : 0);
        assert.equal(closing, members === 0 ? 1 : 0);
        if (members) {
          timerClock.fire();
          for (let i = 0; i < 10000 && ticks.length === 0; i++) await Promise.resolve();
          assert.equal(ticks[0].deliveryIndex, 6n);
        }
      });
    }
}

test('Cold Instance staging is hidden and failed Ready discards external Close', async () => {
  let close;
  let closeContext;
  let authorityCalls = 0;
  class Instance {
    onInitialize() {
      closeContext = this.context;
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh', new Map([['instance', Instance]])]]),
    beginInstanceClosingAuthority: async () => {
      authorityCalls++;
      assert.fail('unpublished incarnation cannot begin Closing');
    }
  });
  await manager.materializeInstance(
    'mesh',
    'instance',
    'unpublished-cold',
    1n,
    undefined,
    'first-terminal'
  );
  close = closeContext.close();
  assert.equal(manager.isInstanceMaterialized('mesh', 'instance', 'unpublished-cold'), false);
  await manager.discardInstance('mesh', 'unpublished-cold');
  assert.equal(await close, false);
  assert.equal(authorityCalls, 0);
  assert.equal(manager[inspectRuntime]().hasCloseableActivation('mesh', 'unpublished-cold'), false);
});

for (const boundary of ['register', 'publish']) {
  test(`Ready publication pushes admission without resolve after ${boundary}`, async (t) => {
    const runtime = owner();
    t.after(() => runtime.dispose());
    const registry = runtime.manager.activations;
    const mutate = registry[boundary].bind(registry);
    let publications = 0;
    registry[boundary] = (...args) => {
      const published = mutate(...args);
      publications++;
      const resolve = registry.resolve;
      registry.resolve = () => assert.fail('Publication must push admission without resolve');
      queueMicrotask(() => {
        registry.resolve = resolve;
      });
      return published;
    };
    await runtime.create();
    assert.equal(publications, 1);
    assert.equal(
      registry.activationForClose('mesh', 'ready-room').serialExecutor.isPreparing,
      false
    );
  });
}

const cancellationCases = [];
for (const mode of [
  framework.ZLinkUserSpotExecutionMode.SpotWide,
  framework.ZLinkUserSpotExecutionMode.PerActor
])
  for (const phase of ['create', 'initialize'])
    for (const native of [false, true])
      cancellationCases.push({ mode, phase, native, instance: false });
cancellationCases.push({
  mode: framework.ZLinkUserSpotExecutionMode.SpotWide,
  phase: 'initialize',
  native: false,
  instance: true
});
cancellationCases.push({
  mode: framework.ZLinkUserSpotExecutionMode.SpotWide,
  phase: 'create',
  native: false,
  instance: false,
  lateFailure: true
});
cancellationCases.push({
  mode: framework.ZLinkUserSpotExecutionMode.SpotWide,
  phase: 'initialize',
  native: false,
  instance: true,
  lateFailure: true
});
for (const { mode, phase, native, instance, lateFailure = false } of cancellationCases) {
  test(
    `Preparation cancellation releases ownership: ${mode}/${phase}/native=${native}/instance=${instance}/lateFailure=${lateFailure}`,
    { timeout: 10000 },
    async (t) => {
      const entered = deferred();
      const release = deferred();
      const scopeEntered = deferred();
      const scopeRelease = deferred();
      let scopeStarted = 0;
      let scopeDisposed = 0;
      let callbackExited = false;
      let callbackSignal;
      const {
        resolveLifecycleHandler
      } = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');
      class ScopedResource {
        use() {
          assert.equal(scopeDisposed, 0);
        }
        async dispose() {
          scopeStarted++;
          scopeEntered.resolve();
          await scopeRelease.promise;
          scopeDisposed++;
        }
      }
      const controller = new AbortController();
      const timerClock = clock();
      let activation;
      let timer;
      let close;
      let closeContext;
      let closing = 0;
      let authorityCalls = 0;
      let initialized = 0;
      let ticks = 0;
      let messages = 0;
      let nativeDisposes = 0;
      let activeAdmissions = 0;
      class Tick {
        handle() {
          ticks++;
        }
      }
      async function hold(room, signal) {
        callbackSignal = signal;
        const resource = await resolveLifecycleHandler(room, ScopedResource);
        timer = await room.context.addTimer('cancel-ready', 100, Tick);
        closeContext = room.context;
        entered.resolve();
        await release.promise;
        resource.use();
        assert.equal(timer.isDisposed, false);
        callbackExited = true;
        if (lateFailure) throw new Error('callback failed after request cancellation');
      }
      class Room {
        async onCreate(_request, signal) {
          if (phase === 'create') await hold(this, signal);
          return { accepted: true };
        }
        async onInitialize(signal) {
          initialized++;
          if (phase === 'initialize') await hold(this, signal);
        }
        onClosing() {
          closing++;
        }
      }
      const manager = new framework.DefaultZLinkSpotManager(
        {
          detachedTaskRunner: new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeTaskErrorSink(),
            new AbortController().signal
          ),
          spotFactories: [Room],
          instanceSpotFactories: new Map([['mesh', new Map([['cancel', Room]])]]),
          userSpotExecutionMode: () => mode,
          activationAdmission: {
            acquire: async () => {
              activeAdmissions++;
              return () => {
                activeAdmissions--;
              };
            }
          },
          beginUserClosingAuthority: async (_mesh, _spot, _generation, onCommitted) => {
            authorityCalls++;
            onCommitted();
            return { release: async () => undefined };
          },
          beginInstanceClosingAuthority: async (_mesh, _spot, onCommitted) => {
            authorityCalls++;
            onCommitted();
            return { release: async () => undefined };
          },
          createNativeSpot: native
            ? (_mesh, spotId) => ({
                routingId: spotId,
                lifecycleGeneration: 1n,
                setDispatchHandler() {},
                setSubscription() {},
                subscribe() {
                  return false;
                },
                recvActorLifecycle() {
                  return null;
                },
                drainReply() {
                  return 0;
                },
                drainChannelReply() {
                  return 0;
                },
                recvRoute() {
                  return false;
                },
                onSendReady() {},
                async dispose() {
                  nativeDisposes++;
                }
              })
            : undefined
        },
        timerClock
      );
      let settled = false;
      const creation = instance
        ? manager.materializeInstance(
            'mesh',
            'cancel',
            'cancel-cold',
            1n,
            controller.signal,
            'first-terminal'
          )
        : manager.create('mesh', Room, undefined, controller.signal);
      const creationOutcome = creation.then(
        (value) => {
          settled = true;
          return { value };
        },
        (error) => {
          settled = true;
          return { error };
        }
      );
      t.after(async () => {
        release.resolve();
        scopeRelease.resolve();
        await creationOutcome;
        await close?.catch(() => undefined);
        if (activation) {
          await activation.timers.dispose();
          await activation.serialExecutor.finishPreparation();
          await activation.serialExecutor.close();
          manager.activations.finishClose('mesh', activation.spotId);
        }
      });
      await Promise.race([
        entered.promise,
        creationOutcome.then((outcome) => {
          throw outcome.error ?? new Error('Creation finished before the held callback');
        })
      ]);
      close = closeContext.close();
      close.catch(() => undefined);
      activation = manager.closeOperations.get(`mesh\0${String(closeContext.spotId)}`).activation;
      assert.equal(activation.serialExecutor.isPreparing, true);
      if (instance) assert.equal(activeAdmissions, 1);
      const barrier = activation.executionBarrier;
      const enter = barrier.enter;
      const bothAdmissions = deferred();
      let blockedAdmissions = 0;
      barrier.enter = function () {
        const claim = enter.call(this);
        if (claim instanceof Promise && ++blockedAdmissions >= 2) bothAdmissions.resolve();
        return claim;
      };
      t.after(() => {
        barrier.enter = enter;
      });
      timerClock.fire();
      const application = activation.serial.execute(() => {
        messages++;
      });
      const applicationOutcome = application.then(
        (value) => ({ value }),
        (error) => ({ error })
      );
      await bothAdmissions.promise;
      barrier.enter = enter;
      assert.ok(blockedAdmissions >= 2);
      assert.equal(ticks, 0);
      assert.equal(messages, 0);
      controller.abort();
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(timer.isDisposed, false, 'timer must remain alive until callback terminal');
      assert.equal(scopeStarted, 0, 'scope disposal must wait for callback terminal');
      assert.equal(scopeDisposed, 0);
      assert.equal(nativeDisposes, 0);
      assert.equal(activation.serialExecutor.isPreparing, true);
      assert.equal(activation.serial.applicationAdmissionRefusal(false), undefined);
      assert.equal(callbackSignal, controller.signal);
      assert.equal(callbackSignal.aborted, true);
      assert.equal(settled, false);
      if (instance) assert.equal(activeAdmissions, 1);
      assert.equal(authorityCalls, 0);
      assert.equal(closing, 0);
      assert.equal(ticks, 0);
      assert.equal(messages, 0);
      release.resolve();
      await scopeEntered.promise;
      assert.equal(callbackExited, true);
      assert.equal(scopeDisposed, 0);
      assert.equal(
        activation.serialExecutor.isPreparing,
        true,
        'cleanup remains in the preparation lifecycle'
      );
      assert.equal(nativeDisposes, 0);
      assert.equal(authorityCalls, 0);
      assert.equal(ticks, 0);
      assert.equal(messages, 0);
      scopeRelease.resolve();
      const outcome = await creationOutcome;
      assert.equal(settled, true);
      assert.equal(scopeStarted, 1);
      assert.equal(scopeDisposed, 1);
      assert.equal(outcome.error?.name, 'AbortError');
      assert.equal(activation.serialExecutor.isPreparing, false);
      assert.equal(activeAdmissions, 0);
      assert.equal(await close, false);
      assert.equal(timer.isDisposed, true);
      assert.ok((await applicationOutcome).error);
      assert.equal(authorityCalls, 0);
      assert.equal(closing, 0);
      assert.equal(ticks, 0);
      assert.equal(messages, 0);
      assert.equal(initialized, phase === 'create' ? 0 : 1);
      assert.equal(nativeDisposes, native ? 1 : 0);
      assert.equal(manager.resolveRelocationActivation('mesh', activation.spotId), undefined);
      release.resolve();
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(manager.resolveRelocationActivation('mesh', activation.spotId), undefined);
      assert.equal(authorityCalls, 0);
      assert.equal(messages, 0);
      assert.equal(ticks, 0);
      assert.equal(initialized, phase === 'create' ? 0 : 1);
    }
  );
}

for (const instance of [false, true]) {
  test(`Pre-cancelled preparation does not construct an activation: instance=${instance}`, async () => {
    const cancellation = new AbortController();
    cancellation.abort();
    let constructed = 0;
    let nativeCreated = 0;
    class Room {
      constructor() {
        constructed++;
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner: new ZLinkRuntimeTaskRunner(
        new ZLinkRuntimeTaskErrorSink(),
        new AbortController().signal
      ),
      spotFactories: [Room],
      instanceSpotFactories: new Map([['mesh', new Map([['cancel', Room]])]]),
      createNativeSpot: () => {
        nativeCreated++;
        return undefined;
      }
    });
    await assert.rejects(
      instance
        ? manager.materializeInstance('mesh', 'cancel', 'pre-cancelled', 1n, cancellation.signal)
        : manager.create('mesh', Room, undefined, cancellation.signal),
      { name: 'AbortError' }
    );
    assert.equal(constructed, 0);
    assert.equal(nativeCreated, 0);
  });
}

for (const instance of [false, true]) {
  test(`Initialization callback can cooperatively observe abort: instance=${instance}`, async () => {
    const entered = deferred();
    const controller = new AbortController();
    let callbackTerminal = false;
    let observed;
    async function hold(signal) {
      observed = signal;
      entered.resolve();
      try {
        await new Promise((resolve, reject) => {
          signal.addEventListener('abort', () => reject(signal.reason), { once: true });
        });
      } finally {
        callbackTerminal = true;
      }
    }
    class Room {
      async onCreate(_request, signal) {
        if (!instance) await hold(signal);
        return { accepted: true };
      }
      async onInitialize(signal) {
        if (instance) await hold(signal);
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner: new ZLinkRuntimeTaskRunner(
        new ZLinkRuntimeTaskErrorSink(),
        new AbortController().signal
      ),
      spotFactories: [Room],
      instanceSpotFactories: new Map([['mesh', new Map([['cancel', Room]])]])
    });
    const creation = instance
      ? manager.materializeInstance('mesh', 'cancel', 'cooperative', 1n, controller.signal)
      : manager.create('mesh', Room, undefined, controller.signal);
    await entered.promise;
    controller.abort();
    await assert.rejects(creation, { name: 'AbortError' });
    assert.equal(observed, controller.signal);
    assert.equal(callbackTerminal, true);
    assert.equal(manager[inspectRuntime]().activeActivationCount, 0);
  });
}

test('User Spot publication retains the prepared activation', async (t) => {
  const runtime = owner();
  t.after(() => runtime.dispose());
  await runtime.create();
  assert.ok(runtime.manager.resolveRelocationActivation('mesh', 'ready-room'));
});

function failPublication(runtime, dispose) {
  const registry = runtime.manager.activations;
  const publish = registry.publish.bind(registry);
  const original = new Error('preparation');
  registry.publish = (...args) => {
    registry.publish = publish;
    const activation = publish(...args);
    const executor = activation.serialExecutor;
    const finish = executor.finishPreparation.bind(executor);
    executor.finishPreparation = async () => {
      await finish();
      assert.equal(executor.isPreparing, false);
      if (dispose) activation.nativeSpot = { dispose };
      throw original;
    };
    return activation;
  };
  return original;
}

test('User Spot publication preserves the preparation error and releases the activation', async (t) => {
  const runtime = owner();
  t.after(() => runtime.dispose());
  const original = failPublication(runtime);
  await assert.rejects(runtime.create(), (error) => error === original);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(runtime.manager.activations.activationForClose('mesh', 'ready-room'), undefined);
});

test('User Spot publication completes local disposal before releasing its generation', async (t) => {
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const runtime = owner({ tracker });
  t.after(() => runtime.dispose());
  let calls = 0;
  const original = failPublication(runtime, async () => {
    if (++calls === 1) throw new Error('dispose');
  });
  await assert.rejects(runtime.create(), (error) => error === original);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(tracker.size, 1);
  assert.equal(calls, 1);
  assert.ok(runtime.manager.activations.activationForClose('mesh', 'ready-room'));
  await tracker.settleOnRenewal(runtime.store, () => ({ ownerId: 'owner', leaseGeneration: 1n }));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls, 2);
  assert.equal(tracker.size, 0);
  assert.equal(runtime.manager.activations.activationForClose('mesh', 'ready-room'), undefined);
  await runtime.create();
});

test('User Spot publication keeps renewal available during disposal', async (t) => {
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const runtime = owner({ tracker });
  const gate = deferred();
  t.after(() => runtime.dispose());
  t.after(() => gate.resolve());
  let calls = 0;
  const original = failPublication(runtime, async () => {
    if (++calls === 1) throw new Error('dispose');
    await gate.promise;
  });
  await assert.rejects(runtime.create(), (error) => error === original);
  await new Promise((resolve) => setImmediate(resolve));
  const token = () => ({ ownerId: 'owner', leaseGeneration: 1n });
  await tracker.settleOnRenewal(runtime.store, token);
  const reservation = tracker.track({ kind: 'user_spot', globalId: 'another' }, 'other', {
    owner: token()
  });
  reservation.finishUnconfirmedCleanup();
  let reads = 0;
  await tracker.settleOnRenewal(
    {
      async readAuthority() {
        reads++;
        return {
          kind: 'snapshot',
          pendingCreation: { reservationId: 'other' },
          storeVersion: { value: 'v' }
        };
      },
      async abort() {
        return { kind: 'aborted' };
      }
    },
    token
  );
  assert.equal(reads, 1);
  assert.equal(calls, 2);
  assert.equal(tracker.size, 1);
  gate.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(tracker.size, 0);
});
