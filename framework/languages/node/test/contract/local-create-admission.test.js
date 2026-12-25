'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotCreateState,
  ZLinkSpotKind
} = require('../../packages/framework/dist/contracts');
const {
  ZLinkFrameworkInternalErrorKind,
  internalFrameworkErrorKind
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const { DefaultZLinkActorManager } = require('../../packages/framework/dist/runtime/actors');
const {
  ZLinkPublicSpotManager
} = require('../../packages/framework/dist/runtime/spots/spot-manager-public');
const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  encodeCreationOperationTerminal
} = require('../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { ZLinkFrameworkRuntimeHost } = require('../../packages/framework/dist/runtime/host');
const { ZLinkFrameworkRuntimeState } = require('../../packages/framework/dist/contracts');

const MESH = 'play-mesh';
const SOURCE_RID = 'source-node';
const REMOTE_RID = 'remote-node';
const OWNER = { ownerId: 'owner-1', leaseGeneration: 1n };

const detachedTaskRunner = {
  runDetached(_label, task) {
    Promise.resolve()
      .then(task)
      .catch(() => undefined);
  }
};

function assertFrameworkError(error, expectedKind, expectedInternalKind) {
  assert.ok(
    error instanceof ZLinkFrameworkException,
    `Expected ZLinkFrameworkException, got ${error}`
  );
  assert.equal(error.kind, expectedKind);
  if (expectedInternalKind !== undefined) {
    assert.equal(internalFrameworkErrorKind(error), expectedInternalKind);
  }
}

function createGate({ ownerOpen = () => true, runtimeRefusal } = {}) {
  const gate = new ZLinkRuntimeAdmissionGate(ownerOpen);
  gate.register(MESH);
  if (runtimeRefusal !== undefined) gate.setRuntimeRefusal(runtimeRefusal);
  return gate;
}

function applyClosedState(gate, stateName) {
  if (
    stateName === 'relocation-closed' ||
    stateName === 'relocating' ||
    stateName === 'relocated'
  ) {
    gate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
    return ZLinkFrameworkErrorKind.Unavailable;
  }
  if (stateName === 'draining') {
    gate.close();
    return ZLinkFrameworkErrorKind.ShuttingDown;
  }
  throw new Error(`Unknown closed state: ${stateName}`);
}

function createCountingActorHarness({ existingActorId, hasRemoteTarget = true } = {}) {
  const counts = { reads: 0, reserves: 0, remoteCreates: 0, factoryCalls: 0 };
  const authorities = new Map();
  if (existingActorId !== undefined) {
    authorities.set(existingActorId, {
      kind: 'snapshot',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: OWNER.ownerId,
      ownerLeaseGeneration: OWNER.leaseGeneration,
      storeVersion: { value: 'v1' },
      allocation: {
        state: 'active',
        objectKind: 'actor',
        stableType: 'player',
        descriptor: { meshName: MESH, rid: REMOTE_RID },
        descriptorLifecycleGeneration: 2n,
        capacity: { actors: 1, spots: 0 }
      },
      payload: encodeActorAuthorityIdentity({
        actorType: 'player',
        actor: {
          actorId: existingActorId,
          objectGeneration: 1n,
          meshName: MESH,
          nodeRid: REMOTE_RID
        },
        meshName: MESH,
        ownerNodeGeneration: 2n,
        owner: OWNER,
        state: 'ready',
        spotId: 'entry-remote',
        spotGeneration: 2n,
        spotKind: ZLinkSpotKind.Entry
      })
    });
  }

  const store = {
    async readAuthority(key) {
      counts.reads += 1;
      const found = authorities.get(key.globalId);
      return found ?? { kind: 'missing' };
    },
    async reserve(request) {
      counts.reserves += 1;
      throw new Error(`reserve must not run for '${request.key.globalId}'`);
    },
    async readCreationTerminal() {
      return { kind: 'missing' };
    }
  };

  const coordinator = new ZLinkActorPlacementCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => {
      if (!hasRemoteTarget) return undefined;
      return {
        meshName: MESH,
        nodeRid: REMOTE_RID,
        nodeGeneration: 2n,
        entrySpotId: 'entry-remote',
        owner: OWNER,
        isLocal: false,
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: 1n
      };
    },
    remoteCreate: async () => {
      counts.remoteCreates += 1;
      throw new Error('remoteCreate must not run');
    }
  });

  const admission = createGate();
  const manager = new DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'player',
          {
            create() {
              counts.factoryCalls += 1;
              throw new Error('factory must not run');
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => MESH,
      admission,
      actorRefResolver: {
        async resolveActorRef(actorId) {
          counts.reads += 1;
          const found = authorities.get(actorId);
          if (found === undefined) return undefined;
          return {
            actorId,
            objectGeneration: 1n,
            meshName: MESH,
            nodeRid: REMOTE_RID
          };
        }
      },
      placementCreate: (actorId, actorType, createOnly, call, signal) =>
        coordinator.create(
          actorId,
          actorType,
          createOnly,
          call.meshName,
          Buffer.alloc(0),
          call.timeoutMs ?? 5_000,
          signal
        )
    },
    detachedTaskRunner
  );

  return { admission, counts, authorities, manager };
}

function createCountingSpotHarness({ existingSpotId, hasRemoteTarget = true } = {}) {
  const counts = { reads: 0, reserves: 0, remoteCreates: 0, factoryCalls: 0 };
  const authorities = new Map();
  if (existingSpotId !== undefined) {
    authorities.set(existingSpotId, {
      kind: 'snapshot',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: OWNER.ownerId,
      ownerLeaseGeneration: OWNER.leaseGeneration,
      storeVersion: { value: 'v1' },
      allocation: {
        state: 'active',
        objectKind: 'user_spot',
        stableType: 'room',
        descriptor: { meshName: MESH, rid: REMOTE_RID },
        descriptorLifecycleGeneration: 2n,
        capacity: {
          actors: 0,
          spots: 1,
          spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
        }
      },
      payload: encodeServiceUserSpotAuthorityPayload({
        state: 'ready',
        stableType: 'room',
        spotId: existingSpotId,
        ownerId: OWNER.ownerId,
        ownerLeaseGeneration: OWNER.leaseGeneration,
        ownerMeshName: MESH,
        ownerNodeRid: REMOTE_RID,
        ownerNodeGeneration: 2n
      })
    });
  }

  const store = {
    async readAuthority(key) {
      counts.reads += 1;
      const found = authorities.get(key.globalId);
      return found ?? { kind: 'missing' };
    },
    async reserve(request) {
      counts.reserves += 1;
      throw new Error(`reserve must not run for '${request.key.globalId}'`);
    },
    async readCreationTerminal() {
      return { kind: 'missing' };
    }
  };

  const admission = createGate();
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store,
    admission,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => {
      if (!hasRemoteTarget) return undefined;
      return {
        meshName: MESH,
        nodeRid: REMOTE_RID,
        nodeGeneration: 2n,
        descriptorRevision: 1n,
        owner: OWNER,
        isLocal: false
      };
    },
    remoteCreate: async () => {
      counts.remoteCreates += 1;
      throw new Error('remoteCreate must not run');
    }
  });

  const manager = new ZLinkPublicSpotManager({
    local: {
      beginUserSpotPublication() {},
      publishUserSpot() {},
      abortUserSpotPublication() {},
      async getOrCreateWithAuthority() {
        counts.factoryCalls += 1;
        throw new Error('factory must not run');
      },
      async close() {
        return false;
      }
    },
    coordinator,
    factories: new Map([['play-mesh', new Map([['room', { implementation: class Room {} }]])]]),
    resolver: () => ({
      async resolve(spotId) {
        counts.reads += 1;
        const found = authorities.get(String(spotId));
        if (found === undefined) {
          throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NotFound, 'spot missing');
        }
        return {
          spotKind: ZLinkSpotKind.User,
          targetSpotGeneration: 1n,
          routerChannelId: MESH,
          targetNodeRid: REMOTE_RID
        };
      }
    }),
    isLocalNode: () => false,
    defaultTimeoutMs: 5_000
  });

  return { admission, counts, authorities, manager };
}

test('requireActorCreate and requireSpotCreate never return Rejected when admission is closed', () => {
  const gate = createGate();
  gate.seal(MESH, ZLinkFrameworkInternalErrorKind.RequestRejected);

  assert.throws(
    () => gate.requireActorCreate('actor-1', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.throws(
    () => gate.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );

  const relocGate = createGate();
  relocGate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  assert.throws(
    () => relocGate.requireActorCreate('actor-1', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.throws(
    () => relocGate.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );

  const shutdownGate = createGate();
  shutdownGate.close();
  assert.throws(
    () => shutdownGate.requireActorCreate('actor-1', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  );
  assert.throws(
    () => shutdownGate.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  );
});

test('create admission priority: InvalidOperation before admission refusal before paused execution right', () => {
  let ownerOpen = false;
  let refusal = ZLinkFrameworkInternalErrorKind.InvalidOperation;
  const gate = createGate({
    ownerOpen: () => ownerOpen,
    runtimeRefusal: () => refusal
  });
  gate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);

  assert.throws(
    () => gate.requireActorCreate('actor-1', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.throws(
    () => gate.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );

  refusal = undefined;
  assert.throws(
    () => gate.requireActorCreate('actor-1', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.throws(
    () => gate.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );

  gate.openMembershipAdmission();
  assert.throws(
    () => gate.requireActorCreate('actor-1', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  );
  assert.throws(
    () => gate.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  );

  ownerOpen = true;
  gate.requireActorCreate('actor-1', MESH);
  gate.requireSpotCreate('User Spot create', MESH);
});

test('already-accepted actor create continuation completes when relocation closes admission while nested public creates are rejected', async () => {
  const gate = createGate();
  await gate.runMembershipOperation('Accepted create', async () => {
    gate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
    gate.requireAcceptedActorCreate('actor-1', MESH);
    assert.throws(
      () => gate.requireActorCreate('actor-nested', MESH),
      (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
    );
    assert.throws(
      () => gate.requireSpotCreate('User Spot create', MESH),
      (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
    );
  });
  assert.throws(
    () => gate.requireActorCreate('actor-2', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
});

for (const stateName of ['relocating', 'draining']) {
  test(`public Actor and User Spot Create/GetOrCreate called inside an accepted factory callback fail before Store read when ${stateName}`, async () => {
    const actorHarness = createCountingActorHarness({ hasRemoteTarget: true });
    const spotHarness = createCountingSpotHarness({ hasRemoteTarget: true });
    const expectedActor = applyClosedState(new ZLinkRuntimeAdmissionGate(), stateName);

    await actorHarness.admission.runMembershipOperation('Outer accepted create', async () => {
      applyClosedState(actorHarness.admission, stateName);
      await assert.rejects(
        () => actorHarness.manager.create('nested-actor', 'player').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expectedActor);
          return true;
        }
      );
      await assert.rejects(
        () => actorHarness.manager.getOrCreate('nested-actor', 'player').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expectedActor);
          return true;
        }
      );
    });

    await spotHarness.admission.runMembershipOperation('Outer accepted create', async () => {
      applyClosedState(spotHarness.admission, stateName);
      await assert.rejects(
        () => spotHarness.manager.create('room').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expectedActor);
          return true;
        }
      );
      await assert.rejects(
        () => spotHarness.manager.getOrCreate('nested-spot', 'room').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expectedActor);
          return true;
        }
      );
    });

    assert.equal(actorHarness.counts.reads, 0);
    assert.equal(actorHarness.counts.reserves, 0);
    assert.equal(actorHarness.counts.remoteCreates, 0);
    assert.equal(actorHarness.counts.factoryCalls, 0);
    assert.equal(spotHarness.counts.reads, 0);
    assert.equal(spotHarness.counts.reserves, 0);
    assert.equal(spotHarness.counts.remoteCreates, 0);
    assert.equal(spotHarness.counts.factoryCalls, 0);
  });
}

for (const stateName of ['relocation-closed', 'relocating', 'relocated', 'draining']) {
  for (const scenario of ['new-with-remote-target', 'existing-object']) {
    test(`local Actor Create and GetOrCreate fail before Store read when ${stateName} (${scenario})`, async () => {
      const existingId = scenario === 'existing-object' ? 'actor-existing' : undefined;
      const harness = createCountingActorHarness({
        existingActorId: existingId,
        hasRemoteTarget: scenario === 'new-with-remote-target'
      });
      const expected = applyClosedState(harness.admission, stateName);
      const targetId = existingId ?? 'actor-new';

      await assert.rejects(
        () => harness.manager.create(targetId, 'player').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expected);
          return true;
        }
      );
      await assert.rejects(
        () => harness.manager.getOrCreate(targetId, 'player').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expected);
          return true;
        }
      );

      assert.equal(harness.counts.reads, 0);
      assert.equal(harness.counts.reserves, 0);
      assert.equal(harness.counts.remoteCreates, 0);
      assert.equal(harness.counts.factoryCalls, 0);
      assert.equal(harness.authorities.has('actor-new'), false);

      if (existingId !== undefined) {
        const found = await harness.manager.find(existingId);
        assert.equal(found?.actorId, existingId);
      }
    });

    test(`local User Spot Create and GetOrCreate fail before Store read when ${stateName} (${scenario})`, async () => {
      const existingId = scenario === 'existing-object' ? 'spot-existing' : undefined;
      const harness = createCountingSpotHarness({
        existingSpotId: existingId,
        hasRemoteTarget: scenario === 'new-with-remote-target'
      });
      const expected = applyClosedState(harness.admission, stateName);
      const targetId = existingId ?? 'spot-new';

      await assert.rejects(
        () => harness.manager.create('room').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expected);
          return true;
        }
      );
      await assert.rejects(
        () => harness.manager.getOrCreate(targetId, 'room').inMesh(MESH).submit(),
        (error) => {
          assertFrameworkError(error, expected);
          return true;
        }
      );

      assert.equal(harness.counts.reads, 0);
      assert.equal(harness.counts.reserves, 0);
      assert.equal(harness.counts.remoteCreates, 0);
      assert.equal(harness.counts.factoryCalls, 0);
      assert.equal(harness.authorities.has('spot-new'), false);

      if (existingId !== undefined) {
        const found = await harness.manager.find(existingId);
        assert.equal(found?.spotId, existingId);
      }
    });
  }
}

test('call misuse errors take precedence over closed local create admission', async () => {
  const actorHarness = createCountingActorHarness();
  actorHarness.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  await assert.rejects(
    () => actorHarness.manager.create('a', 'player').inMesh('other-mesh').submit(),
    (error) => error instanceof Error
  );
  assert.equal(actorHarness.counts.reads, 0);

  const spotHarness = createCountingSpotHarness();
  spotHarness.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  const call = spotHarness.manager.create('room').inMesh(MESH);
  await assert.rejects(
    () => call.submit(),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  await assert.rejects(
    () => call.submit(),
    (error) => error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(spotHarness.counts.reads, 0);
});

test('local Actor and User Spot create returns Unavailable over paused execution right when closed for relocation', async () => {
  const actorHarness = createCountingActorHarness();
  actorHarness.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  // Simulate execution right temporarily closed while relocation membership admission is closed.
  const actorGate = new ZLinkRuntimeAdmissionGate(() => false);
  actorGate.register(MESH);
  actorGate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  const actorManager = new DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'player',
          {
            create() {
              throw new Error('factory must not run');
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => MESH,
      admission: actorGate,
      placementCreate: async () => {
        throw new Error('placementCreate must not run');
      }
    },
    detachedTaskRunner
  );
  await assert.rejects(
    () => actorManager.create('actor-1', 'player').inMesh(MESH).submit(),
    (error) => {
      assertFrameworkError(error, ZLinkFrameworkErrorKind.Unavailable);
      return true;
    }
  );

  const spotCounts = { reads: 0 };
  const spotCoordinator = new ZLinkUserSpotCreationCoordinator({
    store: {
      async readAuthority() {
        spotCounts.reads += 1;
        return { kind: 'missing' };
      },
      async reserve() {
        throw new Error('reserve must not run');
      },
      async readCreationTerminal() {
        return { kind: 'missing' };
      }
    },
    admission: actorGate,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => undefined
  });
  await assert.rejects(
    () =>
      spotCoordinator.getOrCreate(
        {
          meshName: MESH,
          spotId: 'spot-1',
          stableType: 'room',
          requestPayload: Buffer.alloc(0),
          timeoutMs: 5_000
        },
        async () => {
          throw new Error('materialize must not run');
        }
      ),
    (error) => {
      assertFrameworkError(error, ZLinkFrameworkErrorKind.Unavailable);
      return true;
    }
  );
  assert.equal(spotCounts.reads, 0);
});

test('non-serving remote Actor and User Spot create distinguishes relocation from shutdown and replays stored terminal', async () => {
  const actorAbortCalls = [];
  const actorOp = { high: 1n, low: 2n };
  const actorRecord = {
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: 1n,
    operation: actorOp,
    actorId: 'actor-remote',
    stableType: 'player',
    reservation: {
      reservationId: 'res-1',
      expectedStoreVersion: 'v1',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: REMOTE_RID,
      targetNodeGeneration: 2n,
      targetOwnerId: OWNER.ownerId,
      targetOwnerLeaseGeneration: OWNER.leaseGeneration,
      pendingCapacityDelta: 1
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000)
  };
  let actorTerminal = { kind: 'missing' };
  const actorCoord = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return {
          kind: 'snapshot',
          objectGeneration: 1n,
          authorityOwnerGeneration: 1n,
          ownerId: OWNER.ownerId,
          ownerLeaseGeneration: OWNER.leaseGeneration,
          storeVersion: { value: 'v1' },
          pendingCreation: { reservationId: 'res-1' },
          allocation: {
            state: 'reserved',
            objectKind: 'actor',
            stableType: 'player',
            descriptor: { meshName: MESH, rid: REMOTE_RID },
            descriptorLifecycleGeneration: 2n,
            capacity: { actors: 1, spots: 0 }
          },
          payload: Buffer.alloc(0)
        };
      },
      async readCreationTerminal() {
        return actorTerminal;
      },
      async abort(request) {
        actorAbortCalls.push(request);
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('unused');
    }
  });

  await assert.rejects(
    () =>
      actorCoord.handleNonServingRemoteCreate(
        actorRecord,
        new AbortController().signal,
        ZLinkFrameworkInternalErrorKind.SpotMoving
      ),
    (error) => {
      assertFrameworkError(
        error,
        ZLinkFrameworkErrorKind.Unavailable,
        ZLinkFrameworkInternalErrorKind.RouteNotConnected
      );
      return true;
    }
  );
  await assert.rejects(
    () =>
      actorCoord.handleNonServingRemoteCreate(
        actorRecord,
        new AbortController().signal,
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown
      ),
    (error) => {
      assertFrameworkError(
        error,
        ZLinkFrameworkErrorKind.ShuttingDown,
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown
      );
      return true;
    }
  );
  assert.equal(actorAbortCalls.length, 2);

  actorTerminal = {
    kind: 'found',
    terminalEnvelope: encodeCreationOperationTerminal({
      terminalResult: RequestResult.Ok,
      failureCode: ServiceWireFrameworkErrorCode.none,
      creation: { createResult: 'rejected' }
    })
  };
  const actorReplayed = await actorCoord.handleNonServingRemoteCreate(
    actorRecord,
    new AbortController().signal,
    ZLinkFrameworkInternalErrorKind.RuntimeShutdown
  );
  assert.equal(actorReplayed.tail?.kind, 'actorCreate');
  assert.equal(actorReplayed.tail?.createResult, 'rejected');

  const spotAbortCalls = [];
  const spotRecord = {
    meshName: MESH,
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: 1n,
    operation: { high: 3n, low: 4n },
    spotId: 'spot-remote',
    stableType: 'room',
    reservation: {
      reservationId: 'res-spot-1',
      expectedStoreVersion: 'v1',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: REMOTE_RID,
      targetNodeGeneration: 2n,
      targetOwnerId: OWNER.ownerId,
      targetOwnerLeaseGeneration: OWNER.leaseGeneration,
      pendingCapacityDelta: 1
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000)
  };
  let spotTerminal = { kind: 'missing' };
  const spotCoord = new ZLinkUserSpotCreationCoordinator({
    store: {
      async readAuthority() {
        return {
          kind: 'snapshot',
          objectGeneration: 1n,
          authorityOwnerGeneration: 1n,
          ownerId: OWNER.ownerId,
          ownerLeaseGeneration: OWNER.leaseGeneration,
          storeVersion: { value: 'v1' },
          pendingCreation: { reservationId: 'res-spot-1' },
          allocation: {
            state: 'reserved',
            objectKind: 'user_spot',
            stableType: 'room',
            descriptor: { meshName: MESH, rid: REMOTE_RID },
            descriptorLifecycleGeneration: 2n,
            capacity: {
              actors: 0,
              spots: 1,
              spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
            }
          },
          payload: Buffer.alloc(0)
        };
      },
      async readCreationTerminal() {
        return spotTerminal;
      },
      async abort(request) {
        spotAbortCalls.push(request);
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

  await assert.rejects(
    () =>
      spotCoord.handleNonServingRemoteCreate(
        spotRecord,
        new AbortController().signal,
        ZLinkFrameworkInternalErrorKind.SpotMoving
      ),
    (error) => {
      assertFrameworkError(
        error,
        ZLinkFrameworkErrorKind.Unavailable,
        ZLinkFrameworkInternalErrorKind.RouteNotConnected
      );
      return true;
    }
  );
  await assert.rejects(
    () =>
      spotCoord.handleNonServingRemoteCreate(
        spotRecord,
        new AbortController().signal,
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown
      ),
    (error) => {
      assertFrameworkError(
        error,
        ZLinkFrameworkErrorKind.ShuttingDown,
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown
      );
      return true;
    }
  );
  assert.equal(spotAbortCalls.length, 2);

  spotTerminal = {
    kind: 'found',
    terminalEnvelope: encodeCreationOperationTerminal({
      terminalResult: RequestResult.Ok,
      failureCode: ServiceWireFrameworkErrorCode.none,
      creation: { createResult: 'rejected' }
    })
  };
  const spotReplayed = await spotCoord.handleNonServingRemoteCreate(
    spotRecord,
    new AbortController().signal,
    ZLinkFrameworkInternalErrorKind.RuntimeShutdown
  );
  assert.equal(spotReplayed.result.state, ZLinkSpotCreateState.Rejected);
});

test('Instance Spot cold activation request guard is not blocked by relocation membership admission closure', () => {
  const gate = createGate();
  gate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  gate.requireRequest('Instance Ready confirmation', MESH);
  assert.equal(gate.isMembershipAdmissionOpen, false);
});

test('host runtime keeps membership admission closed across Relocating and Relocated and switches to ShuttingDown on Draining', () => {
  const gate = createGate();
  const host = Object.create(ZLinkFrameworkRuntimeHost.prototype);
  host.admission = gate;
  host.runtimeState = ZLinkFrameworkRuntimeState.Relocating;
  gate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);

  assert.throws(
    () => host.admission.requireActorCreate('a', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  host.runtimeState = ZLinkFrameworkRuntimeState.Relocated;
  assert.throws(
    () => host.admission.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );

  host.admission.close();
  host.runtimeState = ZLinkFrameworkRuntimeState.Draining;
  assert.throws(
    () => host.admission.requireActorCreate('a', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  );
  assert.throws(
    () => host.admission.requireSpotCreate('User Spot create', MESH),
    (error) => error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  );
});
