'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState,
  ZLinkObjectRole,
  ZLinkSpotCloseReason,
  ZLinkSpotKind,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/contracts');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist/contracts');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const { DefaultZLinkActorManager } = require('../../packages/framework/dist/runtime/actors');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const { createFakeRelocationHost } = require('./helpers/fake-relocation-host');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
const {
  MeshPeerRuntimeState
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  encodeServiceInstanceAuthorityPayload,
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const {
  ZLinkSpotActivation
} = require('../../packages/framework/dist/runtime/spots/spot-activation-state');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const {
  ZLinkActorLocationClaims
} = require('../../packages/framework/dist/runtime/locations/actor-location-claims');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const deferred = require('./helpers/deferred.cjs');

function gate() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const MESH = 'mesh-closing';
const SOURCE_RID = 'node-source';
const TARGET_RID = 'node-target';
const OWNER_ID = 'owner-1';
class TestSpot {}

function targetDescriptor(
  actorTypes = ['Worker', 'DepartingWorker'],
  actorLimit = 0,
  spotLimit = 0
) {
  return {
    meshName: MESH,
    rid: TARGET_RID,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    endpoint: 'tcp://target',
    applicationVersion: 1n,
    entrySpotId: TARGET_RID,
    objectRole: ZLinkObjectRole.Server,
    placementWeight: 100,
    state: ZLinkFrameworkRuntimeState.Serving,
    ownerId: OWNER_ID,
    leaseGeneration: 1n,
    securityIdentity: TARGET_RID,
    updatedAt: new Date(),
    activationConcurrency: { active: 0, limit: 0 },
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: actorLimit },
      spots: { active: 0, reserved: 0, limit: spotLimit },
      spotTypes: [
        {
          objectKind: 'user_spot',
          stableType: 'Room',
          active: 0,
          reserved: 0,
          limit: spotLimit
        },
        { objectKind: 'instance_spot', stableType: 'Room', active: 0, reserved: 0, limit: 0 }
      ]
    },
    objectCapabilities: [
      {
        objectKind: 'actor',
        stableType: 'Worker',
        policy: 'recreate',
        hasSnapshotAdapter: false,
        limit: actorLimit,
        entryAccepted: true
      },
      ...(actorTypes.includes('DepartingWorker')
        ? [
            {
              objectKind: 'actor',
              stableType: 'DepartingWorker',
              policy: 'recreate',
              hasSnapshotAdapter: false,
              limit: actorLimit,
              entryAccepted: true
            }
          ]
        : []),
      {
        objectKind: 'user_spot',
        stableType: 'Room',
        policy: 'recreate',
        hasSnapshotAdapter: false,
        limit: spotLimit,
        entryAccepted: spotLimit > 0
      },
      {
        objectKind: 'instance_spot',
        stableType: 'Room',
        policy: 'recreate',
        hasSnapshotAdapter: false,
        limit: 0,
        entryAccepted: false
      }
    ]
  };
}

function actorSnapshot(actorId, state = 'ready', stableType = 'Worker', nodeRid = SOURCE_RID) {
  return {
    kind: 'snapshot',
    storeVersion: { value: `actor-${actorId}-${state}` },
    payload: encodeActorAuthorityIdentity({
      state,
      actorType: stableType,
      actor: { actorId, objectGeneration: 1n, meshName: MESH, nodeRid },
      owner: { ownerId: OWNER_ID, leaseGeneration: 1n },
      ownerNodeGeneration: 1n,
      meshName: MESH,
      spotId: SOURCE_RID,
      spotGeneration: 1n,
      spotKind: ZLinkSpotKind.Entry
    }),
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: OWNER_ID,
    ownerLeaseGeneration: 1n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType,
      descriptor: { meshName: MESH, rid: SOURCE_RID },
      descriptorLifecycleGeneration: 1n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  };
}

function spotSnapshot(kind, spotId, state = 'ready', stableType = 'Room', nodeRid = SOURCE_RID) {
  const payload =
    kind === 'user_spot'
      ? encodeServiceUserSpotAuthorityPayload({
          state,
          stableType,
          spotId,
          ownerId: OWNER_ID,
          ownerLeaseGeneration: 1n,
          ownerMeshName: MESH,
          ownerNodeRid: nodeRid,
          ownerNodeGeneration: 1n
        })
      : encodeServiceInstanceAuthorityPayload({
          state,
          stableType,
          spotId,
          ownerId: OWNER_ID,
          ownerLeaseGeneration: 1n,
          ownerMeshName: MESH,
          ownerNodeRid: nodeRid,
          ownerNodeGeneration: 1n
        });
  return {
    kind: 'snapshot',
    storeVersion: { value: `${kind}-${spotId}-${state}` },
    payload,
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: OWNER_ID,
    ownerLeaseGeneration: 1n,
    allocation: {
      state: 'active',
      objectKind: kind,
      stableType,
      descriptor: { meshName: MESH, rid: SOURCE_RID },
      descriptorLifecycleGeneration: 1n,
      capacity: { actors: 0, spots: 1 }
    },
    storeNow: new Date()
  };
}

function createActorState(actorId, actorType = 'Worker', spotId = undefined) {
  const state = new ZLinkActorRuntimeState(actorId);
  state.rememberMeshName(MESH);
  const context = {
    actorId,
    meshName: MESH,
    markAuthorityAbsent() {}
  };
  state.getOrStartCreation(actorType, false, async () => ({ status: 'created', actor: {} }));
  state.bindActor({ context }, context);
  state.setNativeActorRef({ actorId, generation: 1n, nodeRid: SOURCE_RID });
  state.markLocationOwned();
  if (spotId !== undefined) state.setJoinedSpot(spotId, undefined, 1n, 1n);
  return state;
}

function createRuntimeHarness({
  storeRead,
  actorStates = [],
  spotActivations = [],
  spotClosing = () => false,
  pendingSpotCloseDecision = () => undefined,
  onPrepareActor = async () => {},
  onCaptureSpot = async () => {},
  onRunCoordinator = async () => {},
  actorTransferOverride,
  descriptors = [targetDescriptor()],
  liveDescriptors = async () => (typeof descriptors === 'function' ? descriptors() : descriptors)
}) {
  const actorMap = new Map(actorStates.map((state) => [state.actorId, state]));
  const events = [];
  let storeRevision = 0;
  const writtenRelocations = new Map();
  const runtime = new ZLinkHostServiceRelocationRuntime({
    registration: {
      spotNodes: new Map([
        [
          MESH,
          {
            actorFactoryRegistrations: {
              Worker: { relocation: { kind: 'recreate' } },
              DepartingWorker: { relocation: { kind: 'recreate' } }
            },
            spotFactoryRegistrations: {
              Room: { implementation: TestSpot, relocation: { kind: 'recreate' } }
            },
            instanceSpotFactoryRegistrations: {
              Room: { implementation: TestSpot, relocation: { kind: 'recreate' } }
            }
          }
        ]
      ])
    },
    currentOwner: () => ({ ownerId: OWNER_ID, leaseGeneration: 1n }),
    locationStore: () => ({
      readAuthority: async (key, signal) => {
        const snapshot = await storeRead(key, signal);
        const saved = writtenRelocations.get(key.value);
        if (snapshot?.kind === 'snapshot' && saved !== undefined) {
          return {
            ...snapshot,
            storeVersion: saved.storeVersion,
            relocation: saved.relocation
          };
        }
        return snapshot;
      },
      storeAggregateInventory: async () => '0'.repeat(64)
    }),
    writeAuthority: async (key, _expected, mutation) => {
      storeRevision += 1;
      const storeVersion = { value: `v-${storeRevision}` };
      writtenRelocations.set(key.value, { storeVersion, relocation: mutation.relocation });
      return {
        kind: 'stored',
        snapshot: {
          key,
          storeVersion,
          relocation: mutation.relocation
        }
      };
    },
    liveDescriptors,
    localDescriptor: () => ({
      rid: SOURCE_RID,
      lifecycleGeneration: 1n,
      applicationVersion: 1n
    }),
    actorManager: () => ({
      getState: (id) => actorMap.get(id),
      snapshotStates: () => [...actorMap.values()],
      completeRelocationSource: async () => {},
      detachRelocationSource: () => {}
    }),
    spotManager: () => ({
      relocationActivations: () => spotActivations,
      isSpotClosing: spotClosing,
      pendingSpotCloseDecision,
      executeActorTurn: (_mesh, _spotId, _actorId, op) => op(),
      completeRelocationSource: () => {}
    }),
    actorTransfer: actorTransferOverride ?? {
      prepareMaintenanceSession: async (actor, state) => {
        events.push(`actor:seal:${state.actorId}`);
        await onPrepareActor(actor, state);
        return {
          handoffBacklog: [],
          commit: async () => {},
          rollback: async () => {
            events.push(`actor:rollback:${state.actorId}`);
          },
          discard: async () => {}
        };
      }
    },
    meshNode: () => ({
      status: () => ({ routingId: SOURCE_RID, lifecycleGeneration: 1n }),
      peers: () => [
        { routingId: TARGET_RID, lifecycleGeneration: 1n, state: MeshPeerRuntimeState.Serving }
      ],
      freezeSpotRelocationIngress: async () => [],
      sealSpotMessageFollowIngress: (spot) => {
        events.push('spot:follow-seal');
        return { spotId: spot?.spot?.spotId ?? 'spot' };
      },
      abortSpotMessageFollowIngress: () => true,
      commitSpotMessageFollowIngress: async () => {}
    })
  });
  runtime.waitForRelocationBudgetHeadroom = async () => {};
  runtime.runCoordinator = async (_mesh, _target, authority, captured) => {
    events.push(`coordinate:${authority.allocation.objectKind}`);
    await onRunCoordinator(authority, captured);
  };
  return { runtime, actorMap, events };
}

function createSpotActivationFixture(spotId, executionMode, onCapture) {
  return {
    spotId,
    meshName: MESH,
    executionMode,
    spotType: TestSpot,
    objectGeneration: 1n,
    domain: { kind: executionMode === undefined ? 'instance' : 'user' },
    serial: new ZLinkSpotSerialTurnExecutor(),
    captureRelocation: async () => {
      await onCapture?.(spotId);
      return { timers: [] };
    },
    abortRelocation: () => true,
    commitActorDeparture: () => {},
    memberActorIds: () => [].values()
  };
}

test('Actor destroyed before relocation begins is skipped while companion relocates', async () => {
  const closingActor = createActorState('actor-closing');
  const companion = createActorState('actor-companion');
  const { runtime, actorMap, events } = createRuntimeHarness({
    actorStates: [closingActor, companion],
    storeRead: async (key) => {
      if (key.value === encodeAuthorityKey('actor', 'actor-closing').value) {
        return { kind: 'missing' };
      }
      return actorSnapshot('actor-companion');
    }
  });
  closingActor.clearAfterDestroy(true);
  actorMap.delete('actor-closing');

  await runtime.relocateMesh(MESH);

  assert.deepEqual(events, ['actor:seal:actor-companion', 'coordinate:actor']);
});

test('Actor whose authority is missing after standalone_actor.begin is skipped once removed', async () => {
  const closingActor = createActorState('actor-gone');
  const { runtime, actorMap, events } = createRuntimeHarness({
    actorStates: [closingActor],
    storeRead: async () => {
      closingActor.clearAfterDestroy(true);
      actorMap.delete('actor-gone');
      return { kind: 'missing' };
    }
  });

  await runtime.relocateStandaloneActor(MESH, closingActor, targetDescriptor(), 1n);

  assert.deepEqual(events, []);
});

test('Standalone Actor destroyed during authority read is skipped after Closing is returned', async () => {
  const closingActor = createActorState('actor-destroyed-during-read');
  const { runtime, actorMap, events } = createRuntimeHarness({
    actorStates: [closingActor],
    storeRead: async () => {
      await Promise.resolve();
      closingActor.clearAfterDestroy(true);
      actorMap.delete('actor-destroyed-during-read');
      return actorSnapshot('actor-destroyed-during-read', 'closing');
    }
  });

  await runtime.relocateStandaloneActor(MESH, closingActor, targetDescriptor(), 1n);

  assert.deepEqual(events, []);
});

test('PerActor Spot member Actor destroyed during shell batch is skipped before reading spot authority', async () => {
  const member = createActorState('member-closing', 'Worker', 'per-actor-spot');
  const shell = createSpotActivationFixture('per-actor-spot', ZLinkUserSpotExecutionMode.PerActor);
  let memberSpotReads = 0;
  const { runtime, actorMap, events } = createRuntimeHarness({
    actorStates: [member],
    spotActivations: [shell],
    storeRead: async (key) => {
      if (key.value === encodeAuthorityKey('user_spot', 'per-actor-spot').value) {
        if (events.includes('coordinate:user_spot')) memberSpotReads += 1;
        return spotSnapshot('user_spot', 'per-actor-spot');
      }
      return actorSnapshot('member-closing');
    },
    onRunCoordinator: async (authority) => {
      if (authority.allocation.objectKind === 'user_spot') {
        member.clearAfterDestroy(true);
        actorMap.delete('member-closing');
      }
    }
  });

  await runtime.relocateMesh(MESH);

  assert.equal(memberSpotReads, 0);
  assert.deepEqual(events, ['spot:follow-seal', 'coordinate:user_spot']);
});

for (const [kind, mode] of [
  ['actor'],
  ['user_spot', ZLinkUserSpotExecutionMode.SpotWide],
  ['user_spot', ZLinkUserSpotExecutionMode.PerActor],
  ['instance_spot']
]) {
  for (const [field, overrides, nodeRid] of [
    ['match', {}, SOURCE_RID],
    ['objectGeneration', { objectGeneration: 2n }, SOURCE_RID],
    ['ownerId', { ownerId: 'other' }, SOURCE_RID],
    ['ownerLeaseGeneration', { ownerLeaseGeneration: 2n }, SOURCE_RID],
    ['ownerNodeRid', {}, TARGET_RID],
    ['lifecycleGeneration', {}, SOURCE_RID]
  ]) {
    test(`${kind} ${mode ?? ''} Closing authority: ${field}`, async () => {
      const id = `closing-${kind}`;
      const snapshot =
        kind === 'actor'
          ? actorSnapshot(id, 'closing', 'Worker', nodeRid)
          : spotSnapshot(kind, id, 'closing', 'Room', nodeRid);
      if (field === 'lifecycleGeneration') snapshot.allocation.descriptorLifecycleGeneration = 2n;
      const { runtime, events } = createRuntimeHarness({
        actorStates: kind === 'actor' ? [createActorState(id)] : [],
        spotActivations: kind === 'actor' ? [] : [createSpotActivationFixture(id, mode)],
        storeRead: async () => ({ ...snapshot, ...overrides })
      });

      const relocation = runtime.relocateMesh(MESH);
      if (field === 'match') await relocation;
      else await assert.rejects(relocation, /Closing authority .* does not match/);
      assert.deepEqual(events, []);
    });
  }
}

test('SpotWide User Spot that enters Closing after member session prep rolls back sessions and skips', async () => {
  const member = createActorState('member-1', 'Worker', 'wide-spot');
  const activation = createSpotActivationFixture('wide-spot', ZLinkUserSpotExecutionMode.SpotWide);
  let spotClosing = false;
  const { runtime, events } = createRuntimeHarness({
    actorStates: [member],
    spotActivations: [activation],
    spotClosing: () => spotClosing,
    storeRead: async (key) => {
      if (key.value === encodeAuthorityKey('user_spot', 'wide-spot').value) {
        return spotSnapshot('user_spot', 'wide-spot');
      }
      return actorSnapshot('member-1');
    },
    onPrepareActor: async () => {
      spotClosing = true;
    }
  });

  await runtime.relocateMesh(MESH);

  assert.deepEqual(events, ['actor:seal:member-1', 'actor:rollback:member-1']);
});

test('relocateMesh preserves real failure when another unit was skipped as closing', async () => {
  const closingActor = createActorState('actor-closing');
  const failingActor = createActorState('actor-failing');
  const realFailure = new Error('target unavailable');
  const { runtime } = createRuntimeHarness({
    actorStates: [closingActor, failingActor],
    storeRead: async (key) => {
      if (key.value === encodeAuthorityKey('actor', 'actor-closing').value) {
        return actorSnapshot('actor-closing', 'closing');
      }
      return actorSnapshot('actor-failing');
    },
    onRunCoordinator: async () => {
      throw realFailure;
    }
  });

  await assert.rejects(runtime.relocateMesh(MESH), (error) => {
    assert.equal(error, realFailure);
    return true;
  });
});

for (const casCommits of [true, false]) {
  test(`Standalone Actor relocation waits for pending Closing CAS (${casCommits ? 'committed' : 'failed'}) without waiting for OnDestroy`, async () => {
    const actor = createActorState('actor-pending');
    const accepted = gate();
    const terminal = deferred();
    actor.getOrStartDestroy(SOURCE_RID, () => ({
      accepted: accepted.promise,
      terminal: terminal.promise,
      callerTurns: new Set()
    }));
    const originalAwaitDecision = actor.awaitClosingDecision.bind(actor);
    const decisionWaiting = deferred();
    actor.awaitClosingDecision = () => {
      const promise = originalAwaitDecision();
      decisionWaiting.resolve();
      return promise;
    };
    const { runtime, events } = createRuntimeHarness({
      actorStates: [actor],
      storeRead: async () => actorSnapshot('actor-pending')
    });

    let settled = false;
    const relocation = runtime
      .relocateStandaloneActor(MESH, actor, targetDescriptor(), 1n)
      .finally(() => {
        settled = true;
      });
    await decisionWaiting.promise;
    assert.equal(settled, false);
    assert.deepEqual(events, []);

    if (casCommits) {
      accepted.resolve();
      // terminal (OnDestroy) remains unresolved on purpose.
      await relocation;
      assert.deepEqual(events, []);
      assert.equal(actor.isClosingConfirmed, true);
      terminal.resolve();
    } else {
      accepted.reject(new Error('closing write failed'));
      await relocation;
      assert.deepEqual(events, ['actor:seal:actor-pending', 'coordinate:actor']);
      assert.equal(actor.isClosingConfirmed, false);
      assert.equal(actor.isDestroying, false);
      terminal.resolve();
    }
  });
}

for (const casCommits of [true, false]) {
  test(`Bound-session Actor handles Destroy starting during prepareMaintenanceSession (${casCommits ? 'skip' : 'retry'})`, async () => {
    const actor = createActorState('actor-bound');
    const accepted = gate();
    const terminal = deferred();
    let calls = 0;
    const { runtime, events } = createRuntimeHarness({
      actorStates: [actor],
      storeRead: async () => actorSnapshot('actor-bound'),
      actorTransferOverride: {
        prepareMaintenanceSession: async (_actor, state) => {
          calls += 1;
          if (calls === 1) {
            state.getOrStartDestroy(SOURCE_RID, () => ({
              accepted: accepted.promise,
              terminal: terminal.promise,
              callerTurns: new Set()
            }));
            if (casCommits) accepted.resolve();
            else accepted.reject(new Error('closing CAS failed'));
            throw new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.Unavailable,
              'Actor has a pending lifecycle operation.',
              true
            );
          }
          events.push(`actor:seal:${state.actorId}`);
          return {
            handoffBacklog: [],
            commit: async () => {},
            rollback: async () => {},
            discard: async () => {}
          };
        }
      }
    });

    await runtime.relocateStandaloneActor(MESH, actor, targetDescriptor(), 1n);

    if (casCommits) {
      assert.equal(calls, 1);
      assert.deepEqual(events, []);
    } else {
      assert.equal(calls, 2);
      assert.deepEqual(events, ['actor:seal:actor-bound', 'coordinate:actor']);
    }
    terminal.resolve();
  });
}

for (const mode of ['explicit', 'application_signaled']) {
  for (const casCommits of [true, false]) {
    test(`Spot manager close (${mode}, ${casCommits ? 'committed' : 'failed'}) unblocks relocation at Closing decision without waiting for OnClosing`, async () => {
      const casEntered = deferred();
      const casRelease = deferred();
      const onClosingEntered = deferred();
      const onClosingRelease = deferred();
      const events = [];

      const activation = createRealSpotFixture({
        spotId: 'spot-real',
        kind: 'instance_spot',
        mode: undefined,
        onCapture: async () => {
          events.push('execution:seal');
        },
        onClosing: async () => {
          onClosingEntered.resolve();
          await onClosingRelease.promise;
        }
      });

      const manager = createRealSpotManager([activation], {
        beginInstanceClosingAuthority: async (_mesh, _spotId, onCommitted) => {
          casEntered.resolve();
          await casRelease.promise;
          if (!casCommits) return undefined;
          onCommitted();
          return { release: async () => {} };
        }
      });

      const closePromise =
        mode === 'explicit'
          ? manager.close(MESH, 'spot-real')
          : manager.closeFromContext(activation, 1n);

      await casEntered.promise;
      // Ensure authorityDecision is already observable before CAS settles.
      assert.ok(manager.pendingSpotCloseDecision(MESH, 'spot-real'));

      const decisionObserved = deferred();
      const { runtime } = createRuntimeHarness({
        spotActivations: [activation],
        spotClosing: (mesh, id) => manager.isSpotClosing(mesh, id),
        pendingSpotCloseDecision: (mesh, id) => {
          const decision = manager.pendingSpotCloseDecision(mesh, id);
          if (decision !== undefined) decisionObserved.resolve();
          return decision;
        },
        storeRead: async () => spotSnapshot('instance_spot', 'spot-real')
      });

      let relocationSettled = false;
      const relocation = runtime
        .relocateSpotAggregate(MESH, activation, 'instance_spot', [], targetDescriptor(), 1n)
        .finally(() => {
          relocationSettled = true;
        });

      await decisionObserved.promise;
      assert.equal(relocationSettled, false);
      assert.deepEqual(events, []);

      casRelease.resolve();
      if (casCommits) {
        await onClosingEntered.promise;
        // OnClosing is still blocked; relocation must finish immediately as skipped.
        await relocation;
        assert.equal(manager.isSpotClosing(MESH, 'spot-real'), true);
        assert.deepEqual(events, []);
        onClosingRelease.resolve();
        assert.equal(await closePromise, true);
      } else {
        assert.equal(await closePromise, false);
        await relocation;
        assert.deepEqual(events, ['execution:seal']);
      }
    });
  }
}

test('Host finishes with Relocated/None when all objects are already Closing without waiting for peer or cleanup', async (t) => {
  const closingActor = createActorState('actor-closing');
  const accepted = deferred();
  const terminal = deferred();
  closingActor.getOrStartDestroy(SOURCE_RID, () => ({
    accepted: accepted.promise,
    terminal: terminal.promise,
    callerTurns: new Set()
  }));
  accepted.resolve();
  await closingActor.awaitClosingDecision();

  const closingSpot = createSpotActivationFixture(
    'spot-closing',
    ZLinkUserSpotExecutionMode.SpotWide
  );

  const { host } = await createFakeRelocationHost({
    spotNodes: {
      [MESH]: {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: SOURCE_RID }
      }
    },
    nodeRid: SOURCE_RID,
    pollingIntervalMs: 50
  });
  t.after(() => {
    terminal.resolve();
    return host.stop();
  });

  host.setSpotManager({
    relocationActivations: () => [closingSpot],
    isSpotClosing: () => true,
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  });
  host.setActorManager({
    snapshotStates: () => [closingActor]
  });
  let peerChecks = 0;
  host.locationOwner.currentRuntime.listLiveMeshNodes = async () => {
    peerChecks += 1;
    return [];
  };
  host.serviceRelocation.hasUnfinishedRelocation = async () => false;
  host.routeMeshCoordinator.prepareHostRetire = async () => 'prepared';
  host.routeMeshCoordinator.rollbackHostRetire = async () => {};
  host.routeMeshCoordinator.clearHostRetiringPrepared = () => {};
  host.routeMeshCoordinator.relocateHost = async () => ({ kind: 'drained' });
  host.publishHostRelocated = async () => {};

  const result = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  assert.equal(peerChecks, 0);
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  terminal.resolve();
});

test('Host preflight stops waiting for a peer once the last object confirms Closing', async (t) => {
  const actor = createActorState('actor-closing-during-preflight');
  const accepted = deferred();
  const terminal = deferred();
  actor.getOrStartDestroy(SOURCE_RID, () => ({
    accepted: accepted.promise,
    terminal: terminal.promise,
    callerTurns: new Set()
  }));

  const { host } = await createFakeRelocationHost({
    spotNodes: {
      [MESH]: {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: SOURCE_RID }
      }
    },
    nodeRid: SOURCE_RID,
    pollingIntervalMs: 1
  });
  t.after(() => {
    terminal.resolve();
    return host.stop();
  });

  host.setSpotManager({
    relocationActivations: () => [],
    isSpotClosing: () => false,
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  });
  host.setActorManager({
    snapshotStates: () => [actor]
  });
  let peerChecks = 0;
  host.locationOwner.currentRuntime.listLiveMeshNodes = async () => {
    peerChecks += 1;
    accepted.resolve();
    await actor.awaitClosingDecision();
    return [];
  };
  host.serviceRelocation.hasUnfinishedRelocation = async () => false;
  host.routeMeshCoordinator.prepareHostRetire = async () => 'prepared';
  host.routeMeshCoordinator.rollbackHostRetire = async () => {};
  host.routeMeshCoordinator.clearHostRetiringPrepared = () => {};
  host.routeMeshCoordinator.relocateHost = async () => ({ kind: 'drained' });
  host.publishHostRelocated = async () => {};

  let now = 100;
  const originalNow = performance.now;
  performance.now = () => now;
  try {
    const result = await host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 10
    });
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
    assert.equal(peerChecks, 1);
    assert.equal(now, 100);
  } finally {
    performance.now = originalNow;
    terminal.resolve();
  }
});

for (const secondCasCommits of [true, false]) {
  test(`Bound-session Actor handles a second Destroy during prepareMaintenanceSession retry (${secondCasCommits ? 'skip' : 'bounded'})`, async () => {
    const actor = createActorState('actor-bound-second');
    const firstAccepted = gate();
    const firstTerminal = deferred();
    const secondAccepted = gate();
    const secondTerminal = deferred();
    let calls = 0;
    const retryError = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Unavailable,
      'Actor has a pending lifecycle operation.',
      true
    );
    const { runtime, events } = createRuntimeHarness({
      actorStates: [actor],
      storeRead: async () => actorSnapshot('actor-bound-second'),
      actorTransferOverride: {
        prepareMaintenanceSession: async (_actor, state) => {
          calls += 1;
          if (calls === 1) {
            state.getOrStartDestroy(SOURCE_RID, () => ({
              accepted: firstAccepted.promise,
              terminal: firstTerminal.promise,
              callerTurns: new Set()
            }));
            firstAccepted.reject(new Error('first closing write failed'));
          } else {
            state.getOrStartDestroy(SOURCE_RID, () => ({
              accepted: secondAccepted.promise,
              terminal: secondTerminal.promise,
              callerTurns: new Set()
            }));
            if (secondCasCommits) secondAccepted.resolve();
            else secondAccepted.reject(new Error('second closing write failed'));
          }
          throw retryError;
        }
      }
    });

    if (secondCasCommits) {
      await runtime.relocateStandaloneActor(MESH, actor, targetDescriptor(), 1n);
      assert.equal(calls, 2);
      assert.deepEqual(events, []);
    } else {
      await assert.rejects(
        runtime.relocateStandaloneActor(MESH, actor, targetDescriptor(), 1n),
        (error) => error === retryError
      );
      assert.equal(calls, 2);
      assert.deepEqual(events, []);
    }
    firstTerminal.resolve();
    secondTerminal.resolve();
  });
}

for (const spotCase of [
  { name: 'instance_spot', kind: 'instance_spot', mode: undefined, path: 'aggregate' },
  {
    name: 'user_spot SpotWide',
    kind: 'user_spot',
    mode: ZLinkUserSpotExecutionMode.SpotWide,
    path: 'aggregate'
  },
  {
    name: 'user_spot PerActor shell',
    kind: 'user_spot',
    mode: ZLinkUserSpotExecutionMode.PerActor,
    path: 'shell'
  }
]) {
  test(
    `Spot ${spotCase.name} relocation finishes when Close arrives after relocation acquires the serial lifecycle slot`,
    { timeout: 2000 },
    async () => {
      const spotId = `spot-in-flight-${spotCase.kind}-${spotCase.path}`;
      const storeReadEntered = deferred();
      const storeReadRelease = deferred();
      let closeAuthorityEntered = false;
      let sealed = false;

      const activation = createRealSpotFixture({
        spotId,
        kind: spotCase.kind,
        mode: spotCase.mode
      });

      const manager = createRealSpotManager([activation], {
        beginInstanceClosingAuthority: async (_mesh, _spotId, onCommitted) => {
          closeAuthorityEntered = true;
          onCommitted();
          return { release: async () => {} };
        },
        beginUserClosingAuthority: async (_mesh, _spotId, _gen, onCommitted) => {
          closeAuthorityEntered = true;
          onCommitted();
          return { release: async () => {} };
        }
      });

      const { runtime, events } = createRuntimeHarness({
        spotActivations: [activation],
        spotClosing: (mesh, id) => manager.isSpotClosing(mesh, id),
        pendingSpotCloseDecision: (mesh, id) => manager.pendingSpotCloseDecision(mesh, id),
        storeRead: async () => {
          storeReadEntered.resolve();
          await storeReadRelease.promise;
          return spotSnapshot(spotCase.kind, spotId);
        }
      });

      const captureRelocation = activation.captureRelocation.bind(activation);
      activation.captureRelocation = async () => {
        events.push('execution:seal');
        return captureRelocation();
      };

      const relocation =
        spotCase.path === 'shell'
          ? runtime.relocatePerActorSpotShell(MESH, activation, targetDescriptor(), 1n)
          : runtime.relocateSpotAggregate(
              MESH,
              activation,
              spotCase.kind,
              [],
              targetDescriptor(),
              1n
            );

      await storeReadEntered.promise;
      // Enqueue Close while relocation already owns the serial lifecycle slot.
      const closePromise =
        spotCase.kind === 'instance_spot'
          ? manager.close(MESH, spotId)
          : manager.closeUserWithAuthority(MESH, spotId, (onCommitted) => {
              closeAuthorityEntered = true;
              onCommitted();
              return Promise.resolve({ release: async () => {} });
            });

      assert.equal(manager.pendingSpotCloseDecision(MESH, spotId), undefined);
      assert.equal(closeAuthorityEntered, false);

      storeReadRelease.resolve();
      await relocation;
      assert.deepEqual(events, [
        'spot:follow-seal',
        'execution:seal',
        `coordinate:${spotCase.kind}`
      ]);

      await assert.rejects(closePromise, (error) => {
        assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
        return true;
      });
      assert.equal(closeAuthorityEntered, false);
    }
  );
}

test('Spot close decision waits stop promptly when the abort signal fires', async () => {
  const stalledDecision = deferred();
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => ({
      isSpotClosing: () => false,
      pendingSpotCloseDecision: () => stalledDecision.promise
    })
  });
  const reason = new Error('relocation aborted');
  const controller = new AbortController();
  const afterWait = Promise.resolve().then(() =>
    runtime.afterSpotCloseDecision(MESH, 'spot-abort', () => 7, controller.signal)
  );
  const awaitWait = runtime.awaitSpotCloseDecision(MESH, 'spot-abort', controller.signal);

  controller.abort(reason);
  await assert.rejects(afterWait, (error) => error === reason);
  await assert.rejects(awaitWait, (error) => error === reason);
  stalledDecision.resolve();
});

test('Host completes with Relocated/None when the last object confirms Closing during the final preflight wait', async (t) => {
  const actor = createActorState('actor-closing-during-final-wait');
  const accepted = deferred();
  const terminal = deferred();
  actor.getOrStartDestroy(SOURCE_RID, () => ({
    accepted: accepted.promise,
    terminal: terminal.promise,
    callerTurns: new Set()
  }));

  const { host } = await createFakeRelocationHost({
    spotNodes: {
      [MESH]: {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: SOURCE_RID }
      }
    },
    nodeRid: SOURCE_RID,
    pollingIntervalMs: 10
  });
  t.after(() => {
    terminal.resolve();
    return host.stop();
  });

  host.setSpotManager({
    relocationActivations: () => [],
    isSpotClosing: () => false,
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  });
  host.setActorManager({
    snapshotStates: () => [actor]
  });
  host.serviceRelocation.hasUnfinishedRelocation = async () => false;
  host.routeMeshCoordinator.prepareHostRetire = async () => 'prepared';
  host.routeMeshCoordinator.rollbackHostRetire = async () => {};
  host.routeMeshCoordinator.clearHostRetiringPrepared = () => {};
  host.routeMeshCoordinator.relocateHost = async () => ({ kind: 'drained' });
  host.publishHostRelocated = async () => {};

  let peerChecks = 0;
  host.locationOwner.currentRuntime.listLiveMeshNodes = async () => {
    peerChecks += 1;
    // Closing is still unconfirmed when the readiness check finishes.
    assert.equal(actor.isClosingConfirmed, false);
    return [];
  };

  let now = 100;
  let fired = false;
  const originalNow = performance.now;
  const originalSetTimeout = globalThis.setTimeout;
  performance.now = () => now;
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (!fired && delay === 10) {
      fired = true;
      void (async () => {
        accepted.resolve();
        await actor.awaitClosingDecision();
        // Advance past deadlineAt before the final wait completes so the loop exits.
        now = 110;
        callback(...args);
      })();
      return 0;
    }
    return originalSetTimeout(callback, delay, ...args);
  };
  try {
    const result = await host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 10
    });
    assert.equal(peerChecks, 1);
    assert.equal(actor.isClosingConfirmed, true);
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  } finally {
    globalThis.setTimeout = originalSetTimeout;
    performance.now = originalNow;
    terminal.resolve();
  }
});

function createRealSpotFixture({ spotId, kind, mode, onClosing, onCapture }) {
  const domain =
    kind === 'instance_spot'
      ? { kind: 'instance', objectGeneration: 1n }
      : {
          kind: 'user',
          objectGeneration: 1n,
          executionMode: mode,
          relocationCoordinationMode: 0
        };
  const serial = new ZLinkSpotSerialTurnExecutor();
  const activation = new ZLinkSpotActivation({
    meshName: MESH,
    spotId,
    domain,
    spotType: TestSpot,
    spot: onClosing === undefined ? {} : { onClosing },
    serial,
    timers: {
      setExecutionBarrier() {},
      captureRelocation: async () => [],
      abortRelocation() {},
      commitRelocation: async () => {},
      dispose: async () => {},
      hasActiveTimers: false
    },
    actorHandlers: {},
    handlers: {}
  });
  if (onCapture !== undefined) {
    const capture = activation.captureRelocation.bind(activation);
    activation.captureRelocation = async () => {
      await onCapture();
      return capture();
    };
  }
  return activation;
}

function createRealSpotManager(activations, overrides = {}) {
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    spotFactories: [],
    defaultRequestTimeoutMs: 10_000,
    statefulExecution: {
      hostState: () => ZLinkFrameworkRuntimeState.Relocating,
      admissionOpen: () => false
    },
    beginInstanceClosingAuthority: async (_mesh, _spotId, onCommitted) => {
      onCommitted();
      return { release: async () => {} };
    },
    beginUserClosingAuthority: async (_mesh, _spotId, _gen, onCommitted) => {
      onCommitted();
      return { release: async () => {} };
    },
    ...overrides
  });
  for (const activation of activations) {
    manager.activations.register(activation);
  }
  return manager;
}

for (const spotCase of [
  {
    name: 'instance_spot',
    kind: 'instance_spot',
    mode: undefined,
    siblingKind: 'actor'
  },
  {
    name: 'user_spot SpotWide',
    kind: 'user_spot',
    mode: ZLinkUserSpotExecutionMode.SpotWide,
    siblingKind: 'actor'
  },
  {
    name: 'user_spot PerActor shell',
    kind: 'user_spot',
    mode: ZLinkUserSpotExecutionMode.PerActor,
    siblingKind: 'shell'
  }
]) {
  test(`Spot ${spotCase.name} closed before its relocation unit starts is skipped while sibling relocates`, async () => {
    const spotId = `spot-closed-before-start-${spotCase.kind}-${spotCase.mode ?? 'inst'}`;
    const targetActivation = createRealSpotFixture({
      spotId,
      kind: spotCase.kind,
      mode: spotCase.mode
    });
    const siblingShell =
      spotCase.siblingKind === 'shell'
        ? createRealSpotFixture({
            spotId: 'sibling-shell',
            kind: 'user_spot',
            mode: ZLinkUserSpotExecutionMode.PerActor
          })
        : undefined;
    const siblingActor =
      spotCase.siblingKind === 'actor' ? createActorState('sibling-actor') : undefined;
    const allActivations =
      siblingShell === undefined ? [targetActivation] : [siblingShell, targetActivation];
    const manager = createRealSpotManager(allActivations);
    const snapshotActivations = [...allActivations];
    const siblingDone = deferred();
    const { runtime, events } = createRuntimeHarness({
      actorStates: siblingActor === undefined ? [] : [siblingActor],
      spotActivations: snapshotActivations,
      spotClosing: (mesh, id) => manager.isSpotClosing(mesh, id),
      pendingSpotCloseDecision: (mesh, id) => manager.pendingSpotCloseDecision(mesh, id),
      storeRead: async (key) => {
        if (key.value === encodeAuthorityKey('actor', 'sibling-actor').value) {
          return actorSnapshot('sibling-actor');
        }
        if (key.value === encodeAuthorityKey('user_spot', 'sibling-shell').value) {
          return spotSnapshot('user_spot', 'sibling-shell');
        }
        return spotSnapshot(spotCase.kind, spotId);
      },
      onRunCoordinator: async (authority) => {
        if (
          (spotCase.siblingKind === 'actor' && authority.allocation.objectKind === 'actor') ||
          (spotCase.siblingKind === 'shell' && authority.allocation.objectKind === 'user_spot')
        ) {
          try {
            const closed =
              spotCase.kind === 'instance_spot'
                ? await manager.close(MESH, spotId)
                : await manager.closeUserWithAuthority(MESH, spotId, (onCommitted) => {
                    onCommitted();
                    return Promise.resolve({ release: async () => {} });
                  });
            assert.equal(closed, true);
            // Let releaseCloseOperation clear the close record before the unit starts.
            await new Promise((resolve) => setImmediate(resolve));
            assert.equal(manager.isSpotClosing(MESH, spotId), false);
            assert.equal(manager.resolveRelocationActivation(MESH, spotId), undefined);
            assert.equal(targetActivation.isClosed, true);
            assert.equal(targetActivation.executionBarrier.isCloseSealed, true);
            assert.notEqual(targetActivation.serial.applicationAdmissionRefusal(false), undefined);
          } finally {
            siblingDone.resolve();
          }
        }
      }
    });
    // Expose resolveRelocationActivation on the harness spotManager.
    const originalSpotManager = runtime.options.spotManager;
    runtime.options.spotManager = () => ({
      ...originalSpotManager(),
      resolveRelocationActivation: (mesh, id) => manager.resolveRelocationActivation(mesh, id)
    });

    if (spotCase.siblingKind === 'shell') {
      const realShell = runtime.relocatePerActorSpotShell.bind(runtime);
      runtime.relocatePerActorSpotShell = async (mesh, activation, ...rest) => {
        if (activation === targetActivation) await siblingDone.promise;
        return realShell(mesh, activation, ...rest);
      };
    }

    await runtime.relocateMesh(MESH);

    if (spotCase.siblingKind === 'actor') {
      assert.deepEqual(events, ['actor:seal:sibling-actor', 'coordinate:actor']);
    } else {
      assert.deepEqual(events, ['spot:follow-seal', 'coordinate:user_spot']);
    }
  });
}

test('Spot activation removed without closing is not skipped by relocation', async () => {
  const spotId = 'spot-removed-unclosed';
  const activation = createRealSpotFixture({
    spotId,
    kind: 'instance_spot',
    mode: undefined
  });
  const manager = createRealSpotManager([activation]);
  const { runtime } = createRuntimeHarness({
    spotActivations: [activation],
    spotClosing: (mesh, id) => manager.isSpotClosing(mesh, id),
    pendingSpotCloseDecision: (mesh, id) => manager.pendingSpotCloseDecision(mesh, id),
    storeRead: async () => spotSnapshot('instance_spot', spotId)
  });
  const originalSpotManager = runtime.options.spotManager;
  runtime.options.spotManager = () => ({
    ...originalSpotManager(),
    resolveRelocationActivation: (mesh, id) => manager.resolveRelocationActivation(mesh, id)
  });

  // Simulate execution-right discard: barrier gets a close seal, registry removes activation,
  // but runCloseOperation never marked the activation closed.
  activation.executionBarrier.discard();
  manager.activations.finishClose(MESH, spotId);
  assert.equal(manager.resolveRelocationActivation(MESH, spotId), undefined);
  assert.equal(activation.executionBarrier.isCloseSealed, true);
  assert.equal(activation.isClosed, false);

  await assert.rejects(runtime.relocateMesh(MESH), /activation is no longer active/);
});

test('SpotWide Spot aggregate skips a departed member that was destroyed before the aggregate starts', async () => {
  const spotId = 'wide-spot-leave-destroy';
  const activation = createRealSpotFixture({
    spotId,
    kind: 'user_spot',
    mode: ZLinkUserSpotExecutionMode.SpotWide
  });
  const departed = createActorState('member-gone', 'Worker', spotId);
  const sibling = createActorState('sibling-actor', 'Worker');
  const manager = createRealSpotManager([activation]);
  let departedAuthorityReads = 0;
  const { runtime, actorMap, events } = createRuntimeHarness({
    actorStates: [departed, sibling],
    spotActivations: [activation],
    spotClosing: (mesh, id) => manager.isSpotClosing(mesh, id),
    pendingSpotCloseDecision: (mesh, id) => manager.pendingSpotCloseDecision(mesh, id),
    storeRead: async (key) => {
      if (key.value === encodeAuthorityKey('actor', 'member-gone').value) {
        departedAuthorityReads += 1;
        return { kind: 'missing' };
      }
      if (key.value === encodeAuthorityKey('actor', 'sibling-actor').value) {
        return actorSnapshot('sibling-actor');
      }
      return spotSnapshot('user_spot', spotId);
    },
    onRunCoordinator: async (authority) => {
      if (authority.allocation.objectKind === 'actor') {
        departed.clearJoinedSpot();
        departed.clearAfterDestroy(true);
        actorMap.delete('member-gone');
      }
    }
  });
  const originalSpotManager = runtime.options.spotManager;
  runtime.options.spotManager = () => ({
    ...originalSpotManager(),
    resolveRelocationActivation: (mesh, id) => manager.resolveRelocationActivation(mesh, id)
  });

  await runtime.relocateMesh(MESH);

  assert.equal(departedAuthorityReads, 0);
  assert.deepEqual(events, [
    'actor:seal:sibling-actor',
    'coordinate:actor',
    'spot:follow-seal',
    'coordinate:user_spot'
  ]);
});

async function relocateUserSpotHost(t, runtime, { expectFailure = false } = {}) {
  const { host } = await createFakeRelocationHost({
    spotNodes: {
      [MESH]: {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: SOURCE_RID }
      }
    },
    nodeRid: SOURCE_RID,
    pollingIntervalMs: 50,
    peersForMesh: () => [
      {
        routingId: TARGET_RID,
        lifecycleGeneration: 1n,
        state: MeshPeerRuntimeState.Serving
      }
    ]
  });
  t.after(() => host.stop());
  host.setSpotManager({
    ...runtime.options.spotManager(),
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  });
  host.setActorManager(runtime.options.actorManager());
  host.locationOwner.currentRuntime.listLiveMeshNodes = async () => [targetDescriptor()];
  host.serviceRelocation.hasDisabledRelocationObject = () => false;
  host.serviceRelocation.hasUnfinishedRelocation = async () => false;
  host.routeMeshCoordinator.prepareHostRetire = async () => 'prepared';
  host.routeMeshCoordinator.rollbackHostRetire = async () => {};
  host.routeMeshCoordinator.clearHostRetiringPrepared = () => {};
  let relocationError;
  let meshResult;
  host.routeMeshCoordinator.relocateHost = async () => {
    try {
      meshResult = await runtime.relocateMesh(MESH);
      return { kind: 'drained' };
    } catch (error) {
      relocationError = error;
      throw error;
    }
  };
  host.publishHostRelocated = async () => {};

  const result = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  if (!expectFailure) {
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
    assert.equal(relocationError, undefined);
    assert.equal(meshResult?.targetCommittedCount, 1);
  }
  return { result, relocationError };
}

async function userSpotMembers(options) {
  const spotId = 'room-12';
  class Actor {
    constructor(context) {
      this.context = context;
    }
  }
  const actorFactory = {
    create(context) {
      return new Actor(context);
    }
  };
  const nativeNode = {
    status() {
      return { routingId: SOURCE_RID, lifecycleGeneration: 1n };
    },
    actorLookup() {
      return undefined;
    },
    createActor(actorId) {
      return { actorId, generation: 1n, nodeRid: SOURCE_RID };
    },
    async destroyActor() {
      options.onNativeDestroy?.();
      return {};
    },
    discardRelocatedActor() {}
  };
  const locationLifecycle = {
    async executeActorClaimThenActivate(_actorType, _actorId, _nodeRid, _deactivate, activate) {
      return { activated: await activate(), generation: 1n };
    },
    captureExecutionTerm() {
      return undefined;
    },
    checkExecutionTerm() {
      return 'allowed';
    },
    trackExecution() {},
    bindActorExecution() {},
    forgetExecution() {},
    discardExecution() {},
    async setActorRef() {},
    async releaseActor() {},
    async beginActorClosing(actorRef) {
      await options.onClosing?.(actorRef);
    }
  };
  const manager = new DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        ['Worker', actorFactory],
        ['DepartingWorker', actorFactory]
      ]),
      actorMeshNameProvider: () => MESH,
      nativeActorNode: nativeNode,
      actorCreatedNodeRidProvider: () => SOURCE_RID,
      locationLifecycle
    },
    new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal)
  );
  await manager.getOrCreateActor('a', 'DepartingWorker');
  await manager.getOrCreateActor('b', 'Worker');
  const a = manager.getState('a');
  const b = manager.getState('b');
  a.setJoinedSpot(spotId, undefined, 1n, 1n);
  b.setJoinedSpot(spotId, undefined, 1n, 1n);
  const activation = createSpotActivationFixture(
    spotId,
    ZLinkUserSpotExecutionMode.SpotWide,
    options.onCapture
  );
  const harness = createRuntimeHarness({
    actorStates: [a, b],
    descriptors: options.descriptors ?? [
      targetDescriptor(options.targetActorTypes, options.targetActorLimit, 1)
    ],
    liveDescriptors: options.liveDescriptors,
    actorTransferOverride: options.actorTransfer,
    spotActivations: [activation],
    storeRead: async (key) => {
      if (key.value === encodeAuthorityKey('actor', 'a').value) return options.readA(a);
      if (key.value === encodeAuthorityKey('actor', 'b').value) return actorSnapshot('b');
      return spotSnapshot('user_spot', spotId);
    },
    onPrepareActor: (_actor, state) => state.beginMove(),
    onRunCoordinator: (_authority, captured) => {
      options.checkParticipants?.(captured.envelope.participants);
      const keys = options.members.map((id) => encodeAuthorityKey('actor', id).value);
      assert.deepEqual(
        captured.envelope.participants.map((participant) => participant.key),
        [encodeAuthorityKey('user_spot', spotId).value, ...keys]
      );
      assert.deepEqual(
        captured.envelope.memberships.map((membership) => membership.actorKey),
        keys
      );
    }
  });
  return { ...harness, a, manager, nativeNode };
}

test('Host relocation §12 User Spot authority decision', async () => {
  const actor = { actorId: 'a', objectGeneration: 1n, meshName: MESH, nodeRid: SOURCE_RID };
  for (const stored of [true, false]) {
    let current = actorSnapshot('a', 'ready', 'DepartingWorker');
    const failure = new Error('No response');
    const claims = new ZLinkActorLocationClaims(
      { currentOwnerToken: { ownerId: OWNER_ID, leaseGeneration: 1n } },
      {},
      MESH,
      {
        readAuthority: async () => current,
        compareExchangeAuthority: async (_key, _version, mutation) => {
          if (stored) current = { ...current, payload: mutation.payload };
          throw failure;
        }
      }
    );
    if (stored) await claims.beginClosing(actor);
    else await assert.rejects(claims.beginClosing(actor), (error) => error === failure);
  }
});

for (const accepted of [true, false]) {
  const members = accepted ? ['b'] : ['a', 'b'];
  test(`Host relocation §12 User Spot Session group of ${members.length}`, async (t) => {
    const decision = gate();
    const terminal = gate();
    t.after(() => terminal.resolve());
    const snapshot = actorSnapshot('a', 'ready', 'DepartingWorker');
    const seals = [];
    const routes = [];
    const moved = [];
    const wire = {
      requestSessionRelocationSeal: async (_channel, _rid, request) => {
        assert.equal(request.session.sessionRid, 'session-a');
        seals.push(request.actor.actor.actorId);
        if (seals.length === 1) {
          assert.equal(a.isMoving, false);
          a.getOrStartDestroy(SOURCE_RID, () => ({
            accepted: decision.promise,
            terminal: terminal.promise,
            callerTurns: new Set()
          }));
        }
        return { sealResult: 'sealed' };
      },
      sendSessionRelocationRoute: async (_channel, _rid, message) => {
        routes.push(message.route.action);
      }
    };
    const actorTransfer = new ZLinkActorTransferRuntime({
      actorHandoff: {
        begin: (id) => moved.push(id),
        sealConnectionBoundIngress() {},
        snapshot: () => []
      },
      authorityStore: () => ({ readAuthority: async () => snapshot }),
      currentOwner: () => ({ ownerId: OWNER_ID, leaseGeneration: 1n }),
      requireMeshNode: () => ({
        status: () => ({ routingId: SOURCE_RID, lifecycleGeneration: 1n })
      }),
      sessionRelocationWire: () => wire
    });
    const { runtime, events, a } = await userSpotMembers({
      members,
      descriptors: () =>
        seals.length > 0
          ? [targetDescriptor(['Worker'], 1, 1)]
          : [targetDescriptor(undefined, 0, 1)],
      actorTransfer,
      readA: () => (a.isClosingConfirmed ? { kind: 'missing' } : snapshot),
      checkParticipants: (participants) => {
        const bound = participants.filter(
          (participant) => participant.sessionBinding !== undefined
        );
        assert.deepEqual(
          bound.map((participant) => participant.key),
          accepted ? [] : [encodeAuthorityKey('actor', 'a').value]
        );
        if (!accepted) assert.equal(bound[0].sessionBinding.bindingGeneration, 5n);
      }
    });
    a.setLocationGeneration(1n);
    a.installBoundSessionBinding({
      routerChannelId: 'session.route',
      targetNodeRid: 'session-owner',
      spotId: 'session-entry',
      sessionNodeRid: 'session-owner',
      sessionRid: 'session-a',
      sessionOwnerNodeGeneration: 7n,
      sessionOwnerId: 'session-owner-id',
      sessionOwnerLeaseGeneration: 8n,
      bindingGeneration: 5n
    });
    const wait = a.awaitClosingDecision.bind(a);
    a.awaitClosingDecision = () => {
      const pending = wait();
      if (a.isDestroying) {
        assert.deepEqual(routes, ['abort']);
        assert.deepEqual(events, []);
        if (accepted) decision.resolve();
        else decision.reject(new Error('CAS declined'));
      }
      return pending;
    };

    const { result, relocationError } = await relocateUserSpotHost(t, runtime);
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
    assert.equal(relocationError, undefined);
    assert.equal(a.isClosingConfirmed, accepted);
    assert.deepEqual(seals, accepted ? ['a'] : ['a', 'a']);
    assert.deepEqual(routes, ['abort']);
    assert.deepEqual(moved.sort(), members);
    assert.deepEqual(events, ['spot:follow-seal', 'coordinate:user_spot']);
  });

  test(`Host relocation §12 User Spot group of ${members.length}`, async (t) => {
    const decision = gate();
    const terminal = gate();
    t.after(() => terminal.resolve());
    const { runtime, events, a } = await userSpotMembers({
      members,
      descriptors: () =>
        a.destroyAttemptSequence > 0
          ? [targetDescriptor(['Worker', 'DepartingWorker'], 1, 1)]
          : [targetDescriptor(undefined, 0, 1)],
      readA: () => actorSnapshot('a', 'ready', 'DepartingWorker')
    });
    const wait = a.awaitClosingDecision.bind(a);
    a.awaitClosingDecision = () => {
      const pending = wait();
      if (a.isDestroying) {
        assert.deepEqual(events, []);
        if (accepted) decision.resolve();
        else decision.reject(new Error('CAS declined'));
      }
      return pending;
    };
    runtime.waitForRelocationBudgetHeadroom = async () => {
      if (a.destroyAttemptSequence !== 0) return;
      a.getOrStartDestroy(SOURCE_RID, () => ({
        accepted: decision.promise,
        terminal: terminal.promise,
        callerTurns: new Set()
      }));
    };

    const { result, relocationError } = await relocateUserSpotHost(t, runtime, {
      expectFailure: !accepted
    });
    if (accepted) {
      assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
      assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
      assert.equal(relocationError, undefined);
    } else {
      assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
      assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
      assert.match(relocationError?.message ?? '', /no relocation target/i);
    }
    assert.equal(a.isClosingConfirmed, accepted);
    if (!accepted) return;
    assert.deepEqual(events, [
      ...members.map((id) => `actor:seal:${id}`),
      'spot:follow-seal',
      'coordinate:user_spot'
    ]);
  });
}

test('Host relocation §12 User Spot authority snapshot', async (t) => {
  const terminal = gate();
  t.after(() => terminal.resolve());
  const { runtime, events, a } = await userSpotMembers({
    members: ['b'],
    targetActorTypes: ['Worker'],
    targetActorLimit: 0,
    readA: async (state) => {
      state.clearJoinedSpot();
      state.getOrStartDestroy(SOURCE_RID, () => ({
        accepted: Promise.resolve(),
        terminal: terminal.promise,
        callerTurns: new Set()
      }));
      await state.awaitClosingDecision();
      return { kind: 'missing' };
    }
  });

  await relocateUserSpotHost(t, runtime);
  assert.equal(a.isClosingConfirmed, true);
  assert.deepEqual(events, ['actor:seal:b', 'spot:follow-seal', 'coordinate:user_spot']);
});

test('Host relocation §12 User Spot source seal', async (t) => {
  let writes = 0;
  let calls = 0;
  let nativeDestroyCalls = 0;
  const { runtime, events, a, manager } = await userSpotMembers({
    members: ['a', 'b'],
    readA: () => actorSnapshot('a', 'ready', 'DepartingWorker'),
    onNativeDestroy: () => {
      nativeDestroyCalls += 1;
    },
    onClosing: async () => {
      writes += 1;
    },
    onCapture: async () => {
      calls += 1;
      assert.equal(a.isMoving, true);
      await assert.rejects(manager.destroyActor({}, SOURCE_RID, a.actor), (error) =>
        error.message.includes('pending membership transition')
      );
    }
  });

  await relocateUserSpotHost(t, runtime);
  assert.equal(calls, 1);
  assert.equal(writes, 0);
  assert.equal(a.destroyAttemptSequence, 0);
  assert.equal(nativeDestroyCalls, 0);
  assert.deepEqual(events, [
    'actor:seal:a',
    'actor:seal:b',
    'spot:follow-seal',
    'coordinate:user_spot'
  ]);
});

test('Host relocation §12 User Spot authority validation', async () => {
  const { runtime, events } = await userSpotMembers({
    members: ['a', 'b'],
    readA: () => ({ kind: 'missing' })
  });
  await assert.rejects(runtime.relocateMesh(MESH), /Authority .* is missing/);
  assert.deepEqual(events, []);
});

test('Host relocation §12 User Spot membership at source seal', async () => {
  const { runtime, events, a } = await userSpotMembers({
    members: ['b'],
    readA: () => actorSnapshot('a', 'ready', 'DepartingWorker')
  });
  runtime.waitForRelocationBudgetHeadroom = async () => {
    a.clearJoinedSpot();
    a.clearAfterDestroy(true);
  };

  const result = await runtime.relocateMesh(MESH);
  assert.equal(result.targetCommittedCount, 1);
  assert.deepEqual(events, ['actor:seal:b', 'spot:follow-seal', 'coordinate:user_spot']);
});

for (const [kind, mode] of [
  ['instance_spot', undefined],
  ['user_spot', ZLinkUserSpotExecutionMode.SpotWide]
]) {
  for (const phase of ['before inventory', 'during relocation', 'before settlement']) {
    test(`${kind} discarded ${phase} fails relocation with a valid lease`, async () => {
      const spotId = 'discarded-instance';
      let discardExecution;
      const manager = createRealSpotManager([], {
        userSpotExecutionMode: () => mode,
        locationLifecycle: {
          trackExecution(_owner, _ready, discard) {
            discardExecution = discard;
          },
          bindSpotExecution() {},
          forgetExecution() {}
        }
      });
      const activation = await manager.prepareRelocationSpot(
        MESH,
        kind,
        'Room',
        TestSpot,
        spotId,
        1n,
        1n,
        []
      );
      await manager.publishRelocationSpot(activation);
      const { runtime } = createRuntimeHarness({
        spotActivations: [],
        storeRead: async () => spotSnapshot(kind, spotId)
      });
      const endTracking = manager.beginRelocationDiscardTracking();
      runtime.options.spotManager = () => manager;
      const discard = () => discardExecution(new Error('execution right lost'));
      try {
        if (phase === 'before inventory') await discard();
        const relocate = runtime.relocateSpotAggregate.bind(runtime);
        runtime.relocateSpotAggregate = async (...args) => {
          if (phase === 'during relocation') {
            discard();
            await relocate(...args);
          } else {
            queueMicrotask(discard);
          }
        };
        await assert.rejects(runtime.relocateMesh(MESH), /discarded after execution right loss/);
      } finally {
        endTracking();
      }
      assert.equal(manager.hasRelocationDiscard(MESH), false);
    });
  }
}

for (const kind of ['Spot', 'Actor']) {
  for (const [committed, phase] of [
    [0, 'during sibling drain'],
    [1, 'during sibling drain'],
    [0, 'during publication']
  ]) {
    test(`${kind} discarded on the finished mesh ${phase} (${committed} commits)`, async (t) => {
      const meshB = 'mesh-later';
      const node = (routingId) => ({
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId }
      });
      const { host } = await createFakeRelocationHost({
        spotNodes: { [MESH]: node(SOURCE_RID), [meshB]: node('source-b') },
        nodeRid: SOURCE_RID,
        pollingIntervalMs: 50
      });
      t.after(() => host.stop());
      const finished = deferred();
      const publishing = deferred();
      const finishPublication = deferred();
      const pending = deferred();
      const resume = deferred();
      const discarded = new Set();
      host.setSpotManager({
        formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} },
        relocationActivations: () => [],
        hasRelocationDiscard: (mesh) => kind === 'Spot' && discarded.has(mesh ?? MESH)
      });
      host.setActorManager({
        snapshotStates: () => [],
        snapshotDiscardedDuringRelocation: (mesh) =>
          kind === 'Actor' && discarded.has(mesh ?? MESH)
            ? [{ meshName: MESH, actorId: 'lost' }]
            : []
      });
      host.serviceRelocation.hasDisabledRelocationObject = () => false;
      host.serviceRelocation.hasUnfinishedRelocation = async () => false;
      host.routeMeshCoordinator.prepareHostRetire = async () => 'prepared';
      host.routeMeshCoordinator.rollbackHostRetire = async () => {};
      host.serviceRelocation.relocateMesh = async (mesh) => {
        if (mesh === MESH) {
          finished.resolve();
          return { targetCommittedCount: committed };
        }
        assert.equal(mesh, meshB);
        pending.resolve();
        await resume.promise;
        return { targetCommittedCount: 0 };
      };
      host.publishHostRelocated = async () => {
        publishing.resolve();
        if (phase === 'during publication') await finishPublication.promise;
      };
      const relocation = host.relocate({
        mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 5000
      });
      await Promise.all([finished.promise, pending.promise]);
      if (phase === 'during publication') {
        resume.resolve();
        await publishing.promise;
      }
      discarded.add(MESH);
      resume.resolve();
      finishPublication.resolve();
      const result = await relocation;
      assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
      assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
      assert.equal(
        host.runtimeState,
        committed ? ZLinkFrameworkRuntimeState.Error : ZLinkFrameworkRuntimeState.Serving
      );
    });
  }
}
