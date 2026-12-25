'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCloseReason,
  ZLinkSpotKind,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/contracts');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist/contracts');
const {
  ZLinkFrameworkRuntimeHost,
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/internal');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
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
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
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

function targetDescriptor() {
  return {
    rid: TARGET_RID,
    lifecycleGeneration: 1n,
    applicationVersion: 1n,
    entrySpotId: TARGET_RID
  };
}

function actorSnapshot(actorId, state = 'ready', stableType = 'Worker') {
  return {
    kind: 'snapshot',
    storeVersion: { value: `actor-${actorId}-${state}` },
    payload: encodeActorAuthorityIdentity({
      state,
      actorType: stableType,
      actor: { actorId, objectGeneration: 1n, meshName: MESH, nodeRid: SOURCE_RID },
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

function spotSnapshot(kind, spotId, state = 'ready', stableType = 'Room') {
  const payload =
    kind === 'user_spot'
      ? encodeServiceUserSpotAuthorityPayload({
          state,
          stableType,
          spotId,
          ownerId: OWNER_ID,
          ownerLeaseGeneration: 1n,
          ownerMeshName: MESH,
          ownerNodeRid: SOURCE_RID,
          ownerNodeGeneration: 1n
        })
      : encodeServiceInstanceAuthorityPayload({
          state,
          stableType,
          spotId,
          ownerId: OWNER_ID,
          ownerLeaseGeneration: 1n,
          ownerMeshName: MESH,
          ownerNodeRid: SOURCE_RID,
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
  actorTransferOverride
}) {
  const actorMap = new Map(actorStates.map((state) => [state.actorId, state]));
  const events = [];
  const runtime = new ZLinkHostServiceRelocationRuntime({
    registration: {
      spotNodes: new Map([
        [
          MESH,
          {
            actorFactoryRegistrations: { Worker: { relocation: { kind: 'recreate' } } },
            spotFactoryRegistrations: { Room: { relocation: { kind: 'recreate' } } },
            instanceSpotFactoryRegistrations: { Room: { relocation: { kind: 'recreate' } } }
          }
        ]
      ])
    },
    locationStore: () => ({
      readAuthority: storeRead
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
      freezeSpotRelocationIngress: async () => [],
      sealSpotMessageFollowIngress: (spot) => {
        events.push('spot:follow-seal');
        return { spotId: spot?.spot?.spotId ?? 'spot' };
      },
      abortSpotMessageFollowIngress: () => true,
      commitSpotMessageFollowIngress: async () => {}
    })
  });
  runtime.selectTarget = async () => targetDescriptor();
  runtime.waitForRelocationBudgetHeadroom = async () => {};
  runtime.sourceCaptureOwner = () => ({
    captureStandaloneActor: async (_id, _gen, unit) => {
      await unit.seal();
      return {
        envelope: {},
        commitSource: async () => {},
        abortSource: async () => {
          await unit.abortSeal();
        },
        discardSource: async () => {}
      };
    },
    captureUserSpotAggregate: async (_id, _gen, spotUnit, actorUnits) => {
      try {
        await spotUnit.seal();
        for (const unit of actorUnits) await unit.seal();
      } catch (error) {
        await spotUnit.abortSeal();
        throw error;
      }
      return {
        envelope: {},
        commitSource: async () => {},
        abortSource: async () => {
          await spotUnit.abortSeal();
        },
        discardSource: async () => {}
      };
    },
    captureInstanceSpotAggregate: async (_id, _gen, spotUnit) => {
      await spotUnit.seal();
      return {
        envelope: {},
        commitSource: async () => {},
        abortSource: async () => {
          await spotUnit.abortSeal();
        },
        discardSource: async () => {}
      };
    }
  });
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

test('Actor with Closing authority payload is skipped before sealing', async () => {
  const closingActor = createActorState('actor-closing-state');
  const { runtime, events } = createRuntimeHarness({
    actorStates: [closingActor],
    storeRead: async () => actorSnapshot('actor-closing-state', 'closing')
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
  runtime.spotKind = () => 'user_spot';

  await runtime.relocateMesh(MESH);

  assert.equal(memberSpotReads, 0);
  assert.deepEqual(events, ['spot:follow-seal', 'coordinate:user_spot']);
});

for (const kind of ['user_spot', 'instance_spot']) {
  test(`${kind} with Closing authority payload is skipped before sealing`, async () => {
    const activation = createSpotActivationFixture(
      `spot-${kind}`,
      kind === 'user_spot' ? ZLinkUserSpotExecutionMode.SpotWide : undefined
    );
    const { runtime, events } = createRuntimeHarness({
      spotActivations: [activation],
      storeRead: async () => spotSnapshot(kind, `spot-${kind}`, 'closing')
    });
    runtime.spotKind = () => kind;

    await runtime.relocateMesh(MESH);

    assert.deepEqual(events, []);
  });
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
  runtime.spotKind = () => 'user_spot';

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
    await Promise.resolve();
    await Promise.resolve();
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

      const serial = new ZLinkSpotSerialTurnExecutor();
      const activation = {
        spotId: 'spot-real',
        meshName: MESH,
        executionMode: ZLinkUserSpotExecutionMode.SpotWide,
        objectGeneration: 1n,
        domain: { kind: 'instance', objectGeneration: 1n },
        serial,
        spot: {},
        executionBarrier: {
          isSealed: false,
          isCloseSealed: false,
          waitForStartedTurns: async () => {}
        },
        canClose: () => true,
        sealExecution: () => ({ kind: 'close' }),
        commitExecutionSeal: () => true,
        captureRelocation: async () => {
          events.push('execution:seal');
          return { timers: [] };
        },
        abortRelocation: () => true,
        commitActorDeparture: () => {},
        memberActorIds: () => [].values()
      };

      const manager = Object.create(DefaultZLinkSpotManager.prototype);
      manager.closeOperations = new Map();
      manager.activations = {
        resolve: (mesh, id) => (mesh === MESH && id === 'spot-real' ? activation : undefined),
        activationForClose: (mesh, id) =>
          mesh === MESH && id === 'spot-real' ? activation : undefined,
        finishClose: () => {}
      };
      manager.options = {
        defaultRequestTimeoutMs: 10_000,
        statefulExecution: {
          hostState: () => ZLinkFrameworkRuntimeState.Relocating,
          admissionOpen: () => false
        },
        beginInstanceClosingAuthority: async (_mesh, _spotId, onCommitted) => {
          casEntered.resolve();
          await casRelease.promise;
          if (!casCommits) return undefined;
          onCommitted();
          return { release: async () => {} };
        }
      };
      manager.activationLifecycle = {
        sealForClose: async () => {},
        cleanupClosedActivation: async () => {
          onClosingEntered.resolve();
          await onClosingRelease.promise;
          return undefined;
        }
      };
      manager.relocationActivations = () => [activation];

      const closePromise =
        mode === 'explicit'
          ? manager.closeWithReason(
              MESH,
              'spot-real',
              undefined,
              ZLinkSpotCloseReason.ExplicitClose
            )
          : manager.closeFromContext(activation, 1n);

      await casEntered.promise;
      // Ensure authorityDecision is already observable before CAS settles.
      assert.ok(manager.pendingSpotCloseDecision(MESH, 'spot-real'));

      const { runtime } = createRuntimeHarness({
        spotActivations: [activation],
        spotClosing: (mesh, id) => manager.isSpotClosing(mesh, id),
        pendingSpotCloseDecision: (mesh, id) => manager.pendingSpotCloseDecision(mesh, id),
        storeRead: async () => spotSnapshot('instance_spot', 'spot-real')
      });
      runtime.spotKind = () => 'instance_spot';

      let relocationSettled = false;
      const relocation = runtime
        .relocateSpotAggregate(MESH, activation, 'instance_spot', [], targetDescriptor(), 1n)
        .finally(() => {
          relocationSettled = true;
        });

      await Promise.resolve();
      await Promise.resolve();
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

test('Host finishes with Relocated/None when all objects are already Closing without waiting for peer or cleanup', async () => {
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

  const host = Object.create(ZLinkFrameworkRuntimeHost.prototype);
  Object.defineProperty(host, 'isStarted', { value: true });
  host.options = { registration: { spotNodes: new Map([[MESH, {}]]) } };
  Object.defineProperty(host, 'spotManager', {
    value: {
      relocationActivations: () => [closingSpot],
      isSpotClosing: () => true
    }
  });
  Object.defineProperty(host, 'actorManager', {
    value: {
      snapshotStates: () => [closingActor]
    }
  });
  host.executionState = { abortController: new AbortController() };
  host.serviceRelocation = {
    hasUnfinishedRelocation: async () => false
  };
  host.spotNodeRuntime = { waitForRuntimeWeightPublication: async () => {} };
  host.routeMeshCoordinator = {
    prepareHostRetire: async () => 'prepared',
    relocateHost: async () => ({ kind: 'drained' })
  };
  host.setRuntimeState = () => {};
  host.publishHostRelocated = async () => {};
  host.completeRelocation = (result) => result;

  assert.equal(host.hasLocalStatefulRelocationWork(), false);
  const result = await host.runRelocation(
    ZLinkFrameworkRelocationMode.PlannedMaintenance,
    1n,
    1000,
    new AbortController().signal
  );
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  terminal.resolve();
});

test('Host preflight stops waiting for a peer once the last object confirms Closing', async () => {
  const actor = createActorState('actor-closing-during-preflight');
  const accepted = deferred();
  const terminal = deferred();
  actor.getOrStartDestroy(SOURCE_RID, () => ({
    accepted: accepted.promise,
    terminal: terminal.promise,
    callerTurns: new Set()
  }));

  const host = Object.create(ZLinkFrameworkRuntimeHost.prototype);
  host.options = {
    registration: {
      spotNodes: new Map([[MESH, { router: {} }]]),
      locations: { options: { pollingIntervalMs: 1 } }
    }
  };
  host.locationOwner = { currentRuntime: {} };
  Object.defineProperty(host, 'spotManager', {
    value: {
      relocationActivations: () => [],
      isSpotClosing: () => false
    }
  });
  Object.defineProperty(host, 'actorManager', {
    value: {
      snapshotStates: () => [actor]
    }
  });
  let peerChecks = 0;
  host.hasExactAutomaticPeerReadiness = async () => {
    peerChecks += 1;
    accepted.resolve();
    await actor.awaitClosingDecision();
    return false;
  };

  const blocker = await host.preflightAutomaticPeerReadiness(performance.now() + 5000, 1n);
  assert.equal(blocker, undefined);
  assert.equal(peerChecks, 1);
  terminal.resolve();
});
