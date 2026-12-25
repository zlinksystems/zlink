'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist/internal');
const {
  ServiceRelocationAuthorityError
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-coordinator');
const {
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const { createFakeRelocationHost } = require('./helpers/fake-relocation-host');
const deferred = require('./helpers/deferred.cjs');

const MESH_A = 'mesh-a';
const MESH_B = 'mesh-b';

function twoMeshSpotNodes() {
  return {
    [MESH_A]: {
      objectRole: 'server',
      router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' }
    },
    [MESH_B]: {
      objectRole: 'server',
      router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' }
    }
  };
}

function createTwoMeshCoordinator(overrides) {
  const gate = new framework.ZLinkRuntimeAdmissionGate();
  const node = {
    routeMeshState: () => 3,
    visitRouteMeshPeers: () => 0
  };
  return new framework.ZLinkRouteMeshRuntimeCoordinator({
    meshNames: [MESH_A, MESH_B],
    meshOptions: new Map([
      [MESH_A, {}],
      [MESH_B, {}]
    ]),
    meshNode: () => node,
    admission: gate,
    publishRetiring: async () => {},
    rollbackRetiring: overrides.rollbackRetiring,
    publishDraining: async () => {},
    publishHostDraining: async () => {},
    drainResources: overrides.drainResources,
    cleanupHostResources: async () => {},
    forceStopResources: async () => {}
  });
}

async function readLocalDescriptorState(host, meshName) {
  const page = await host.locationRuntimeQuery.listMeshNodeDescriptors(meshName);
  const descriptor = page.items.find((item) => String(item.rid) === 'source');
  assert.ok(descriptor, `Expected descriptor for '${meshName}'`);
  return descriptor.state;
}

async function startTwoMeshHost(t) {
  const { host } = await createFakeRelocationHost({
    spotNodes: twoMeshSpotNodes(),
    nodeRid: 'source'
  });
  t.after(async () => {
    await host.shutdown({ deadlineMs: 5_000 }).catch(() => undefined);
  });
  const rollbackCalls = [];
  t.mock.method(
    host.spotNodeRuntime,
    'reconcileAndPublishMeshNodeState',
    async function (state, meshName, signal) {
      if (state === ZLinkFrameworkRuntimeState.Serving) {
        rollbackCalls.push(meshName);
      }
      return host.spotNodeRuntime.publishMeshNodeState(state, signal, meshName);
    }
  );
  return { host, rollbackCalls };
}

test('multi-mesh host relocation waits for all meshes and enters Error on a later authority error', async (t) => {
  const { host, rollbackCalls } = await startTwoMeshHost(t);
  const meshBStarted = deferred();
  const releaseMeshB = deferred();
  let meshBSignal;
  let meshBStopStarting;
  let hostSettled = false;

  t.mock.method(
    host.serviceRelocation,
    'relocateMesh',
    async (meshName, _targetVersion, signal, stopStartingSignal) => {
      if (meshName === MESH_A) {
        throw new Error('mesh-a transient failure');
      }
      meshBSignal = signal;
      meshBStopStarting = stopStartingSignal;
      meshBStarted.resolve();
      await releaseMeshB.promise;
      throw new ServiceRelocationAuthorityError('mesh-b authority unsettled');
    }
  );

  const relocating = host
    .relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 5_000
    })
    .finally(() => {
      hostSettled = true;
    });

  await meshBStarted.promise;
  await new Promise((resolve) => setTimeout(resolve, 40));

  assert.equal(hostSettled, false, 'Host must wait for every mesh to settle before deciding');
  assert.equal(rollbackCalls.length, 0, 'Host must not roll back before every mesh settles');
  assert.equal(meshBStopStarting?.aborted, true, 'Sibling mesh failure must signal stop-starting');
  assert.equal(meshBSignal?.aborted, false, 'Sibling mesh failure must not abort deadline signal');

  releaseMeshB.resolve();
  const result = await relocating;

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Error);
  assert.equal(rollbackCalls.length, 0);

  await host.routeMeshCoordinator.rollbackHostRetire(1_000);
  assert.equal(rollbackCalls.length, 0, 'Prepared retiring state must be cleared');

  assert.notEqual(await readLocalDescriptorState(host, MESH_A), ZLinkFrameworkRuntimeState.Serving);
  assert.notEqual(await readLocalDescriptorState(host, MESH_B), ZLinkFrameworkRuntimeState.Serving);
});

test('multi-mesh host relocation enters Error when one mesh commits to target and another fails', async (t) => {
  const { host, rollbackCalls } = await startTwoMeshHost(t);
  const meshBStarted = deferred();
  const releaseMeshA = deferred();

  t.mock.method(host.serviceRelocation, 'relocateMesh', async (meshName) => {
    if (meshName === MESH_A) {
      await releaseMeshA.promise;
      return { targetCommittedCount: 1 };
    }
    meshBStarted.resolve();
    throw new Error('mesh-b relocation failed');
  });

  const relocating = host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  await meshBStarted.promise;
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(rollbackCalls.length, 0, 'Host must wait for mesh-a before rolling back');

  releaseMeshA.resolve();
  const result = await relocating;

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Error);
  assert.equal(rollbackCalls.length, 0);

  await host.routeMeshCoordinator.rollbackHostRetire(1_000);
  assert.equal(rollbackCalls.length, 0, 'Prepared retiring state must be cleared');

  assert.notEqual(await readLocalDescriptorState(host, MESH_A), ZLinkFrameworkRuntimeState.Serving);
  assert.notEqual(await readLocalDescriptorState(host, MESH_B), ZLinkFrameworkRuntimeState.Serving);
});

test('multi-mesh host relocation rolls back to Serving when all meshes fail without target commits', async (t) => {
  const { host, rollbackCalls } = await startTwoMeshHost(t);

  t.mock.method(host.serviceRelocation, 'relocateMesh', async (meshName) => {
    throw new Error(`${meshName} failed before commit`);
  });

  const result = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Serving);
  assert.deepEqual(new Set(rollbackCalls), new Set([MESH_A, MESH_B]));

  assert.equal(await readLocalDescriptorState(host, MESH_A), ZLinkFrameworkRuntimeState.Serving);
  assert.equal(await readLocalDescriptorState(host, MESH_B), ZLinkFrameworkRuntimeState.Serving);
});

test('multi-mesh host relocation completes as Relocated when every mesh succeeds', async (t) => {
  const { host, rollbackCalls } = await startTwoMeshHost(t);

  t.mock.method(host.serviceRelocation, 'relocateMesh', async () => ({
    targetCommittedCount: 1
  }));

  const result = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Relocated);
  assert.equal(rollbackCalls.length, 0);
});

test('coordinator aggregates sibling stop-starting and void outcomes after every mesh settles', async () => {
  const splitRollbacks = [];
  const meshBReady = deferred();
  const releaseMeshB = deferred();
  let meshBSignal;
  let meshBStopStarting;

  const splitCoordinator = createTwoMeshCoordinator({
    rollbackRetiring: async (meshName) => {
      splitRollbacks.push(meshName);
    },
    drainResources: async (meshName, signal, stopStartingSignal) => {
      if (meshName === MESH_A) {
        throw new Error('mesh-a failed');
      }
      meshBSignal = signal;
      meshBStopStarting = stopStartingSignal;
      meshBReady.resolve();
      await releaseMeshB.promise;
      return { targetCommittedCount: 1 };
    }
  });
  splitCoordinator.markServing();
  assert.equal(await splitCoordinator.prepareHostRetire(1_000), 'prepared');

  const splitPending = splitCoordinator.relocateHost(5_000);
  await meshBReady.promise;
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(meshBStopStarting.aborted, true);
  assert.equal(meshBSignal.aborted, false);
  releaseMeshB.resolve();

  const splitResult = await splitPending;
  assert.equal(splitResult.kind, 'forceStopped');
  assert.ok(splitResult.error instanceof ServiceRelocationAuthorityError);
  assert.deepEqual(splitRollbacks, []);
  await splitCoordinator.rollbackHostRetire(1_000);
  assert.deepEqual(splitRollbacks, []);

  const voidRollbacks = [];
  const voidCoordinator = createTwoMeshCoordinator({
    rollbackRetiring: async (meshName) => {
      voidRollbacks.push(meshName);
    },
    drainResources: async (meshName) => {
      if (meshName === MESH_A) {
        throw new Error('mesh-a failed');
      }
    }
  });
  voidCoordinator.markServing();
  assert.equal(await voidCoordinator.prepareHostRetire(1_000), 'prepared');

  const voidResult = await voidCoordinator.relocateHost(5_000);
  assert.equal(voidResult.kind, 'forceStopped');
  assert.ok(!(voidResult.error instanceof ServiceRelocationAuthorityError));
  assert.deepEqual(new Set(voidRollbacks), new Set([MESH_A, MESH_B]));
});

test('relocateMesh reports committed unit count and preserves target-side evidence on sibling stop', async (t) => {
  const emptyRuntime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    actorManager: () => undefined
  });
  assert.deepEqual(await emptyRuntime.relocateMesh(MESH_A), { targetCommittedCount: 0 });

  const actorA = { actorId: 'actor-a', meshName: MESH_A, actor: {} };
  const actorB = { actorId: 'actor-b', meshName: MESH_A, actor: {} };
  let states = [actorA];
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => ({ relocationActivations: () => [] }),
    actorManager: () => ({
      snapshotStates: () => states,
      getState: (id) => states.find((state) => state.actorId === id)
    })
  });
  t.mock.method(runtime, 'relocateStandaloneActor', async () => {});

  // All skipped -> 0 committed.
  const skippedActor = { actorId: 'actor-skipped', meshName: MESH_A, actor: {} };
  states = [skippedActor];
  const skippedRuntime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => ({ relocationActivations: () => [] }),
    actorManager: () => ({
      snapshotStates: () => [skippedActor],
      getState: () => undefined
    })
  });
  assert.deepEqual(await skippedRuntime.relocateMesh(MESH_A), { targetCommittedCount: 0 });

  // One committed unit -> 1.
  states = [actorA];
  assert.deepEqual(await runtime.relocateMesh(MESH_A), { targetCommittedCount: 1 });

  // Sibling stop-starting arrives while both units are in flight; unit A settles first,
  // unit B finishes afterwards, and target-side commit evidence is preserved.
  states = [actorA, actorB];
  const stopStarting = new AbortController();
  const firstStarted = deferred();
  const releaseFirst = deferred();
  const secondStarted = deferred();
  const releaseSecond = deferred();
  const racingRuntime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => ({ relocationActivations: () => [] }),
    actorManager: () => ({
      snapshotStates: () => states,
      getState: (id) => states.find((state) => state.actorId === id)
    }),
    shutdownRequested: () => new AbortController().signal
  });
  t.mock.method(racingRuntime, 'relocateStandaloneActor', async (_meshName, state) => {
    if (state.actorId === 'actor-a') {
      firstStarted.resolve();
      await releaseFirst.promise;
      return;
    }
    secondStarted.resolve();
    await releaseSecond.promise;
  });

  const racing = racingRuntime.relocateMesh(
    MESH_A,
    1n,
    new AbortController().signal,
    stopStarting.signal
  );
  await Promise.all([firstStarted.promise, secondStarted.promise]);
  stopStarting.abort(new Error('sibling mesh failed'));
  releaseFirst.resolve();
  await new Promise((resolve) => setTimeout(resolve, 10));
  releaseSecond.resolve();
  await assert.rejects(racing, ServiceRelocationAuthorityError);

  // When every started unit finishes after stop-starting without hitting the abort check,
  // relocateMesh returns the committed unit count so the coordinator can aggregate it.
  const quietStop = new AbortController();
  const lastStarted = deferred();
  const releaseLast = deferred();
  const completedRuntime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => ({ relocationActivations: () => [] }),
    actorManager: () => ({
      snapshotStates: () => [actorA],
      getState: () => actorA
    }),
    shutdownRequested: () => new AbortController().signal
  });
  t.mock.method(completedRuntime, 'relocateStandaloneActor', async () => {
    lastStarted.resolve();
    await releaseLast.promise;
  });
  const completing = completedRuntime.relocateMesh(
    MESH_A,
    1n,
    new AbortController().signal,
    quietStop.signal
  );
  await lastStarted.promise;
  quietStop.abort(new Error('sibling mesh failed'));
  releaseLast.resolve();
  assert.deepEqual(await completing, { targetCommittedCount: 1 });
});
