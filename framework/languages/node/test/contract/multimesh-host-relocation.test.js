'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason,
  ZLinkUserSpotExecutionMode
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
    currentOwner: () => undefined,
    spotManager: () => undefined,
    actorManager: () => undefined
  });
  assert.deepEqual(await emptyRuntime.relocateMesh(MESH_A), { targetCommittedCount: 0 });

  const actorA = { actorId: 'actor-a', meshName: MESH_A, actor: {} };
  const actorB = { actorId: 'actor-b', meshName: MESH_A, actor: {} };
  let states = [actorA];
  const runtime = new ZLinkHostServiceRelocationRuntime({
    currentOwner: () => undefined,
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
    currentOwner: () => undefined,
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
    currentOwner: () => undefined,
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
    currentOwner: () => undefined,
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

function recordHostStates(t, host) {
  const states = [];
  const abort = new AbortController();
  t.after(() => abort.abort());
  const done = (async () => {
    for await (const event of host.observe(abort.signal)) {
      states.push(event.status.state);
    }
  })();
  return { states, done };
}

test('multi-mesh host relocation finishes as ShutdownRequested without Error when shutdown follows a target commit', async (t) => {
  const { host, rollbackCalls } = await startTwoMeshHost(t);
  const observer = recordHostStates(t, host);
  const publishedStates = [];
  const originalPublish = host.spotNodeRuntime.publishMeshNodeState.bind(host.spotNodeRuntime);
  t.mock.method(host.spotNodeRuntime, 'publishMeshNodeState', async (state, signal, meshName) => {
    publishedStates.push({ meshName, state });
    return originalPublish(state, signal, meshName);
  });

  const meshACommitted = deferred();
  const meshBStopObserved = deferred();
  const releaseMeshB = deferred();
  let shuttingDown;
  let stateAtRelocateEnd;
  let descriptorStatesAtRelocateEnd;

  t.mock.method(
    host.serviceRelocation,
    'relocateMesh',
    async (meshName, _targetVersion, _signal, stopStartingSignal) => {
      if (meshName === MESH_A) {
        meshACommitted.resolve();
        return { targetCommittedCount: 1 };
      }
      const onAbort = () => meshBStopObserved.resolve();
      if (stopStartingSignal?.aborted === true) onAbort();
      else stopStartingSignal?.addEventListener('abort', onAbort, { once: true });
      try {
        await meshBStopObserved.promise;
        await releaseMeshB.promise;
        throw stopStartingSignal?.reason ?? new Error('Shutdown requested.');
      } finally {
        stopStartingSignal?.removeEventListener('abort', onAbort);
      }
    }
  );

  const relocating = host
    .relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 5_000
    })
    .then(async (result) => {
      stateAtRelocateEnd = host.status.state;
      descriptorStatesAtRelocateEnd = {
        [MESH_A]: await readLocalDescriptorState(host, MESH_A),
        [MESH_B]: await readLocalDescriptorState(host, MESH_B)
      };
      return result;
    });

  await meshACommitted.promise;
  shuttingDown = host.shutdown({ deadlineMs: 5_000 });
  await meshBStopObserved.promise;
  releaseMeshB.resolve();

  const result = await relocating;
  const shutdownResult = await shuttingDown;
  await observer.done;
  t.diagnostic(`multi-mesh observed states: ${observer.states.join(' -> ')}`);

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
  assert.equal(stateAtRelocateEnd, ZLinkFrameworkRuntimeState.Draining);
  assert.ok(
    observer.states.includes(ZLinkFrameworkRuntimeState.Draining),
    `Expected Draining transition in observed states: ${observer.states.join(', ')}`
  );
  assert.ok(
    observer.states.includes(ZLinkFrameworkRuntimeState.Stopped),
    `Expected Stopped transition in observed states: ${observer.states.join(', ')}`
  );
  assert.equal(
    observer.states.includes(ZLinkFrameworkRuntimeState.Error),
    false,
    `Host state must never enter Error: ${observer.states.join(', ')}`
  );
  assert.notEqual(descriptorStatesAtRelocateEnd[MESH_A], ZLinkFrameworkRuntimeState.Serving);
  assert.notEqual(descriptorStatesAtRelocateEnd[MESH_B], ZLinkFrameworkRuntimeState.Serving);
  assert.equal(rollbackCalls.length, 0);
  assert.equal(
    publishedStates.some((entry) => entry.state === ZLinkFrameworkRuntimeState.Serving),
    false,
    'Serving descriptor must not be republished after relocation starts'
  );
  await host.routeMeshCoordinator.rollbackHostRetire(1_000);
  assert.equal(rollbackCalls.length, 0, 'Prepared retiring state must be cleared');
  assert.deepEqual(shutdownResult, {
    outcome: ZLinkFrameworkTerminationOutcome.Stopped,
    reason: ZLinkFrameworkTerminationReason.None
  });
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Stopped);
});

test('single-mesh host relocation finishes as ShutdownRequested without Error when shutdown follows a committed unit', async (t) => {
  class Room {}
  const { host } = await createFakeRelocationHost({
    spotNodes: {
      [MESH_A]: {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' },
        spotFactoryRegistrations: {
          room: {
            implementation: Room,
            options: { executionMode: ZLinkUserSpotExecutionMode.PerActor },
            relocation: { kind: 'disabled' }
          }
        }
      }
    },
    nodeRid: 'source'
  });
  t.after(async () => {
    await host.shutdown({ deadlineMs: 5_000 }).catch(() => undefined);
  });

  const observer = recordHostStates(t, host);
  const rollbackCalls = [];
  const publishedStates = [];
  const originalPublish = host.spotNodeRuntime.publishMeshNodeState.bind(host.spotNodeRuntime);
  t.mock.method(
    host.spotNodeRuntime,
    'reconcileAndPublishMeshNodeState',
    async function (state, meshName, signal) {
      if (state === ZLinkFrameworkRuntimeState.Serving) {
        rollbackCalls.push(meshName);
      }
      return originalPublish(state, signal, meshName);
    }
  );
  t.mock.method(host.spotNodeRuntime, 'publishMeshNodeState', async (state, signal, meshName) => {
    publishedStates.push({ meshName, state });
    return originalPublish(state, signal, meshName);
  });

  const activation = {
    spotId: 'room-1',
    spotType: Room,
    domain: { kind: 'user' },
    executionMode: ZLinkUserSpotExecutionMode.PerActor
  };
  const standaloneActor = { actorId: 'actor-1', meshName: MESH_A, actor: {} };
  t.mock.method(host.serviceRelocation.options, 'spotManager', () => ({
    relocationActivations: () => [activation],
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  }));
  t.mock.method(host.serviceRelocation.options, 'actorManager', () => ({
    snapshotStates: () => [standaloneActor],
    getState: (id) => (id === standaloneActor.actorId ? standaloneActor : undefined)
  }));

  let shuttingDown;
  let actorStarted = false;
  let stateAtRelocateEnd;
  let descriptorStateAtRelocateEnd;
  t.mock.method(host.serviceRelocation, 'relocatePerActorSpotShell', async () => {
    shuttingDown = host.shutdown({ deadlineMs: 5_000 });
  });
  t.mock.method(host.serviceRelocation, 'relocateStandaloneActor', async () => {
    actorStarted = true;
  });

  const result = await host
    .relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 5_000
    })
    .then(async (outcome) => {
      stateAtRelocateEnd = host.status.state;
      descriptorStateAtRelocateEnd = await readLocalDescriptorState(host, MESH_A);
      return outcome;
    });
  assert.ok(shuttingDown, 'Expected shutdown to start after the first unit committed');
  const shutdownResult = await shuttingDown;
  await observer.done;
  t.diagnostic(`single-mesh observed states: ${observer.states.join(' -> ')}`);

  assert.equal(actorStarted, false, 'Later batch must not start after shutdown is requested');
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
  assert.equal(stateAtRelocateEnd, ZLinkFrameworkRuntimeState.Draining);
  assert.ok(
    observer.states.includes(ZLinkFrameworkRuntimeState.Draining),
    `Expected Draining transition in observed states: ${observer.states.join(', ')}`
  );
  assert.ok(
    observer.states.includes(ZLinkFrameworkRuntimeState.Stopped),
    `Expected Stopped transition in observed states: ${observer.states.join(', ')}`
  );
  assert.equal(
    observer.states.includes(ZLinkFrameworkRuntimeState.Error),
    false,
    `Host state must never enter Error: ${observer.states.join(', ')}`
  );
  assert.notEqual(descriptorStateAtRelocateEnd, ZLinkFrameworkRuntimeState.Serving);
  assert.equal(rollbackCalls.length, 0);
  assert.equal(
    publishedStates.some((entry) => entry.state === ZLinkFrameworkRuntimeState.Serving),
    false,
    'Serving descriptor must not be republished after relocation starts'
  );
  await host.routeMeshCoordinator.rollbackHostRetire(1_000);
  assert.equal(rollbackCalls.length, 0, 'Prepared retiring state must be cleared');
  assert.deepEqual(shutdownResult, {
    outcome: ZLinkFrameworkTerminationOutcome.Stopped,
    reason: ZLinkFrameworkTerminationReason.None
  });
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Stopped);
});

test('multi-mesh host relocation finishes as ShutdownRequested when shutdown starts and every mesh commits', async (t) => {
  const { host, rollbackCalls } = await startTwoMeshHost(t);
  const observer = recordHostStates(t, host);
  const publishedStates = [];
  const originalPublish = host.spotNodeRuntime.publishMeshNodeState.bind(host.spotNodeRuntime);
  t.mock.method(host.spotNodeRuntime, 'publishMeshNodeState', async (state, signal, meshName) => {
    publishedStates.push({ meshName, state });
    return originalPublish(state, signal, meshName);
  });

  const meshACommitted = deferred();
  const meshBStopObserved = deferred();
  const releaseMeshB = deferred();
  let shuttingDown;
  let stateAtRelocateEnd;
  let descriptorStatesAtRelocateEnd;

  t.mock.method(
    host.serviceRelocation,
    'relocateMesh',
    async (meshName, _targetVersion, _signal, stopStartingSignal) => {
      if (meshName === MESH_A) {
        meshACommitted.resolve();
        return { targetCommittedCount: 1 };
      }
      const onAbort = () => meshBStopObserved.resolve();
      if (stopStartingSignal?.aborted === true) onAbort();
      else stopStartingSignal?.addEventListener('abort', onAbort, { once: true });
      try {
        await meshBStopObserved.promise;
        await releaseMeshB.promise;
        return { targetCommittedCount: 1 };
      } finally {
        stopStartingSignal?.removeEventListener('abort', onAbort);
      }
    }
  );

  const relocating = host
    .relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 5_000
    })
    .then(async (result) => {
      stateAtRelocateEnd = host.status.state;
      descriptorStatesAtRelocateEnd = {
        [MESH_A]: await readLocalDescriptorState(host, MESH_A),
        [MESH_B]: await readLocalDescriptorState(host, MESH_B)
      };
      return result;
    });

  await meshACommitted.promise;
  shuttingDown = host.shutdown({ deadlineMs: 5_000 });
  await meshBStopObserved.promise;
  releaseMeshB.resolve();

  const result = await relocating;
  const shutdownResult = await shuttingDown;
  await observer.done;
  t.diagnostic(
    `multi-mesh all-committed shutdown observed states: ${observer.states.join(' -> ')}`
  );

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
  assert.equal(stateAtRelocateEnd, ZLinkFrameworkRuntimeState.Draining);
  assert.ok(
    observer.states.includes(ZLinkFrameworkRuntimeState.Draining),
    `Expected Draining transition in observed states: ${observer.states.join(', ')}`
  );
  assert.ok(
    observer.states.includes(ZLinkFrameworkRuntimeState.Stopped),
    `Expected Stopped transition in observed states: ${observer.states.join(', ')}`
  );
  assert.equal(
    observer.states.includes(ZLinkFrameworkRuntimeState.Relocated),
    false,
    `Host state must never enter Relocated after shutdown: ${observer.states.join(', ')}`
  );
  assert.equal(
    observer.states.includes(ZLinkFrameworkRuntimeState.Error),
    false,
    `Host state must never enter Error after shutdown: ${observer.states.join(', ')}`
  );
  for (const meshName of [MESH_A, MESH_B]) {
    assert.notEqual(descriptorStatesAtRelocateEnd[meshName], ZLinkFrameworkRuntimeState.Serving);
    assert.notEqual(descriptorStatesAtRelocateEnd[meshName], ZLinkFrameworkRuntimeState.Relocated);
  }
  assert.equal(rollbackCalls.length, 0);
  assert.equal(
    publishedStates.some(
      (entry) =>
        entry.state === ZLinkFrameworkRuntimeState.Serving ||
        entry.state === ZLinkFrameworkRuntimeState.Relocated
    ),
    false,
    'Serving or Relocated descriptor must not be published after shutdown starts'
  );
  await host.routeMeshCoordinator.rollbackHostRetire(1_000);
  assert.equal(rollbackCalls.length, 0, 'Prepared retiring state must be cleared');
  assert.deepEqual(shutdownResult, {
    outcome: ZLinkFrameworkTerminationOutcome.Stopped,
    reason: ZLinkFrameworkTerminationReason.None
  });
  assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Stopped);
});

for (const scenario of [
  {
    name: 'shorter shutdown deadline',
    relocateDeadlineMs: 10_000,
    shutdownOffsetMs: 100,
    shutdownDeadlineMs: 5_000,
    disposeOffsetMs: 4_850,
    expectedLingerMs: 250
  },
  {
    name: 'longer shutdown deadline',
    relocateDeadlineMs: 200,
    shutdownOffsetMs: 50,
    shutdownDeadlineMs: 5_000,
    disposeOffsetMs: 100,
    expectedLingerMs: 1_000
  }
]) {
  test(`shutdown overlapping relocation computes mesh router linger from its own deadline (${scenario.name})`, async (t) => {
    const { host } = await startTwoMeshHost(t);
    const baseNow = Date.now();
    const basePerf = 1_000;
    let mockNow = baseNow;
    let mockPerf = basePerf;
    t.mock.method(Date, 'now', () => mockNow);
    t.mock.method(performance, 'now', () => mockPerf);

    const meshACommitted = deferred();
    const meshBStopObserved = deferred();
    const releaseMeshB = deferred();
    const observedLingerMs = [];
    const observedDisposeWallTimes = [];

    for (const meshName of [MESH_A, MESH_B]) {
      const node = host.spotNodeRuntime.meshNode(meshName);
      const originalShutdown = node.shutdown.bind(node);
      t.mock.method(node, 'shutdown', async (timeoutMs, computeLingerMs) => {
        observedLingerMs.push(computeLingerMs?.());
        return await originalShutdown(timeoutMs, computeLingerMs);
      });
    }

    const originalDispose = host.spotNodeRuntime.dispose.bind(host.spotNodeRuntime);
    t.mock.method(
      host.spotNodeRuntime,
      'dispose',
      async (signal, deadline, routerLingerDeadline) => {
        mockNow = baseNow + scenario.disposeOffsetMs;
        mockPerf = basePerf + scenario.disposeOffsetMs;
        observedDisposeWallTimes.push(routerLingerDeadline?.wallTime?.getTime());
        return await originalDispose(signal, deadline, routerLingerDeadline);
      }
    );

    t.mock.method(
      host.serviceRelocation,
      'relocateMesh',
      async (meshName, _targetVersion, _signal, stopStartingSignal) => {
        if (meshName === MESH_A) {
          meshACommitted.resolve();
          return { targetCommittedCount: 1 };
        }
        const onAbort = () => meshBStopObserved.resolve();
        if (stopStartingSignal?.aborted === true) onAbort();
        else stopStartingSignal?.addEventListener('abort', onAbort, { once: true });
        try {
          await meshBStopObserved.promise;
          await releaseMeshB.promise;
          return { targetCommittedCount: 1 };
        } finally {
          stopStartingSignal?.removeEventListener('abort', onAbort);
        }
      }
    );

    const relocating = host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: scenario.relocateDeadlineMs
    });

    try {
      await meshACommitted.promise;
      mockNow = baseNow + scenario.shutdownOffsetMs;
      mockPerf = basePerf + scenario.shutdownOffsetMs;
      const expectedShutdownDeadlineMs = mockNow + scenario.shutdownDeadlineMs;
      const shuttingDown = host.shutdown({ deadlineMs: scenario.shutdownDeadlineMs });
      const exposedDeadline = host.status.deadline;
      assert.equal(exposedDeadline?.getTime(), expectedShutdownDeadlineMs);
      exposedDeadline?.setTime(0);
      assert.equal(host.status.deadline?.getTime(), expectedShutdownDeadlineMs);

      await meshBStopObserved.promise;
      releaseMeshB.resolve();

      const relocateResult = await relocating;
      assert.equal(host.status.deadline?.getTime(), expectedShutdownDeadlineMs);
      const shutdownResult = await shuttingDown;

      assert.equal(relocateResult.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
      assert.equal(relocateResult.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
      assert.deepEqual(shutdownResult, {
        outcome: ZLinkFrameworkTerminationOutcome.Stopped,
        reason: ZLinkFrameworkTerminationReason.None
      });
      assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Stopped);
      assert.equal(host.status.deadline, undefined);
      assert.deepEqual(observedDisposeWallTimes, [expectedShutdownDeadlineMs]);
      assert.deepEqual(observedLingerMs, [scenario.expectedLingerMs, scenario.expectedLingerMs]);
    } finally {
      releaseMeshB.resolve();
    }
  });
}
