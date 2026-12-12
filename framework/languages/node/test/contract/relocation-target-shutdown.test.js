const relocationControlIngress = require('./helpers/relocation-control-ingress');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  ZLinkFormalRemoteActorAdmissionRegistry
} = require('../../packages/framework/dist/runtime/spots/formal-remote-actor-admission-registry');

function deliverCutover(runtime, meshName, cutover) {
  const bytes = wire.encodeMaintenanceRelocationControl(cutover);
  return runtime.tryHandleControl(meshName, relocationControlIngress({
    sourceNodeRid: 'source',
    parts: [{ data: () => bytes, close() {} }]
  }));
}
const { ZLinkHostServiceRelocationRuntime } = framework;

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function acceptedAdmissionFixture({ meshName, transferId, requestFingerprint }) {
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addRouteMesh(meshName).listen(`inproc://${meshName}`).routingId('target');
  });
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const registry = new ZLinkFormalRemoteActorAdmissionRegistry();
  host.setSpotManager({ formalRemoteActorAdmissions: registry, async drainForShutdown() {} });
  const actorRef = { actorId: 'actor', nodeRid: 'source', objectGeneration: 5n };
  return {
    meshName,
    host,
    registry,
    transferId,
    actorRef,
    begin() {
      return registry.begin({
        actorId: actorRef.actorId,
        actorType: 'actor-type',
        actorRef,
        spotId: 'target-spot',
        targetSpotGeneration: 1n,
        expectedMembershipEpoch: 1n,
        requestFingerprint,
        transferId
      });
    },
    complete() {
      registry.complete(transferId, { accepted: true, actorRef });
    }
  };
}

// Only the Store response and restored object are controlled. The attempt lane,
// cutover validation, authority retry, finalize and shutdown paths are production.
function targetFixture(runtime = new ZLinkHostServiceRelocationRuntime({}), meshName = 'mesh') {
  const coordinator = {
    ownerId: 'source-owner',
    leaseGeneration: 3n,
    nodeRid: 'source',
    nodeGeneration: 2n,
    expectedAuthorityStoreVersion: 'source-v1'
  };
  const object = {
    kind: 'actor',
    actorId: 'actor',
    objectGeneration: 5n,
    expectedAuthorityOwnerGeneration: 11n
  };
  const prepare = {
    relocation: { high: 0n, low: 17n },
    targetAttemptGeneration: 1n,
    coordinator,
    object,
    target: {
      nodeRid: 'target',
      nodeGeneration: 6n,
      ownerId: 'target-owner',
      ownerLeaseGeneration: 14n
    }
  };
  const events = [];
  const authority = { kind: 'snapshot', ownerId: 'target-owner' };
  const stage = {
    offer: {
      prepare,
      authenticatedSourceNodeRid: 'source',
      prepareFingerprint: 'exact-prepare',
      reservation: {
        plan: {
          targetDescriptor: { meshName, rid: 'target' },
          targetDescriptorLifecycleGeneration: 6n,
          targetOwner: { ownerId: 'target-owner', leaseGeneration: 14n },
          participants: []
        },
        prepared: {
          plan: {
            envelope: { aggregateId: '00000000-0000-0000-0000-000000000017', aggregateGeneration: 1n },
            participants: [],
            targetDescriptor: { meshName, rid: 'target' },
            targetDescriptorLifecycleGeneration: 6n,
            capacity: { actors: 0, spots: 0 },
            targetOwner: { ownerId: 'target-owner', leaseGeneration: 14n }
          },
          fence: {
            aggregateId: { value: '00000000-0000-0000-0000-000000000017' },
            aggregateGeneration: 1n
          }
        }
      }
    },
    staging: {
      primaryAuthorityKey: { value: 'actor-key' },
      hidden: new Map(),
      envelope: { participants: [] }
    },
    owner: {
      async abort() {
        events.push('abort');
      },
      async normalize() {
        events.push('normalize');
      },
      async publish() {
        events.push('publish');
      },
      async openAdmission() {
        events.push('open');
      }
    },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: false,
    boundaryRelay: [],
    releaseJoinAdmission() {},
    releaseActivation() {
      events.push('release');
    }
  };
  const store = {
    async commitAggregate() {
      events.push('cas');
      return { kind: 'committed' };
    },
    async abortAggregate() {
      events.push('reservation-abort');
      return { kind: 'aborted' };
    },
    async readOwnerLease(ownerId) {
      const storeNow = new Date();
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: 14n },
        storeNow,
        leaseExpiresAt: new Date(storeNow.getTime() + 60_000)
      };
    }
  };
  runtime.options.locationStore = () => store;
  runtime.options.spotManager = () => undefined;
  // Read reconciliation results, including unknown, are delivered independently
  // of CAS. This isolates the shutdown decision from provider serialization.
  runtime.readAggregateForCommitRetry = async () => ({
    kind: 'committed',
    authorities: new Map([['actor-key', authority]])
  });
  runtime.clearTargetRelocationPublication = async (_stage, authority) => authority;
  runtime.targetReplyRelayCoordinator = () => coordinator;
  runtime.targetStages.set('0:17:1', stage);
  const cutover = {
    ...prepare,
    kind: 'cutover',
    senderRole: 'source',
    boundaryRecordCount: 0n,
    boundaryChecksumCrc32c: 0
  };
  return {
    runtime,
    stage,
    events,
    store,
    authority,
    finalize: () => runtime.beginTargetFinalize(meshName, '0:17:1', stage),
    cutover: () => deliverCutover(runtime, meshName, cutover)
  };
}

for (const warningStarted of [false, true]) {
  test(
    `target shutdown seals READY before cutover (Warning settlement=${warningStarted})`,
    { timeout: 1500 },
    async () => {
      const meshName = `reloc-stop-${warningStarted}-${process.pid}`;
      const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
        builder.addRouteMesh(meshName).listen(`inproc://${meshName}`).routingId('target');
      });
      const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
      let fixture;
      let finalize;
      const entered = deferred();
      const read = deferred();
      try {
        await host.start();
        fixture = targetFixture(host.serviceRelocation, meshName);
        if (warningStarted) {
          fixture.runtime.readAggregateForCommitRetry = async () => {
            entered.resolve();
            return read.promise;
          };
          finalize = fixture.finalize();
          finalize.catch(() => {});
          await entered.promise;
        }
        const shutdown = host.shutdown({ deadlineMs: 1000 });
        // A cutover delivered after the seal, while a prior Store read is still
        // pending, must not claim publication for this attempt.
        await fixture.cutover();
        const result = await shutdown;
        assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
        assert.equal(fixture.stage.cutoverReceived, false);
        assert.equal(fixture.events.filter((event) => event === 'abort').length, 1);
        assert.equal(fixture.events.includes('cas'), false);
        assert.equal(fixture.runtime[inspectRuntime]().targetStages, 0);
        await fixture.cutover();
        assert.equal(fixture.events.includes('cas'), false);
        read.resolve({ kind: 'source' });
        if (finalize !== undefined) await finalize;
      } finally {
        read.resolve({ kind: 'stale' });
        await host.stop();
      }
    }
  );
}

test(
  'a queued cutover cannot verify after shutdown seals its attempt lane',
  { timeout: 1500 },
  async () => {
    const fixture = targetFixture();
    const lane = deferred();
    fixture.stage.lane = lane.promise;
    const cutover = fixture.cutover();
    const stopped = fixture.runtime.dispose();
    lane.resolve();
    await Promise.all([cutover, stopped]);
    assert.equal(fixture.stage.cutoverReceived, false);
    assert.equal(fixture.events.includes('cas'), false);
    assert.equal(fixture.events.filter((event) => event === 'abort').length, 1);
  }
);

test(
  'shutdown cleans staging after cutover boundary validation rejects its lane',
  { timeout: 1500 },
  async () => {
    const fixture = targetFixture();
    const prepare = fixture.stage.offer.prepare;
    await assert.rejects(
      deliverCutover(fixture.runtime, 'mesh', {
        ...prepare,
        kind: 'cutover',
        senderRole: 'source',
        boundaryRecordCount: 0n,
        boundaryChecksumCrc32c: 1
      }),
      /boundary confirmation mismatch/
    );
    await assert.rejects(fixture.runtime.dispose(), /boundary confirmation mismatch/);
    assert.equal(fixture.events.filter((event) => event === 'abort').length, 1);
    assert.equal(fixture.events.includes('cas'), false);
  }
);

for (const responseKind of ['pending', 'committed', 'unknown']) {
  const uncertain = responseKind !== 'pending';
  test(
    `verified cutover survives shutdown and completes CAS settlement (response=${responseKind})`,
    { timeout: 1500 },
    async (t) => {
      const fixture = targetFixture();
      const entered = deferred();
      const response = deferred();
      let reads = 0;
      fixture.store.commitAggregate = async () => {
        fixture.events.push('cas');
        if (!uncertain) {
          entered.resolve();
          await response.promise;
        }
        if (
          responseKind === 'unknown' &&
          fixture.events.filter((event) => event === 'cas').length === 1
        ) {
          const error = new Error('CAS response lost after commit');
          error.name = 'TimeoutError';
          throw error;
        }
        return { kind: 'committed' };
      };
      fixture.runtime.readAggregateForCommitRetry = async () => {
        reads += 1;
        if (uncertain && reads === 1) {
          entered.resolve();
          await response.promise;
        }
        return uncertain && reads === 1
          ? { kind: 'unknown' }
          : {
              kind: 'committed',
              authorities: new Map([['actor-key', fixture.authority]])
            };
      };
      const keepAlive = setInterval(() => {}, 1000);
      try {
        const cutover = fixture.cutover();
        cutover.catch(() => {});
        await entered.promise;
        assert.equal(fixture.stage.cutoverReceived, true);
        const stopped = fixture.runtime.dispose();
        stopped.catch(() => {});
        assert.equal(fixture.events.includes('abort'), false);
        response.resolve();
        await Promise.all([cutover, stopped]);
        assert.equal(fixture.events.includes('abort'), false);
        assert.equal(fixture.events.includes('open'), true);
        assert.equal(fixture.stage.phase, 'open');
        assert.equal(reads, uncertain ? 2 : 1);
      } finally {
        t.diagnostic(`attempt events: ${fixture.events.join(',')}`);
        response.resolve();
        clearInterval(keepAlive);
      }
    }
  );
}

// Host relocation flow 05 result table: a target whose Shutdown admission seal
// is closed rejects a new PREPARE with typed ShuttingDown (wire routeNotConnected)
// before any staging, so the source restores and reports Blocked/RelocationFailed.
function newPrepare() {
  return {
    kind: 'prepare',
    deadlineUnixMs: BigInt(Date.now() + 10000),
    relocation: { high: 0n, low: 99n },
    targetAttemptGeneration: 1n,
    sourceNodeRid: 'source',
    coordinator: {
      ownerId: 'source-owner',
      leaseGeneration: 3n,
      nodeRid: 'source',
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'source-v1'
    },
    object: { kind: 'actor', actorId: 'actor', objectGeneration: 5n },
    target: {
      nodeRid: 'target',
      nodeGeneration: 6n,
      ownerId: 'target-owner',
      ownerLeaseGeneration: 14n
    }
  };
}

test(
  'target shutdown releases an Accepted admission before PREPARE',
  { timeout: 1500 },
  async (t) => {
    const fixture = acceptedAdmissionFixture({
      meshName: `reloc-stop-admission-${process.pid}`,
      transferId: '0:99:1',
      requestFingerprint: 'accepted-join'
    });
    const { host, registry, transferId, actorRef } = fixture;
    try {
      await host.start();
      t.mock.timers.enable({ apis: ['setTimeout'] });
      const scheduled = t.mock.method(globalThis, 'setTimeout');
      const cleared = t.mock.method(globalThis, 'clearTimeout');
      const { record } = fixture.begin();
      fixture.complete();
      const timer = scheduled.mock.calls.at(-1)?.result;
      assert.ok(timer, 'Accepted admission must schedule its expiry');
      const failures = [];
      const arrival = {
        origin: 'remote',
        header: Buffer.alloc(0),
        payload: Buffer.alloc(0),
        returnResponse: false,
        resolve: () => assert.fail('parked ingress must fail during shutdown'),
        reject: (error) => failures.push(error)
      };
      assert.equal((await record.resultTask).accepted, true);
      assert.equal(
        registry.routeIngress(actorRef.actorId, actorRef.objectGeneration, arrival),
        'parked'
      );
      await host.serviceRelocation.drainTargetAttempts();
      assert.equal(registry.get(transferId)?.state, 'admitted');
      assert.equal(failures.length, 0);
      assert.equal(
        cleared.mock.calls.some(({ arguments: [handle] }) => handle === timer),
        false
      );

      const result = await host.shutdown({ deadlineMs: 1000 });
      assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
      assert.equal(registry.get(transferId)?.state, undefined);
      assert.equal(
        registry.routeIngress(actorRef.actorId, actorRef.objectGeneration, arrival),
        'not-found'
      );
      assert.equal(failures.length, 1);
      assert.match(failures[0].message, /relocation temporary queue.*aborted/);
      assert.equal(
        cleared.mock.calls.filter(({ arguments: [handle] }) => handle === timer).length,
        1
      );
    } finally {
      registry.delete(transferId);
      await host.stop();
    }
  }
);

test(
  'target shutdown releases an admission accepted while shutdown waits for admitted work',
  { timeout: 1500 },
  async (t) => {
    const fixture = acceptedAdmissionFixture({
      meshName: `reloc-stop-in-flight-admission-${process.pid}`,
      transferId: '0:100:1',
      requestFingerprint: 'in-flight-join'
    });
    const { meshName, host, registry, transferId, actorRef } = fixture;
    const waiting = deferred();
    let claim;
    let stateAtOwnerCleanup;
    const awaitZero = host.admission.awaitZero.bind(host.admission);
    t.mock.method(host.admission, 'awaitZero', (mesh, signal) => {
      const pending = awaitZero(mesh, signal);
      waiting.resolve();
      return pending;
    });
    const owner = {
      ownerAdmissionOpen: true,
      async publishDraining() {
        return true;
      },
      async cleanupOwner() {
        stateAtOwnerCleanup = registry.get(transferId)?.state;
      }
    };
    t.mock.method(owner, 'cleanupOwner');
    try {
      await host.start();
      t.mock.getter(host.locationOwner, 'currentRuntime', () => owner);
      claim = host.admission.claim(meshName, 'Actor join dispatch');
      const { record } = fixture.begin();
      const shutdown = host.shutdown({ deadlineMs: 1000 });
      await waiting.promise;
      assert.equal(host.admission.isSealed(meshName), true);
      assert.equal(registry.get(transferId)?.state, 'admitting');
      fixture.complete();
      assert.equal((await record.resultTask).accepted, true);
      assert.equal(registry.get(transferId)?.state, 'admitted');
      claim.close();

      assert.equal((await shutdown).outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
      assert.equal(owner.cleanupOwner.mock.callCount(), 1);
      assert.equal(stateAtOwnerCleanup, undefined);
      assert.equal(registry.get(transferId), undefined);
    } finally {
      claim?.close();
      registry.delete(transferId);
      await host.stop();
    }
  }
);

test(
  'dispose releases an Accepted admission when target drain rejects',
  { timeout: 1500 },
  async (t) => {
    const fixture = acceptedAdmissionFixture({
      meshName: `reloc-dispose-admission-${process.pid}`,
      transferId: '0:101:1',
      requestFingerprint: 'dispose-join'
    });
    const { host, registry, transferId, actorRef } = fixture;
    const drainError = new Error('target drain failed');
    try {
      await host.start();
      const runtime = host.serviceRelocation;
      runtime.options.shutdownRequested = () => AbortSignal.abort();
      const { record } = fixture.begin();
      fixture.complete();
      const failures = [];
      const arrival = {
        origin: 'remote',
        header: Buffer.alloc(0),
        payload: Buffer.alloc(0),
        returnResponse: false,
        resolve: () => assert.fail('parked ingress must fail during shutdown'),
        reject: (error) => failures.push(error)
      };
      assert.equal((await record.resultTask).accepted, true);
      assert.equal(
        registry.routeIngress(actorRef.actorId, actorRef.objectGeneration, arrival),
        'parked'
      );
      t.mock.method(runtime, 'drainTargetAttempts', async () => {
        throw drainError;
      });

      await assert.rejects(runtime.dispose(), (error) => error === drainError);
      assert.equal(registry.get(transferId), undefined);
      assert.equal(
        registry.routeIngress(actorRef.actorId, actorRef.objectGeneration, arrival),
        'not-found'
      );
      assert.equal(failures.length, 1);
      assert.match(failures[0].message, /relocation temporary queue.*aborted/);
    } finally {
      t.mock.restoreAll();
      registry.delete(transferId);
      await host.stop();
    }
  }
);

test('a Shutdown-sealed target rejects a new PREPARE with ShuttingDown before staging', async () => {
  const runtime = new ZLinkHostServiceRelocationRuntime({ shutdownRequested: AbortSignal.abort });
  await assert.rejects(
    runtime.handlePrepareControl('mesh', '0:99:1', newPrepare(), 'source'),
    (error) => {
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.ShuttingDown);
      return true;
    }
  );
  assert.equal(runtime[inspectRuntime]().targetStages, 0);
});

test('an open target does not report ShuttingDown for a new PREPARE', async () => {
  const runtime = new ZLinkHostServiceRelocationRuntime({});
  await assert.rejects(
    runtime.handlePrepareControl('mesh', '0:99:1', newPrepare(), 'source'),
    (error) => {
      assert.notEqual(error.kind, framework.ZLinkFrameworkErrorKind.ShuttingDown);
      return true;
    }
  );
});
