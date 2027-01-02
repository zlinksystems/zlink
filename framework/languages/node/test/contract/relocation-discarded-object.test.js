'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { randomUUID } = require('node:crypto');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('./fixtures/in-memory-location-store');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function actorProviderAuthorityKey(actorId) {
  return `authority\0actor\0${actorId}`;
}

async function until(predicate, label, timeoutMs = 15_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const value = await predicate();
    if (value) return value;
    await new Promise((r) => setTimeout(r, 10));
  }
  assert.fail(label);
}

async function waitForPeer(app, mesh, peerRid) {
  const routeMesh = app.get(nest.ZLINK_ROUTE_MESH_RUNTIME);
  for await (const event of routeMesh.observe(mesh, 64, AbortSignal.timeout(10_000))) {
    if (
      event.status.isReady &&
      event.status.peers.some(
        (peer) => String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
      )
    ) {
      return;
    }
  }
  assert.fail(`Peer route to ${peerRid} did not become ready.`);
}

async function createCluster(t, actorIds) {
  const initialActorIds = Array.isArray(actorIds) ? actorIds : [actorIds];
  const nonce = randomUUID().slice(0, 8);
  const mesh = `zl252-repro-${nonce}`;
  let storeUtc = Date.now();
  let hostNow = 100;
  t.mock.method(require('node:perf_hooks').performance, 'now', () => hostNow);

  const baseProvider = createEmptyInMemoryLocationStoreForTesting(() => new Date(storeUtc));
  const sourceControl = {
    unavailable: false,
    holdReadKey: undefined,
    readEntered: undefined,
    readRelease: undefined
  };

  function wrapProvider(control) {
    return {
      async read(key, signal) {
        if (control?.holdReadKey !== undefined && key.value === control.holdReadKey) {
          control.holdReadKey = undefined;
          control.readEntered.resolve();
          await control.readRelease.promise;
        }
        if (control?.unavailable) throw new Error('Store unavailable');
        return baseProvider.read(key, signal);
      },
      async scan(request, signal) {
        if (control?.unavailable) throw new Error('Store unavailable');
        return baseProvider.scan(request, signal);
      },
      async write(request, signal) {
        if (control?.unavailable) throw new Error('Store unavailable');
        return baseProvider.write(request, signal);
      },
      close() {
        return Promise.resolve();
      }
    };
  }

  const apps = [];
  t.after(async () => {
    sourceControl.readRelease?.resolve();
    sourceControl.unavailable = false;
    for (const app of apps.reverse()) await app.close();
  });

  async function start(label, control) {
    class Worker {
      constructor(context) {
        this.context = context;
      }
    }
    class WorkerFactory {
      create(context) {
        return new Worker(context);
      }
    }
    class Entry {
      onCreateActor() {
        return { accepted: true };
      }
    }
    const builder = nest.zlinkFramework().addLocationStore(wrapProvider(control));
    builder
      .configureLocations()
      .ownerLeaseTtlMs(30_000)
      .ownerLeaseRenewIntervalMs(5_000)
      .ownerLeaseRenewTimeoutMs(3_000)
      .pollingIntervalMs(50);
    builder
      .addRouteMesh(mesh)
      .listen('tcp://127.0.0.1:0')
      .setRoutingIdPrefix(`zl252-${label}`)
      .objects()
      .server()
      .addEntrySpot(Entry, 'Worker')
      .addActorFactory('Worker', WorkerFactory, (f) => f.recreateOnRelocation());

    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [WorkerFactory, Entry]
    })(App);

    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    return app;
  }

  // Start source first and create the actor while source is the sole server so placement is deterministic.
  const source = await start('source', sourceControl);
  const sourceRuntime = source.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  await until(
    () => sourceRuntime.status.state === ZLinkFrameworkRuntimeState.Serving,
    'source did not reach Serving'
  );
  for (const id of initialActorIds) {
    await source.get(nest.ZLINK_ACTOR_MANAGER).getOrCreate(id, 'Worker').inMesh(mesh).submit();
    assert.ok(
      sourceRuntime.actorManager.getState(id) !== undefined,
      `actor ${id} must be hosted on source`
    );
  }

  const target = await start('target', undefined);
  const targetRuntime = target.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  const sourceQuery = source.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
  const sourceDesc = await until(
    async () =>
      (await sourceQuery.listMeshNodeDescriptors(mesh)).items.find(
        (item) => item.state === 1 && String(item.rid).toLowerCase().includes('source')
      ),
    'source descriptor not found'
  );
  const targetDesc = await until(
    async () =>
      (await sourceQuery.listMeshNodeDescriptors(mesh)).items.find(
        (item) => item.state === 1 && String(item.rid).toLowerCase().includes('target')
      ),
    'target descriptor not found'
  );
  const sourceRid = String(sourceDesc.rid);
  const targetRid = String(targetDesc.rid);
  await waitForPeer(source, mesh, targetRid);
  await waitForPeer(target, mesh, sourceRid);

  return {
    mesh,
    baseProvider,
    sourceControl,
    source,
    target,
    sourceRuntime,
    targetRuntime,
    advanceHostNow(ms) {
      hostNow += ms;
    },
    advanceStoreUtc(ms) {
      storeUtc += ms;
    }
  };
}

test(
  'ZL-252 Case 3 (Node control): app destroy succeeding in Closing CAS before seal still exits cleanly with Relocated/None',
  { timeout: 30_000 },
  async (t) => {
    const actorId = `zl252-close-${randomUUID().slice(0, 8)}`;
    const cluster = await createCluster(t, actorId);
    const manager = cluster.source.get(nest.ZLINK_ACTOR_MANAGER);
    const ref = await manager.find(actorId);
    assert.ok(ref, 'actor ref must exist');

    cluster.sourceControl.holdReadKey = actorProviderAuthorityKey(actorId);
    cluster.sourceControl.readEntered = deferred();
    cluster.sourceControl.readRelease = deferred();

    const relocation = cluster.sourceRuntime.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    await cluster.sourceControl.readEntered.promise;

    // Control: app destroy succeeds in Closing CAS before seal while relocation is paused after inventory capture.
    const destroyed = await manager.destroy(ref);
    assert.equal(destroyed, true);

    cluster.sourceControl.readRelease.resolve();
    const result = await relocation;
    const hostState = cluster.sourceRuntime.status.state;
    console.log(
      `[ZL-252 Node Case 3 observed] outcome=${result.outcome} reason=${result.reason} hostState=${hostState}`
    );

    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
    assert.equal(hostState, ZLinkFrameworkRuntimeState.Relocated);
  }
);

test(
  'ZL-252 Case 1 (Node): actor discarded by owner lease loss during relocation must return Blocked/RelocationFailed and Error host state',
  { timeout: 30_000 },
  async (t) => {
    const actorId = `zl252-lease-${randomUUID().slice(0, 8)}`;
    const cluster = await createCluster(t, actorId);

    cluster.sourceControl.holdReadKey = actorProviderAuthorityKey(actorId);
    cluster.sourceControl.readEntered = deferred();
    cluster.sourceControl.readRelease = deferred();

    const relocation = cluster.sourceRuntime.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    await cluster.sourceControl.readEntered.promise;

    // Case 1: Lose source owner lease while relocation is paused after capturing actor into inventory.
    const location = cluster.sourceRuntime.locationOwner.currentRuntime;
    const owner = location.currentOwnerToken;
    assert.ok(owner, 'source must have owner token');
    const repo = new internal.ZLinkLocationStoreRepository(cluster.baseProvider, () => new Date());
    await repo.releaseOwnerLease(owner);
    await location.renewOwnerLeaseOnce();
    await until(
      () => cluster.sourceRuntime.actorManager.getState(actorId) === undefined,
      'actor was not discarded after owner lease loss'
    );

    cluster.sourceControl.readRelease.resolve();
    const result = await relocation;
    const hostState = cluster.sourceRuntime.status.state;
    console.log(
      `[ZL-252 Node Case 1 observed] outcome=${result.outcome} reason=${result.reason} hostState=${hostState}`
    );

    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
    assert.equal(hostState, ZLinkFrameworkRuntimeState.Error);
  }
);

test(
  'ZL-252 Case 2 (Node): actor discarded by solo isolation (Rule 3) with valid lease during relocation must return Blocked/RelocationFailed',
  { timeout: 30_000 },
  async (t) => {
    const actorId = `zl252-solo-${randomUUID().slice(0, 8)}`;
    const cluster = await createCluster(t, actorId);

    cluster.sourceControl.holdReadKey = actorProviderAuthorityKey(actorId);
    cluster.sourceControl.readEntered = deferred();
    cluster.sourceControl.readRelease = deferred();

    const relocation = cluster.sourceRuntime.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 300_000
    });
    await cluster.sourceControl.readEntered.promise;

    // Case 2: Store temporarily unreachable (storeUtc frozen so lease remains valid) + target closed (no ready peer)
    // Advance monotonic clock in <=5s steps past isolation timeout (60s) + 15s grace so Rule 3 discards actor.
    const location = cluster.sourceRuntime.locationOwner.currentRuntime;
    const ownerBefore = location.currentOwnerToken;
    assert.ok(ownerBefore, 'source must have owner token');

    await location.renewOwnerLeaseOnce();
    await until(
      () => location.executionRight.otherObjectHosts === true,
      'source did not record otherObjectHosts'
    );
    cluster.sourceControl.unavailable = true;
    await cluster.target.close();
    await until(
      () => location.executionRight.readyPeers.size === 0,
      'source did not observe target peer disconnect'
    );
    for (let elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
      cluster.advanceHostNow(5_000);
      location.ownerAdmissionOpen;
      await location.renewOwnerLeaseOnce();
    }
    await until(
      () => cluster.sourceRuntime.actorManager.getState(actorId) === undefined,
      'actor was not discarded by Rule 3 solo isolation'
    );

    // Store recovers while lease is still valid (storeUtc did not advance past ExpiresAt).
    cluster.sourceControl.unavailable = false;
    const renewed = await location.renewOwnerLeaseOnce();
    const ownerAfter = location.currentOwnerToken;
    assert.equal(renewed, true, 'lease renewal must succeed with same token');
    assert.equal(ownerAfter.ownerId, ownerBefore.ownerId);
    assert.equal(ownerAfter.leaseGeneration, ownerBefore.leaseGeneration);

    cluster.sourceControl.readRelease.resolve();
    const result = await relocation;
    const hostState = cluster.sourceRuntime.status.state;
    console.log(
      `[ZL-252 Node Case 2 observed] outcome=${result.outcome} reason=${result.reason} hostState=${hostState}`
    );

    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
    assert.equal(hostState, ZLinkFrameworkRuntimeState.Serving);
    assert.equal(
      cluster.sourceRuntime.actorManager.getState(actorId),
      undefined,
      'discarded actor must not be revived'
    );
    const freshActorId = `zl252-fresh-${randomUUID().slice(0, 8)}`;
    await cluster.source
      .get(nest.ZLINK_ACTOR_MANAGER)
      .getOrCreate(freshActorId, 'Worker')
      .inMesh(cluster.mesh)
      .submit();
    assert.ok(
      cluster.sourceRuntime.actorManager.getState(freshActorId) !== undefined,
      'host returned to Serving must accept new actor creation'
    );
  }
);

test(
  'ZL-252 Case 3b (Node): Rule 3 discard with valid lease after another actor committed on target must enter Error',
  { timeout: 30_000 },
  async (t) => {
    const actor1 = `zl252-commit-${randomUUID().slice(0, 8)}`;
    const actor2 = `zl252-split-${randomUUID().slice(0, 8)}`;
    const cluster = await createCluster(t, [actor1, actor2]);

    cluster.sourceControl.holdReadKey = actorProviderAuthorityKey(actor2);
    cluster.sourceControl.readEntered = deferred();
    cluster.sourceControl.readRelease = deferred();

    const relocation = cluster.sourceRuntime.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 300_000
    });
    await cluster.sourceControl.readEntered.promise;
    const targetRuntime = cluster.target.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    await until(
      () => targetRuntime.actorManager.getState(actor1) !== undefined,
      'actor1 did not commit on target'
    );

    const location = cluster.sourceRuntime.locationOwner.currentRuntime;
    const ownerBefore = location.currentOwnerToken;
    await location.renewOwnerLeaseOnce();
    await until(
      () => location.executionRight.otherObjectHosts === true,
      'otherObjectHosts not set'
    );
    cluster.sourceControl.unavailable = true;
    await cluster.target.close();
    await until(
      () => location.executionRight.readyPeers.size === 0,
      'target disconnect not observed'
    );
    for (let elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
      cluster.advanceHostNow(5_000);
      location.ownerAdmissionOpen;
      await location.renewOwnerLeaseOnce();
    }
    await until(
      () => cluster.sourceRuntime.actorManager.getState(actor2) === undefined,
      'actor2 was not discarded by Rule 3'
    );
    cluster.sourceControl.unavailable = false;
    const renewed = await location.renewOwnerLeaseOnce();
    assert.equal(renewed, true);
    assert.equal(location.currentOwnerToken.leaseGeneration, ownerBefore.leaseGeneration);

    cluster.sourceControl.readRelease.resolve();
    const result = await relocation;
    const hostState = cluster.sourceRuntime.status.state;
    console.log(
      `[ZL-252 Node Case 3b observed] outcome=${result.outcome} reason=${result.reason} hostState=${hostState}`
    );
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
    assert.equal(hostState, ZLinkFrameworkRuntimeState.Error);
  }
);

test(
  'ZL-252 Case 4 (Node): already-discarded actor whose authority becomes Missing with valid lease must return Serving',
  { timeout: 30_000 },
  async (t) => {
    const actorId = `zl252-missing-${randomUUID().slice(0, 8)}`;
    const cluster = await createCluster(t, actorId);

    cluster.sourceControl.holdReadKey = actorProviderAuthorityKey(actorId);
    cluster.sourceControl.readEntered = deferred();
    cluster.sourceControl.readRelease = deferred();

    const relocation = cluster.sourceRuntime.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 300_000
    });
    await cluster.sourceControl.readEntered.promise;

    const location = cluster.sourceRuntime.locationOwner.currentRuntime;
    const ownerBefore = location.currentOwnerToken;
    await location.renewOwnerLeaseOnce();
    await until(
      () => location.executionRight.otherObjectHosts === true,
      'otherObjectHosts not set'
    );
    cluster.sourceControl.unavailable = true;
    await cluster.target.close();
    await until(
      () => location.executionRight.readyPeers.size === 0,
      'target disconnect not observed'
    );
    for (let elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
      cluster.advanceHostNow(5_000);
      location.ownerAdmissionOpen;
      await location.renewOwnerLeaseOnce();
    }
    await until(
      () => cluster.sourceRuntime.actorManager.getState(actorId) === undefined,
      'actor was not discarded by Rule 3'
    );

    // Delete the authority row in the Store while lease remains valid.
    const key = { value: actorProviderAuthorityKey(actorId) };
    const existing = await cluster.baseProvider.read(key);
    assert.ok(existing && existing.value !== undefined, 'authority must exist before deletion');
    await cluster.baseProvider.write({
      conditions: [],
      mutations: [{ kind: 'delete', key }]
    });
    const afterDelete = await cluster.baseProvider.read(key);
    assert.equal(afterDelete.value, undefined, 'authority must be Missing after deletion');

    cluster.sourceControl.unavailable = false;
    const renewed = await location.renewOwnerLeaseOnce();
    assert.equal(renewed, true);
    assert.equal(location.currentOwnerToken.leaseGeneration, ownerBefore.leaseGeneration);

    cluster.sourceControl.readRelease.resolve();
    const result = await relocation;
    const hostState = cluster.sourceRuntime.status.state;
    console.log(
      `[ZL-252 Node Case 4 observed] outcome=${result.outcome} reason=${result.reason} hostState=${hostState}`
    );
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
    assert.equal(hostState, ZLinkFrameworkRuntimeState.Serving);
  }
);

test(
  'ZL-252 Case 5 (Node): actor discarded with valid lease then owner lease lost during judgment must enter Error',
  { timeout: 30_000 },
  async (t) => {
    const actorId = `zl252-j1-${randomUUID().slice(0, 8)}`;
    const cluster = await createCluster(t, actorId);

    cluster.sourceControl.holdReadKey = actorProviderAuthorityKey(actorId);
    cluster.sourceControl.readEntered = deferred();
    cluster.sourceControl.readRelease = deferred();

    const relocation = cluster.sourceRuntime.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 300_000
    });
    await cluster.sourceControl.readEntered.promise;

    const location = cluster.sourceRuntime.locationOwner.currentRuntime;
    await location.renewOwnerLeaseOnce();
    await until(
      () => location.executionRight.otherObjectHosts === true,
      'otherObjectHosts not set'
    );
    cluster.sourceControl.unavailable = true;
    await cluster.target.close();
    await until(
      () => location.executionRight.readyPeers.size === 0,
      'target disconnect not observed'
    );
    for (let elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
      cluster.advanceHostNow(5_000);
      location.ownerAdmissionOpen;
      await location.renewOwnerLeaseOnce();
    }
    await until(
      () => cluster.sourceRuntime.actorManager.getState(actorId) === undefined,
      'actor was not discarded by Rule 3'
    );

    // Recover store with valid lease first, then lose owner lease before judgment finishes.
    cluster.sourceControl.unavailable = false;
    assert.equal(await location.renewOwnerLeaseOnce(), true);
    await until(
      () =>
        location.ownerAdmissionOpen &&
        !location.ownerLeaseRecoveryRequired &&
        location.currentOwnerToken !== undefined,
      'recovered owner lease was not observed before judgment lease loss'
    );
    const owner = location.currentOwnerToken;
    const repo = new internal.ZLinkLocationStoreRepository(cluster.baseProvider, () => new Date());
    await repo.releaseOwnerLease(owner);
    await location.renewOwnerLeaseOnce();

    cluster.sourceControl.readRelease.resolve();
    const result = await relocation;
    const hostState = cluster.sourceRuntime.status.state;
    console.log(
      `[ZL-252 Node Case 5 observed] outcome=${result.outcome} reason=${result.reason} hostState=${hostState}`
    );
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
    assert.equal(hostState, ZLinkFrameworkRuntimeState.Error);
  }
);
