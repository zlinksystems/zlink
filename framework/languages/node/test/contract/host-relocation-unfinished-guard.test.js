const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const { ZLinkFrameworkRuntimeHost } = require('../../packages/framework/dist/runtime/host');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const { fixedRidHostClock } = require('../helpers/fixed-rid-host-clock');

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function createRuntime(phase, ownerMatches = true) {
  const relocation = phase === undefined ? undefined : { relocationId: 'prior-relocation', phase };
  const owner = { ownerId: 'owner-a', leaseGeneration: 3n };
  const snapshot = {
    ownerId: ownerMatches ? owner.ownerId : 'owner-b',
    ownerLeaseGeneration: ownerMatches ? owner.leaseGeneration : 4n,
    relocation
  };
  const calls = [];
  const runtime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      listAuthorities: async (prefix, cursor, limit, signal) => {
        calls.push({ prefix, cursor, limit, signal });
        return { kind: 'page', items: [{ snapshot }], nextCursor: undefined };
      }
    }),
    currentOwner: () => owner
  });
  return { runtime, calls };
}

test('host Relocate guard recognizes committed and later relocation phases for current owner', async () => {
  for (const phase of ['committed', 'activating', 'cleaning', 'completed']) {
    const { runtime } = createRuntime(phase);
    assert.equal(await runtime.hasUnfinishedRelocation(), true, phase);
  }
});

test('host Relocate guard ignores pre-commit, aborted, and other-owner relocation records', async () => {
  for (const phase of ['preparing', 'captured', 'prepared', 'aborted']) {
    const { runtime } = createRuntime(phase);
    assert.equal(await runtime.hasUnfinishedRelocation(), false, phase);
  }
  const { runtime, calls } = createRuntime('cleaning', false);
  assert.equal(await runtime.hasUnfinishedRelocation(), false);
  assert.equal(calls.length, 1);
});

test('host Relocate blocks before starting units and proceeds after publication is cleared', async () => {
  const createdHost = () => {
    const host = Object.create(ZLinkFrameworkRuntimeHost.prototype);
    host.executionState = { abortController: new AbortController() };
    return host;
  };

  const blockedHost = createdHost();
  let unitsStarted = 0;
  blockedHost.serviceRelocation = createRuntime('cleaning').runtime;
  blockedHost.resetBlockedRelocation = (result) => result;
  blockedHost.spotNodeRuntime = { waitForRuntimeWeightPublication: async () => unitsStarted++ };
  const blocked = await blockedHost.runRelocation(
    ZLinkFrameworkRelocationMode.PlannedMaintenance,
    1n,
    1000,
    new AbortController().signal
  );
  assert.equal(blocked.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(blocked.reason, ZLinkFrameworkRelocationReason.OperationInProgress);
  assert.equal(unitsStarted, 0);

  const clearHost = createdHost();
  let prepareCalls = 0;
  let relocateCalls = 0;
  clearHost.serviceRelocation = createRuntime(undefined).runtime;
  clearHost.spotNodeRuntime = { waitForRuntimeWeightPublication: async () => {} };
  clearHost.preflightAutomaticPeerReadiness = async () => undefined;
  clearHost.routeMeshCoordinator = {
    prepareHostRetire: async () => {
      prepareCalls += 1;
      return 'prepared';
    },
    relocateHost: async () => {
      relocateCalls += 1;
      return { kind: 'drained' };
    }
  };
  clearHost.setRuntimeState = () => {};
  clearHost.publishHostRelocated = async () => {};
  clearHost.completeRelocation = (result) => result;
  const relocated = await clearHost.runRelocation(
    ZLinkFrameworkRelocationMode.PlannedMaintenance,
    1n,
    1000,
    new AbortController().signal
  );
  assert.equal(relocated.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(prepareCalls, 1);
  assert.equal(relocateCalls, 1);
});

test(
  'host Relocate guard releases after a real relocation publication CAS',
  { timeout: 60_000 },
  async (t) => {
    const nonce = `${process.pid}-${Date.now()}`;
    const mesh = `unfinished-guard-${nonce}`;
    const sourceRid = `source-${nonce}`;
    const targetRid = `target-${nonce}`;
    const observerRid = `observer-${nonce}`;
    const locationStore = new ZLinkInMemoryProviderLocationStore();
    const relocationStore = new MemoryRelocationStore();
    const apps = [];
    let sourceMove;
    const release = deferred();
    const releaseStarted = deferred();
    let holdPublicationRelease = false;
    let publicationReleaseHeld = false;
    let heldAuthority;
    const provider = {
      read: (...args) => locationStore.read(...args),
      scan: (...args) => locationStore.scan(...args),
      write: async (request, signal) => {
        if (holdPublicationRelease && !publicationReleaseHeld) {
          for (const mutation of request.mutations) {
            if (mutation.kind !== 'put' || !mutation.key.value.startsWith('authority\x00spot\x00'))
              continue;
            const current = await locationStore.read(mutation.key, signal);
            if (current.kind !== 'found') continue;
            const previous = JSON.parse(Buffer.from(current.value.bytes).toString('utf8'));
            const next = JSON.parse(Buffer.from(mutation.bytes).toString('utf8'));
            if (
              previous.aggregate?.relocation?.phase === 'completed' &&
              (next.aggregate?.relocation?.phase === 'completed' ||
                next.aggregate?.relocation === undefined) &&
              Buffer.from(previous.payload, 'base64').equals(Buffer.from(next.payload, 'base64'))
            ) {
              publicationReleaseHeld = true;
              heldAuthority = {
                ownerId: previous.ownerId,
                leaseGeneration: previous.ownerLeaseGeneration
              };
              releaseStarted.resolve();
              await release.promise;
              break;
            }
          }
        }
        return locationStore.write(request, signal);
      }
    };
    t.after(async () => {
      release.resolve();
      try {
        await sourceMove;
      } finally {
        for (const app of apps.reverse()) await app.close();
      }
    });

    const start = createHostStarter(t, mesh, provider, relocationStore, apps);
    async function waitForPeer(app, peerRid) {
      const routeMesh = app.get(nest.ZLINK_ROUTE_MESH_RUNTIME);
      for await (const event of routeMesh.observe(mesh, 64, AbortSignal.timeout(10_000))) {
        if (
          event.status.isReady &&
          event.status.peers.some(
            (peer) =>
              String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
          )
        )
          return;
      }
      assert.fail(`Peer route to '${peerRid}' did not become ready.`);
    }

    const source = await start(sourceRid);
    const spots = source.app.get(nest.ZLINK_SPOT_MANAGER);
    await spots.getOrCreate(`moving-${nonce}`, 'room').inMesh(mesh).submit();
    const target = await start(targetRid);
    await target.app
      .get(nest.ZLINK_SPOT_MANAGER)
      .getOrCreate(`resident-${nonce}`, 'room')
      .inMesh(mesh)
      .submit();
    const observer = await start(observerRid);
    await Promise.all([
      waitForPeer(source.app, targetRid),
      waitForPeer(target.app, sourceRid),
      waitForPeer(target.app, observerRid),
      waitForPeer(observer.app, targetRid)
    ]);

    holdPublicationRelease = true;
    sourceMove = source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    await Promise.race([
      releaseStarted.promise,
      sourceMove.then((result) =>
        assert.fail(`source relocation finished early: ${require('node:util').inspect(result)}`)
      )
    ]);
    const currentOwner = [source, target, observer].find(
      (candidate) =>
        candidate.descriptor.ownerId === heldAuthority.ownerId &&
        String(candidate.descriptor.leaseGeneration) === heldAuthority.leaseGeneration
    );
    assert.ok(currentOwner, 'the committed authority owner must be one of the participating hosts');
    const beforeRelease = await currentOwner.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 2_000
    });
    assert.equal(beforeRelease.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(beforeRelease.reason, ZLinkFrameworkRelocationReason.OperationInProgress);

    release.resolve();
    assert.equal((await sourceMove).outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    const afterRelease = await currentOwner.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    assert.equal(afterRelease.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  }
);

function createHostStarter(t, mesh, provider, relocationStore, apps) {
  class Room {
    onCreate() {
      return { accepted: true };
    }
  }
  class App {}
  Injectable()(Room);

  const hostClock = fixedRidHostClock(t);
  return async function start(rid, locationStore = provider) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(locationStore)
      .addRelocationStore(relocationStore);
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(500)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(rid);
    route.channel(mesh).server();
    route
      .objects()
      .server()
      .addSpotFactory('room', Room, (factory) => factory.recreateOnRelocation());
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers: [Room] })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    hostClock.passRidRelease(500);
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
    const descriptor = await until(async () =>
      (await query.listMeshNodeDescriptors(mesh)).items.find(
        (item) => String(item.rid) === rid && item.state === 1
      )
    );
    return { app, host, descriptor };
  };
}

async function until(predicate) {
  for (let attempt = 0; attempt < 500; attempt++) {
    const found = await predicate();
    if (found) return found;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail('Expected runtime transition did not occur.');
}

test('RouteMesh draining peer keeps the target and a new host ready after relocation', { timeout: 45000 }, async (t) => {
  const nonce = `${process.pid}-${Date.now()}`;
  const mesh = `mesh-${nonce}`;
  const sourceRid = `source-${nonce}`;
  const provider = new ZLinkInMemoryProviderLocationStore();
  const relocationStore = new MemoryRelocationStore();
  const apps = [];
  t.after(async () => {
    for (const app of apps.reverse()) await app.close();
  });
  const start = createHostStarter(t, mesh, provider, relocationStore, apps);
  const source = await start(sourceRid);
  const target = await start(`target-${nonce}`);
  const targetMesh = target.app.get(nest.ZLINK_ROUTE_MESH_RUNTIME);
  await until(() => targetMesh.snapshot(mesh).peers.some(
    (peer) => String(peer.nodeRid) === sourceRid && peer.state === framework.ZLinkPeerState.Ready
  ));

  const before = targetMesh.snapshot(mesh);
  const changes = targetMesh.observe(mesh, 64, AbortSignal.timeout(20000));
  const result = await source.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 15000
  });
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  let observed;
  for await (const event of changes) {
    if (event.status.peers.some((peer) => String(peer.nodeRid) === sourceRid &&
      peer.state === framework.ZLinkPeerState.Draining)) {
      observed = event.status;
      break;
    }
  }
  assert.ok(observed);
  assert.ok(observed.sequence > before.sequence);
  assert.equal(observed.readyPeerCount, 0);
  assert.equal(observed.isReady, true);
  assert.equal(observed.state, framework.ZLinkTopologyState.Ready);

  // The smaller RID connects, so the first new host would dial the source and the source the second.
  for (const [index, prefix] of ['new-host', 'z-new-host'].entries()) {
    const { app } = await start(`${prefix}-${nonce}`);
    const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
    const old = (await query.listMeshNodeDescriptors(mesh)).items.find(
      (item) => String(item.rid) === sourceRid
    );
    assert.equal(old.state, framework.ZLinkFrameworkRuntimeState.Relocated);
    assert.equal(old.lifecycleGeneration, source.descriptor.lifecycleGeneration);

    const runtime = app.get(nest.ZLINK_ROUTE_MESH_RUNTIME);
    let status;
    for (let attempt = 0; attempt < 500; attempt++) {
      status = runtime.snapshot(mesh);
      if (status.readyPeerCount === index + 1 && peerStates(status, sourceRid).length > 0) break;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    const seen = `${prefix}: ${JSON.stringify(status.peers)}`;
    assert.deepEqual(peerStates(status, sourceRid), [framework.ZLinkPeerState.Draining], seen);
    assert.equal(status.readyPeerCount, index + 1, seen);
    assert.equal(status.peers.length, index + 2, seen);
    assert.equal(status.state, framework.ZLinkTopologyState.Ready, seen);
    assert.equal(status.isReady, true, seen);
  }
});

function peerStates(status, rid) {
  return status.peers.filter((peer) => String(peer.nodeRid) === rid).map((peer) => peer.state);
}

test('RouteMesh required peer is not connected after a crash whichever side connects', { timeout: 60000 }, async (t) => {
  const nonce = `${process.pid}-${Date.now()}`;
  const mesh = `mesh-${nonce}`;
  const provider = new ZLinkInMemoryProviderLocationStore();
  const apps = [];
  let crashed = false;
  t.after(async () => {
    // The crashed hosts have no transport or Store left to stop cleanly.
    for (const app of apps.reverse()) await app.close().catch(() => {});
  });
  const start = createHostStarter(t, mesh, provider, new MemoryRelocationStore(), apps);
  const lost = async () => {
    throw new Error('The crashed host has no Store.');
  };
  const crashingStore = {
    read: (...args) => (crashed ? lost() : provider.read(...args)),
    write: (...args) => (crashed ? lost() : provider.write(...args)),
    scan: (...args) => (crashed ? lost() : provider.scan(...args))
  };
  const { NotConnected, Ready } = framework.ZLinkPeerState;
  const survivor = await start(`m-survivor-${nonce}`);
  // The smaller RID connects: the first peer dials the survivor and the survivor dials the second.
  const rids = [`a-peer-${nonce}`, `z-peer-${nonce}`];
  const peers = [];
  for (const rid of rids) peers.push(await start(rid, crashingStore));
  const runtime = survivor.app.get(nest.ZLINK_ROUTE_MESH_RUNTIME);
  const statusWhere = (events, matches) => (async () => {
    for (;;) {
      const { value, done } = await events.next();
      assert.equal(done, false, JSON.stringify(seen.at(-1)?.peers));
      seen.push(value.status);
      if (matches(value.status)) return value.status;
    }
  })();
  const seen = [];
  const events = runtime.observe(mesh, 256, AbortSignal.timeout(40000))[Symbol.asyncIterator]();
  await statusWhere(events, (status) => status.isReady && status.readyPeerCount === 2);
  seen.splice(0, seen.length - 1);

  crashed = true;
  await Promise.all(peers.map((peer) => peer.host.spotNodeRuntime.meshNode(mesh).close()));
  const down = await statusWhere(events, (status) => status.readyPeerCount === 0);
  for (const rid of rids) assert.deepEqual(peerStates(down, rid), [NotConnected], rid);
  assert.equal(down.peers.length, 2);
  assert.equal(down.state, framework.ZLinkTopologyState.Degraded);
  assert.equal(down.isReady, false);

  // The descriptors leave Location when the owner leases of the crashed hosts end.
  const alone = await statusWhere(events, (status) => status.peers.length === 0);
  assert.equal(alone.state, framework.ZLinkTopologyState.Ready);
  assert.equal(alone.isReady, true);
  for (const rid of rids) {
    const changes = seen
      .map((status) => peerStates(status, rid))
      .filter((states, index, all) => index === 0 || String(states) !== String(all[index - 1]));
    assert.deepEqual(changes, [[Ready], [NotConnected], []], rid);
  }
  const shown = seen.map(({ sequence, observedAt, ...status }) => JSON.stringify(status));
  shown.forEach((status, index) => assert.notEqual(status, shown[index - 1], 'one status per change'));
});
