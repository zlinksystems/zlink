const {
  ZLinkSpotNodeRuntimeManager
} = require('../../packages/framework/dist/runtime/spots/spot-node-runtime-manager');
const { ZLinkLocationAutoConnectType } = require('../../packages/framework/dist/contracts');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  ZLinkInMemoryLocationRepository
} = require('../../packages/framework/dist/runtime/locations/in-memory-location-store');
const {
  ServiceTopologyRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-topology-registry');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const { encodeRoutingIdStorageHex } = require('../../packages/framework/dist/runtime/routing-id');
const { ZLinkFrameworkRuntimeState } = require('../../packages/framework/dist/contracts');

const MESH = 'mesh';
const T0 = new Date('2027-01-02T00:00:00.000Z');

function descriptor(rid, lifecycleGeneration, ownerId, leaseGeneration) {
  return {
    meshName: MESH,
    rid,
    lifecycleGeneration,
    descriptorRevision: 1n,
    endpoint: 'tcp://127.0.0.1:9001',
    channelWeights: { events: 100 },
    securityIdentity: 'plaintext',
    ownerId,
    leaseGeneration,
    updatedAt: T0,
    objectRole: 'server',
    state: ZLinkFrameworkRuntimeState.Serving,
    objectCapabilities: [],
    placementWeight: 100,
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: 10 },
      spots: { active: 0, reserved: 0, limit: 10 },
      spotTypes: []
    }
  };
}

function seedVerified(resolver, desc, now, expiresAt) {
  resolver.observeDescriptors(MESH, resolver.beginRead(), [desc]);
  resolver.onOwnerLeaseRead(desc.ownerId, resolver.beginRead(), {
    kind: 'found',
    token: { ownerId: desc.ownerId, leaseGeneration: desc.leaseGeneration },
    leaseExpiresAt: expiresAt,
    storeNow: now
  });
}

test('graceful lease release excludes channel target immediately and keeps inbound source until ended admission removed', async () => {
  const rid = 'peer-graceful';
  const ridHex = encodeRoutingIdStorageHex(rid);
  let storeNow = T0;
  let retains = true;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => ({ kind: 'missing', storeNow }),
    hasStoreTimeReached: (t) => storeNow.getTime() >= t.getTime()
  });
  resolver.bindRouteRetention(MESH, (hex, gen) => retains && hex === ridHex && gen === 1n);

  const desc = descriptor(rid, 1n, 'owner-1', 1n);
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));
  assert.equal(resolver.isTargetCandidateEligible(MESH, rid, 1n), true);
  const initial = await resolver.accept(MESH, rid, 1n, ridHex);
  assert.equal(initial?.ownerId, 'owner-1');

  // Exact read returns Missing with storeNow < expiresAt -> graceful release.
  resolver.onOwnerLeaseRead('owner-1', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 5_000)
  });

  assert.equal(resolver.isTargetCandidateEligible(MESH, rid, 1n), false);
  const duringGrace = resolver.accept(MESH, rid, 1n, ridHex);
  assert.equal(duringGrace?.ownerId, 'owner-1');

  // Ended admission removed -> drops graceful-release value.
  retains = false;
  resolver.onEndedAdmissionRemoved(MESH, ridHex, 1n);
  const afterDiscard = await resolver.accept(MESH, rid, 1n, ridHex);
  assert.equal(afterDiscard, undefined);
});

test('missing without retained route discards immediately and late missing does not revive', async () => {
  const rid = 'peer-no-route';
  const ridHex = encodeRoutingIdStorageHex(rid);
  let retains = false;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => ({ kind: 'missing', storeNow: T0 }),
    hasStoreTimeReached: () => false
  });
  resolver.bindRouteRetention(MESH, () => retains);

  const desc = descriptor(rid, 1n, 'owner-2', 1n);
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));

  resolver.onOwnerLeaseRead('owner-2', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 5_000)
  });

  retains = true;
  assert.equal(await resolver.accept(MESH, rid, 1n, ridHex), undefined);

  // Late Missing after discard must not revive.
  resolver.onOwnerLeaseRead('owner-2', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 10_000)
  });
  assert.equal(await resolver.accept(MESH, rid, 1n, ridHex), undefined);
});

test('non-graceful peer ended admission removal keeps remembered owner', () => {
  const rid = 'peer-non-graceful';
  const ridHex = encodeRoutingIdStorageHex(rid);
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => ({ kind: 'missing', storeNow: T0 }),
    hasStoreTimeReached: () => false
  });
  resolver.bindRouteRetention(MESH, () => true);

  const desc = descriptor(rid, 1n, 'owner-3', 1n);
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));
  resolver.onEndedAdmissionRemoved(MESH, ridHex, 1n);

  assert.equal(resolver.isTargetCandidateEligible(MESH, rid, 1n), true);
  assert.equal(resolver.accept(MESH, rid, 1n, ridHex)?.ownerId, 'owner-3');
});

test('graceful lease release discards on expiry, different token, store replacement, and non-graceful missing', async () => {
  const rid = 'peer-discard';
  const ridHex = encodeRoutingIdStorageHex(rid);
  let storeNow = T0;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => ({ kind: 'missing', storeNow }),
    hasStoreTimeReached: (t) => storeNow.getTime() >= t.getTime()
  });
  resolver.bindRouteRetention(MESH, () => true);
  const desc = descriptor(rid, 1n, 'owner-4', 1n);

  // 1. Store time reaches ExpiresAt.
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));
  resolver.onOwnerLeaseRead('owner-4', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 10_000)
  });
  storeNow = new Date(T0.getTime() + 60_000);
  assert.equal(await resolver.accept(MESH, rid, 1n, ridHex), undefined);
  storeNow = T0;

  // 2. Different token observed.
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));
  resolver.onOwnerLeaseRead('owner-4', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 10_000)
  });
  resolver.onOwnerLeaseRead('owner-4', resolver.beginRead(), {
    kind: 'found',
    token: { ownerId: 'owner-4', leaseGeneration: 2n },
    leaseExpiresAt: new Date(T0.getTime() + 120_000),
    storeNow: new Date(T0.getTime() + 15_000)
  });
  assert.equal(await resolver.accept(MESH, rid, 1n, ridHex), undefined);

  // 3. Store replaced.
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));
  resolver.onOwnerLeaseRead('owner-4', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 10_000)
  });
  resolver.clear();
  assert.equal(await resolver.accept(MESH, rid, 1n, ridHex), undefined);

  // 4. Missing with storeNow >= expiresAt -> immediate discard.
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));
  resolver.onOwnerLeaseRead('owner-4', resolver.beginRead(), {
    kind: 'missing',
    storeNow: new Date(T0.getTime() + 60_000)
  });
  assert.equal(await resolver.accept(MESH, rid, 1n, ridHex), undefined);
});

test('in-memory store preserves storeNow on missing owner lease and topology registry notifies ended admission removal', async () => {
  const store = new ZLinkInMemoryLocationRepository(() => T0);
  const missing = await store.readOwnerLease('absent-owner');
  assert.equal(missing.kind, 'missing');
  assert.equal(missing.storeNow?.getTime(), T0.getTime());

  const removed = [];
  const registry = new ServiceTopologyRegistry({
    meshName: MESH,
    nodeRoutingId: 'local-node',
    advertisedEndpoint: 'tcp://127.0.0.1:9000',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    channels: [{ name: 'events', weight: 100 }],
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    securityIdentity: 'plaintext',
    applicationVersion: 1n,
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 100,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0,
    state: ZLinkFrameworkRuntimeState.Serving
  });
  registry.observeEndedAdmissionRemoved((rid, lifecycle) => removed.push([rid, lifecycle]));
  registry.admit(
    {
      meshName: MESH,
      nodeRoutingId: 'peer-manual',
      advertisedEndpoint: 'tcp://127.0.0.1:9002',
      lifecycleGeneration: 7n,
      descriptorRevision: 1n,
      channels: [{ name: 'events', weight: 100 }],
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      securityIdentity: 'plaintext',
      applicationVersion: 1n,
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 100,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0,
      state: ZLinkFrameworkRuntimeState.Serving
    },
    'conn-1',
    undefined,
    undefined,
    ServiceWireCommand.admit
  );
  registry.disconnect('peer-manual', 'conn-1', { generation: 1n, receiveSeq: 1 });
  assert.equal(registry.retainsAdmission('peer-manual', 7n), true);

  // Manual peer (not expected) retired when missing from scan, then cleared on empty receive.
  assert.equal(
    registry.retireMissingManualPeerAdmissions(
      2,
      () => false,
      (rid, lifecycle) => rid === 'peer-manual' && lifecycle === 7n
    ),
    true
  );
  registry.clearRetiredEndedAdmissionsOnEmptyReceive(3);
  assert.equal(registry.retainsAdmission('peer-manual', 7n), false);
  assert.deepEqual(removed, [['peer-manual', 7n]]);
});

test('disconnect and forgetTargetCandidate retain remembered owner across ended admission in both orders', async () => {
  for (const order of ['disconnect-first', 'missing-first']) {
    const rid = `peer-${order}`;
    const ridHex = encodeRoutingIdStorageHex(rid);
    const endpoint = 'tcp://127.0.0.1:9001';
    const desc = descriptor(rid, 7n, `owner-${order}`, 1n);
    const registry = new ServiceTopologyRegistry({
      meshName: MESH,
      nodeRoutingId: 'local-node',
      advertisedEndpoint: 'tcp://127.0.0.1:9000',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      channels: [{ name: 'events', weight: 100 }],
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      securityIdentity: 'plaintext',
      applicationVersion: 1n,
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 100,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0,
      state: ZLinkFrameworkRuntimeState.Serving
    });
    const resolver = new ZLinkRequestSourceResolver({
      listMeshNodes: async () => [],
      readOwnerLease: async () => ({ kind: 'missing', storeNow: new Date(T0.getTime() + 10_000) }),
      hasStoreTimeReached: () => false
    });
    resolver.bindRouteRetention(MESH, (_ridHex, gen) => registry.retainsAdmission(rid, gen));
    registry.observeEndedAdmissionRemoved((removedRid, lifecycle) =>
      resolver.onEndedAdmissionRemoved(MESH, encodeRoutingIdStorageHex(removedRid), lifecycle)
    );

    registry.admit(
      {
        meshName: MESH,
        nodeRoutingId: rid,
        advertisedEndpoint: endpoint,
        lifecycleGeneration: 7n,
        descriptorRevision: 1n,
        channels: [{ name: 'events', weight: 100 }],
        protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
        securityIdentity: 'plaintext',
        applicationVersion: 1n,
        placementWeight: 100,
        activeCapacityLimit: 100,
        pendingCapacityLimit: 100,
        activeCapacityUsed: 0,
        pendingCapacityUsed: 0,
        state: ZLinkFrameworkRuntimeState.Serving
      },
      'conn-1',
      undefined,
      undefined,
      ServiceWireCommand.admit
    );
    await resolver.observeLiveDescriptors(MESH, [desc]);
    seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));

    const doDisconnect = () => {
      registry.disconnect(rid, 'conn-1', { generation: 1n, receiveSeq: 1 });
      assert.equal(registry.retainsAdmission(rid, 7n), true);
      resolver.forgetTargetCandidate(MESH, rid, 7n, endpoint);
    };
    const doMissing = () => {
      resolver.onOwnerLeaseRead(`owner-${order}`, resolver.beginRead(), {
        kind: 'missing',
        storeNow: new Date(T0.getTime() + 5_000)
      });
    };

    if (order === 'disconnect-first') {
      doDisconnect();
      doMissing();
    } else {
      doMissing();
      doDisconnect();
    }

    // Queued inbound record from the ended admission still verifies using the retained owner.
    const accepted = await resolver.accept(MESH, rid, 7n, ridHex);
    assert.equal(accepted?.ownerId, `owner-${order}`);

    // Retiring the ended admission and clearing on empty receive discards the graceful value.
    assert.equal(
      registry.retireMissingManualPeerAdmissions(
        2,
        () => false,
        () => true
      ),
      true
    );
    registry.clearRetiredEndedAdmissionsOnEmptyReceive(3);
    assert.equal(registry.retainsAdmission(rid, 7n), false);
    assert.equal(await resolver.accept(MESH, rid, 7n, ridHex), undefined);
  }
});

test('non-graceful verified owner remains usable when retainsRoute returns false', async () => {
  const rid = 'peer-normal-verified';
  const ridHex = encodeRoutingIdStorageHex(rid);
  const desc = descriptor(rid, 1n, 'owner-normal', 1n);
  let retainChecks = 0;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => {
      throw new Error('should not reread store for live non-graceful verified owner');
    },
    hasStoreTimeReached: () => false
  });
  resolver.bindRouteRetention(MESH, () => {
    retainChecks += 1;
    return false;
  });
  seedVerified(resolver, desc, T0, new Date(T0.getTime() + 60_000));

  const fence = await resolver.accept(MESH, rid, 1n, ridHex);
  assert.equal(fence?.ownerId, 'owner-normal');
  assert.equal(retainChecks, 0);
});

test('manual peer ended admission stays during Store recovery grace and retires after grace scan', async () => {
  const rid = 'peer-manual-grace';
  const desc = descriptor(rid, 9n, 'owner-grace', 1n);
  const registry = new ServiceTopologyRegistry({
    meshName: MESH,
    nodeRoutingId: 'local-node',
    advertisedEndpoint: 'tcp://127.0.0.1:9000',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    channels: [{ name: 'events', weight: 100 }],
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    securityIdentity: 'plaintext',
    applicationVersion: 1n,
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 100,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0,
    state: ZLinkFrameworkRuntimeState.Serving
  });
  registry.admit(
    {
      meshName: MESH,
      nodeRoutingId: rid,
      advertisedEndpoint: desc.endpoint,
      lifecycleGeneration: 9n,
      descriptorRevision: 1n,
      channels: [{ name: 'events', weight: 100 }],
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      securityIdentity: 'plaintext',
      applicationVersion: 1n,
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 100,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0,
      state: ZLinkFrameworkRuntimeState.Serving
    },
    'conn-1',
    undefined,
    undefined,
    ServiceWireCommand.admit
  );
  registry.disconnect(rid, 'conn-1', { generation: 1n, receiveSeq: 1 });
  assert.equal(registry.retainsAdmission(rid, 9n), true);

  let mode = 'live';
  let tickCount = 0;
  let retireCalls = 0;
  const requestSources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => (mode === 'live' ? [desc] : []),
    readOwnerLease: async () => ({
      kind: 'found',
      token: { ownerId: 'owner-grace', leaseGeneration: 1n },
      leaseExpiresAt: new Date(T0.getTime() + 60_000),
      storeNow: T0
    }),
    hasStoreTimeReached: () => false
  });
  const manager = new ZLinkSpotNodeRuntimeManager({
    registration: {
      spotNodes: new Map([[MESH, { router: true, name: MESH }]])
    },
    detachedTaskRunner: {},
    errorSink: {}
  });
  const fakeNode = {
    status: () => ({ routingId: 'local-node', localEndpoint: 'tcp://127.0.0.1:9000' }),
    peers: () => [],
    connect: () => {},
    disconnect: () => {},
    setRequestSourceAcceptance: () => {},
    setTargetCandidateEligibility: () => {},
    onPeerDisconnected: () => {},
    refreshTargetCandidates: () => {},
    retainsPeerAdmission: (r, g) => registry.retainsAdmission(r, g),
    isPeerRouteReady: () => false,
    setEndedAdmissionRemovedObserver: () => {},
    retireMissingManualPeerAdmissions: (isMissing) => {
      retireCalls += 1;
      registry.retireMissingManualPeerAdmissions(2 + retireCalls, () => false, isMissing);
    }
  };
  manager.meshNodes.set(MESH, fakeNode);
  manager.locationAutoConnect = {
    runtime: {
      ownerId: 'local-owner',
      leaseGeneration: 1n,
      publishPeer: async () => ({}),
      unpublishPeer: async () => {}
    },
    resolver: {
      listLivePeers: async () => {
        tickCount += 1;
        if (mode === 'fail') throw new Error('store unavailable');
        const rows = mode === 'live' ? [desc] : [];
        await requestSources.observeLiveDescriptors(MESH, rows);
        return rows.map((d) => ({
          autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
          meshName: MESH,
          nodeRid: d.rid,
          endpoint: d.endpoint,
          ownerId: d.ownerId,
          leaseGeneration: d.leaseGeneration,
          lifecycleGeneration: d.lifecycleGeneration
        }));
      }
    },
    requestSources,
    options: {
      pollingIntervalMs: 15,
      ownerLeaseTtlMs: 80
    }
  };

  const waitUntil = async (pred, timeoutMs = 3000) => {
    const deadline = Date.now() + timeoutMs;
    while (!pred()) {
      if (Date.now() > deadline) throw new Error('Timed out waiting for condition');
      await new Promise((r) => setTimeout(r, 10));
    }
  };

  try {
    await manager.startLocationAutoConnect();
    await waitUntil(() => tickCount >= 1);
    assert.equal(registry.retainsAdmission(rid, 9n), true);

    // Induce Store failure then immediate recovery with empty scan (descriptor absent).
    mode = 'fail';
    const afterLive = tickCount;
    await waitUntil(() => tickCount >= afterLive + 1);

    mode = 'empty';
    const afterFail = tickCount;
    await waitUntil(() => tickCount >= afterFail + 1);
    // During recovery grace (80ms), manual ended admission must NOT be retired.
    registry.clearRetiredEndedAdmissionsOnEmptyReceive(100);
    assert.equal(registry.retainsAdmission(rid, 9n), true);

    // After recovery grace elapses and a post-grace scan runs, it must retire.
    await waitUntil(() => retireCalls > 0);
    registry.clearRetiredEndedAdmissionsOnEmptyReceive(200);
    assert.equal(registry.retainsAdmission(rid, 9n), false);
  } finally {
    await manager.quiesceLocationAutoConnect();
  }
});
