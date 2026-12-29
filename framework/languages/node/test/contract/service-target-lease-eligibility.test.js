// SPDX-License-Identifier: Elastic-2.0
'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ServiceTopologyRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-topology-registry');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkAutoConnectReconciler
} = require('../../packages/framework/dist/runtime/locations/auto-connect-reconciler');
const {
  ZLinkLocationAutoConnectType,
  ZLinkLocationRole
} = require('../../packages/framework/dist/contracts/Locations/Values');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  spotNodeAutoConnectCapability
} = require('../../packages/framework/dist/runtime/spots/spot-node-autoconnect');
const {
  MeshPeerRuntimeState
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');

function descriptor(nodeRoutingId, options = {}) {
  return {
    meshName: 'target-lease',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: `inproc://${nodeRoutingId}`,
    channels: [{ name: 'work', weight: 100 }],
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server',
    statefulCapabilities: [
      { objectKind: 'actor', stableType: 'example.actor', policy: 'recreate' }
    ],
    placementWeight: 100,
    activeCapacityLimit: 10,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0,
    ...options
  };
}

function selectedPeerRegistry(sources) {
  const registry = new ServiceTopologyRegistry(
    descriptor('local', { objectRole: 'client', statefulCapabilities: [] })
  );
  registry.admit(descriptor('peer'), 'peer-route', undefined, undefined, ServiceWireCommand.admit);
  registry.setTargetCandidateEligibility((rid, generation) =>
    sources.isTargetCandidateEligible('mesh', rid, generation)
  );
  return registry;
}

test('verified owner candidate eligibility gates select-one, multicast selection, and object placement', () => {
  const registry = new ServiceTopologyRegistry(
    descriptor('local', { objectRole: 'client', statefulCapabilities: [] })
  );
  const peer = descriptor('peer');
  assert.equal(
    registry.admit(peer, 'peer-route', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  let eligible = true;
  registry.setTargetCandidateEligibility(
    (rid, generation) => rid !== 'peer' || (generation === 1n && eligible)
  );

  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  assert.equal(registry.selectChannel('work', () => true)?.descriptor.nodeRoutingId, 'peer');
  assert.equal(registry.selectObjectPlacement('example.actor')?.nodeRoutingId, 'peer');

  eligible = false;
  assert.equal(registry.selectChannel('work'), undefined);
  assert.equal(registry.hasKnownChannelTarget('work'), false);
  assert.equal(registry.selectObjectPlacement('example.actor'), undefined);
  assert.equal(registry.objectPlacementStatus('example.actor'), 'unsupported');

  eligible = true;
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  assert.equal(registry.selectObjectPlacement('example.actor')?.nodeRoutingId, 'peer');
});

test('confirmed lease loss stays excluded through a pending and failed next read', async () => {
  let rows = [locationDescriptor()];
  let lease = liveLease('owner', 1n);
  let failNextRead = false;
  let finishRead;
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => rows,
    readOwnerLease: async () => {
      if (failNextRead) {
        return await new Promise((resolve, reject) => {
          finishRead = () => reject(new Error('Store unavailable'));
        });
      }
      return lease;
    }
  });
  await sources.observeLiveDescriptors('mesh', rows);
  const registry = selectedPeerRegistry(sources);
  lease = { kind: 'missing', storeNow: new Date(2_000) };
  await sources.observeLiveDescriptors('mesh', rows);

  failNextRead = true;
  const nextRead = sources.observeLiveDescriptors('mesh', rows);
  assert.equal(registry.selectChannel('work'), undefined, 'pending read cannot revive the target');
  finishRead();
  await assert.rejects(nextRead, /Store unavailable/);
  assert.equal(registry.selectChannel('work'), undefined, 'failed read cannot revive the target');
  sources.dispose();
});

test('first selection after an unqueried descriptor expiry excludes a connected lifecycle', async () => {
  const rows = [locationDescriptor()];
  let expired = false;
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => rows,
    readOwnerLease: async () => liveLease('owner', 1n),
    hasStoreTimeReached: () => expired
  });
  await sources.observeLiveDescriptors('mesh', rows);
  const registry = selectedPeerRegistry(sources);
  rows.splice(0);
  await sources.observeLiveDescriptors('mesh', rows);
  expired = true;
  await sources.observeLiveDescriptors('mesh', rows);
  assert.equal(registry.selectChannel('work'), undefined);
  sources.dispose();
});

test('a normal scan drops an omitted target even if the remembered owner lease is valid', async () => {
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => liveLease('owner', 1n)
  });
  await sources.observeLiveDescriptors('mesh', [locationDescriptor()]);
  const registry = selectedPeerRegistry(sources);
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  await sources.observeLiveDescriptors('mesh', []);
  assert.equal(registry.selectChannel('work'), undefined);
  assert.equal(registry.selectObjectPlacement('example.actor'), undefined);
  assert.equal(registry.readyPeer('peer')?.descriptor.nodeRoutingId, 'peer');
  await sources.observeLiveDescriptors('mesh', [locationDescriptor()]);
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  sources.dispose();
});

test('a late disconnect for a replaced address preserves the new lease observation', async () => {
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => liveLease('owner', 1n)
  });
  await sources.observeLiveDescriptors('mesh', [locationDescriptor()]);
  const moved = locationDescriptor({ endpoint: 'tcp://new:9001' });
  await sources.observeLiveDescriptors('mesh', [moved]);
  sources.forgetTargetCandidate('mesh', 'peer', 1n, 'tcp://peer:9000');
  const registry = selectedPeerRegistry(sources);
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  sources.onOwnerLeaseRead('owner', sources.beginRead(), {
    kind: 'missing',
    storeNow: new Date(2_000)
  });
  assert.equal(registry.selectChannel('work'), undefined);
  sources.forgetTargetCandidate('mesh', 'peer', 1n, 'TCP://NEW:9001');
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), true);
  sources.dispose();
});

test('only a scan started after the recovery TTL ends deferral of an omitted peer', async () => {
  let now = 0;
  let mode = 'live';
  let resume;
  let entered;
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async (owner) => {
      if (mode === 'pending' && owner === 'other-owner') {
        entered();
        await new Promise((resolve) => {
          resume = resolve;
        });
      }
      return liveLease(owner, 1n);
    }
  });
  const reconciler = new ZLinkAutoConnectReconciler({
    local: {
      autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
      role: ZLinkLocationRole.Router,
      meshName: 'mesh',
      nodeRid: 'a-local',
      endpoint: 'tcp://local:9000'
    },
    runtime: {},
    monotonicNowMs: () => now,
    options: { ownerLeaseTtlMs: 1000 },
    peerResolver: {
      async listLivePeers() {
        if (mode === 'failed') throw new Error('Store unavailable');
        const rows = mode === 'live' ? [locationDescriptor()] : [];
        rows.push(locationDescriptor({ rid: 'other', ownerId: 'other-owner' }));
        await sources.observeLiveDescriptors('mesh', rows);
        return mode === 'live' ? [{ ...autoPeerLocation(), nodeRid: 'peer' }] : [];
      }
    },
    executor: {
      connect: async () => true,
      disconnect: () => assert.fail(),
      admissionSnapshot: () => () => true
    },
    errorSink: {}
  });
  const registry = selectedPeerRegistry(sources);
  registry.setTargetCandidateEligibility((rid, generation) =>
    sources.isTargetCandidateEligible(
      'mesh',
      rid,
      generation,
      reconciler.shouldDeferMissingTarget()
    )
  );
  await reconciler.tick();
  mode = 'failed';
  await reconciler.tick();
  assert.equal(reconciler.storeFailed, true);

  async function pendingScan() {
    mode = 'pending';
    const started = new Promise((resolve) => {
      entered = resolve;
    });
    const tick = reconciler.tick();
    await started;
    return async () => {
      resume();
      await tick;
    };
  }
  const recover = await pendingScan();
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  await recover();
  now = 999;
  const inWindow = await pendingScan();
  now = 1001;
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  await inWindow();
  assert.equal(registry.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  const afterWindow = await pendingScan();
  assert.equal(registry.selectChannel('work'), undefined);
  await afterWindow();
  assert.equal(registry.selectChannel('work'), undefined);
  assert.equal(registry.readyPeer('peer')?.descriptor.nodeRoutingId, 'peer');
  sources.dispose();
});

test('descriptor disappearance keeps an admitted outbound peer until admission ends', async () => {
  const peer = {
    autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
    meshName: 'mesh',
    nodeRid: 'z-peer',
    role: ZLinkLocationRole.Router,
    endpoint: 'tcp://peer:9000',
    weight: 100,
    draining: false,
    value: 1n,
    ownerId: 'owner',
    generation: 1n,
    updatedAt: new Date(1)
  };
  let rows = [peer];
  let admitted = true;
  const disconnected = [];
  let expected = [];
  const reconciler = new ZLinkAutoConnectReconciler({
    local: {
      autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
      meshName: 'mesh',
      role: ZLinkLocationRole.Router,
      nodeRid: 'a-local',
      endpoint: 'tcp://local:9000'
    },
    runtime: {},
    peerResolver: { listLivePeers: async () => rows },
    executor: {
      connect: async () => true,
      disconnect: (target) => disconnected.push(target),
      admissionSnapshot: () => () => admitted,
      isDisconnected: () => false,
      expectPeers: (targets) => {
        expected = targets;
      }
    },
    errorSink: {}
  });

  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 1);
  assert.equal(expected.length, 1);
  rows = [];
  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 1);
  assert.equal(disconnected.length, 0);
  assert.equal(expected.length, 1);

  admitted = false;
  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 0);
  assert.equal(disconnected.length, 1);
  assert.equal(expected.length, 0);
});

test('a transient peer disconnect preserves its desired target intent until descriptor removal', async () => {
  let rows = [autoPeerLocation()];
  let onDisconnected;
  let admitted = true;
  let hasIntent = false;
  let disconnects = 0;
  const reconciler = new ZLinkAutoConnectReconciler({
    local: {
      autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
      meshName: 'mesh',
      role: ZLinkLocationRole.Router,
      nodeRid: 'a-local',
      endpoint: 'tcp://local:9000'
    },
    runtime: {},
    peerResolver: { listLivePeers: async () => rows },
    executor: {
      connect: async () => {
        hasIntent = true;
        return true;
      },
      disconnect: () => {
        disconnects++;
        hasIntent = false;
      },
      admissionSnapshot: () => () => admitted,
      isDisconnected: () => !hasIntent,
      onDisconnected: (handler) => {
        onDisconnected = handler;
      }
    },
    errorSink: {}
  });

  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 1);
  admitted = false;
  onDisconnected('tcp://peer:9000');
  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 1);
  assert.equal(disconnects, 0);
  assert.equal(hasIntent, true);

  rows = [];
  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 0);
  assert.equal(disconnects, 1);
  assert.equal(hasIntent, false);
});

test('a non-initiating side keeps only the admitted generation through two missing scans', async () => {
  let rows = [autoPeerLocation()];
  let admitted = true;
  const expected = new Map();
  const forgotten = [];
  const node = {
    status: () => ({ routingId: 'a-local', localEndpoint: 'tcp://local:9000' }),
    peers: () =>
      admitted
        ? [
            {
              routingId: 'z-peer',
              lifecycleGeneration: 1n,
              endpoint: 'tcp://peer:9000',
              state: MeshPeerRuntimeState.Serving
            }
          ]
        : [],
    hasPeerRouteOrConnectionIntent: () => true,
    expectPeer: (target) => expected.set(target.nodeRoutingId, target),
    forgetPeer: (rid, generation) => {
      forgotten.push([rid, generation]);
      if (expected.get(rid)?.lifecycleGeneration === generation) expected.delete(rid);
    }
  };
  const capability = spotNodeAutoConnectCapability('mesh', { router: true }, node);
  assert.ok(capability);
  const reconciler = new ZLinkAutoConnectReconciler({
    local: capability.local,
    runtime: {},
    peerResolver: { listLivePeers: async () => rows },
    executor: capability.executor,
    errorSink: {}
  });

  await reconciler.tick();
  assert.equal(reconciler.activeTargets.length, 0, 'this side did not initiate the connection');
  rows = [];
  await reconciler.tick();
  await reconciler.tick();
  assert.equal(expected.size, 1, 'the connected generation remains expected while admitted');

  admitted = false;
  await reconciler.tick();
  assert.equal(expected.size, 0);
  assert.deepEqual(forgotten, [['z-peer', 1n]]);
});

test('Draining RouteMesh peers remain admitted while Retiring projects as Serving', () => {
  let state = MeshPeerRuntimeState.Serving;
  const peer = {
    routingId: 'peer',
    lifecycleGeneration: 1n,
    endpoint: 'tcp://peer:9000',
    state
  };
  const node = {
    status: () => ({ routingId: 'local', localEndpoint: 'tcp://local:9000' }),
    peers: () => [{ ...peer, state }]
  };
  const capability = spotNodeAutoConnectCapability(
    'mesh',
    { router: true, meshChannels: {} },
    node
  );
  assert.ok(capability);
  const target = {
    targetKey: 'peer\0generation-1\0tcp://peer:9000',
    nodeRid: 'peer',
    lifecycleGeneration: 1n,
    role: ZLinkLocationRole.Router,
    endpoint: 'tcp://peer:9000'
  };
  assert.equal(capability.executor.admissionSnapshot()(target), true);
  state = MeshPeerRuntimeState.Draining;
  assert.equal(capability.executor.admissionSnapshot()(target), true);
});

test('peer disconnect endpoint prevents a retry during Store failure', async () => {
  let peerDisconnected;
  let storeFails = false;
  let disconnected = false;
  let connectAttempts = 0;
  const node = {
    status: () => ({ routingId: 'local', localEndpoint: 'tcp://local:9000' }),
    peers: () => [],
    onPeerDisconnected: (handler) => {
      peerDisconnected = handler;
    },
    connectPeer: async () => 42n,
    removePeerConnection: () => {}
  };
  const capability = spotNodeAutoConnectCapability('mesh', { router: true }, node);
  assert.ok(capability);
  const executor = {
    connect: async (target) => {
      connectAttempts++;
      if (connectAttempts === 2) return false;
      return capability.executor.connect(target);
    },
    disconnect: (target) => capability.executor.disconnect(target),
    isDisconnected: () => disconnected,
    onDisconnected: (handler) => capability.executor.onDisconnected(handler)
  };
  const reconciler = new ZLinkAutoConnectReconciler({
    local: capability.local,
    runtime: {},
    peerResolver: {
      listLivePeers: async () => {
        if (storeFails) throw new Error('Store unavailable');
        return [autoPeerLocation()];
      }
    },
    executor,
    errorSink: {}
  });

  await reconciler.tick();
  peerDisconnected('z-peer', 'tcp://peer:9000', 1n);
  disconnected = true;
  await reconciler.tick();
  assert.equal(connectAttempts, 2, 'the disconnected endpoint has one normal retry attempt');
  storeFails = true;
  await reconciler.tick();
  assert.equal(
    connectAttempts,
    2,
    'Store failure recovery must skip the endpoint reported by the peer-disconnect callback'
  );
});

test('a new RID at the reused endpoint replaces the admitted old lifecycle immediately', async () => {
  const peer = {
    autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
    meshName: 'mesh',
    nodeRid: 'z-old',
    role: ZLinkLocationRole.Router,
    endpoint: 'tcp://peer:9000',
    weight: 100,
    draining: false,
    value: 1n,
    ownerId: 'owner',
    generation: 1n,
    updatedAt: new Date(1)
  };
  let rows = [peer];
  const disconnected = [];
  const connected = [];
  const reconciler = new ZLinkAutoConnectReconciler({
    local: {
      autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
      meshName: 'mesh',
      role: ZLinkLocationRole.Router,
      nodeRid: 'a-local',
      endpoint: 'tcp://local:9000'
    },
    runtime: {},
    peerResolver: { listLivePeers: async () => rows },
    executor: {
      connect: async (target) => {
        connected.push(target);
        return true;
      },
      disconnect: (target) => disconnected.push(target),
      admissionSnapshot: () => (target) => target.nodeRid === 'z-old',
      isDisconnected: () => false
    },
    errorSink: {}
  });
  await reconciler.tick();
  rows = [{ ...peer, nodeRid: 'z-new', generation: 2n }];
  await reconciler.tick();
  assert.equal(connected.length, 2);
  assert.equal(disconnected.length, 1);
  assert.equal(disconnected[0].nodeRid, 'z-old');
  assert.equal(reconciler.activeTargets[0].nodeRid, 'z-new');
});

test('Location owner observations exclude confirmed loss and preserve unverified or Store-failed peers', async () => {
  let rows = [locationDescriptor()];
  let lease = liveLease('owner', 1n);
  let storeFails = false;
  let storeTimeReached = false;
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => rows,
    readOwnerLease: async () => {
      if (storeFails) throw new Error('Store unavailable');
      return lease;
    },
    hasStoreTimeReached: () => storeTimeReached
  });

  await sources.observeLiveDescriptors('mesh', rows);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), true);
  let ownerChangeNotifications = 0;
  const unsubscribe = sources.onPlacementChanged('mesh', () => ownerChangeNotifications++);
  const ownerRead = sources.beginRead();
  sources.onOwnerLeaseRead('owner', ownerRead, liveLease('owner', 1n));
  assert.equal(
    ownerChangeNotifications,
    0,
    'valid-to-valid owner evidence does not rebuild candidates'
  );
  sources.onOwnerLeaseRead('owner', sources.beginRead(), {
    kind: 'found',
    token: { ownerId: 'owner', leaseGeneration: 1n },
    leaseExpiresAt: new Date(1_000),
    storeNow: new Date(2_000)
  });
  assert.equal(ownerChangeNotifications, 1, 'valid-to-expired is one candidate transition');
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), false);
  sources.onOwnerLeaseRead('owner', sources.beginRead(), liveLease('owner', 1n));
  assert.equal(ownerChangeNotifications, 2, 'expired-to-valid is one candidate transition');
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), true);
  unsubscribe();

  storeTimeReached = true;
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), false);
  storeTimeReached = false;
  lease = liveLease('owner', 1n);
  await sources.observeLiveDescriptors('mesh', rows);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), true);

  storeFails = true;
  await assert.rejects(sources.observeLiveDescriptors('mesh', rows), /Store unavailable/);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), true);
  storeFails = false;

  lease = { kind: 'missing', storeNow: new Date(2_000) };
  await sources.observeLiveDescriptors('mesh', rows);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), false);
  rows = [];
  await sources.observeLiveDescriptors('mesh', rows);
  assert.equal(
    sources.isTargetCandidateEligible('mesh', 'peer', 1n, true),
    false,
    'a later descriptor read and recovery defer do not revive a confirmed invalid lease'
  );
  for (const invalidLease of [
    liveLease('owner', 2n),
    {
      kind: 'found',
      token: { ownerId: 'owner', leaseGeneration: 1n },
      leaseExpiresAt: new Date(1_000),
      storeNow: new Date(2_000)
    }
  ]) {
    const invalidSources = new ZLinkRequestSourceResolver({
      listMeshNodes: async () => [locationDescriptor()],
      readOwnerLease: async () => invalidLease
    });
    await invalidSources.observeLiveDescriptors('mesh', [locationDescriptor()]);
    assert.equal(
      invalidSources.isTargetCandidateEligible('mesh', 'peer', 1n, true),
      false,
      'a mismatched or expired lease remains ineligible during recovery deferral'
    );
    invalidSources.dispose();
  }

  rows = [];
  let descriptorNotifications = 0;
  const stopDescriptorListener = sources.onPlacementChanged('mesh', () => {
    descriptorNotifications++;
    sources.isTargetCandidateEligible('mesh', 'peer', 1n);
  });
  await sources.observeLiveDescriptors('mesh', rows);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), false);
  assert.equal(
    sources.isTargetCandidateEligible('mesh', 'peer', 1n, true),
    false,
    'recovery deferral does not revive a confirmed invalid lease'
  );
  assert.ok(descriptorNotifications > 0);
  sources.pruneDisconnectedTargetCandidates('mesh', () => true);
  assert.equal(
    sources.isTargetCandidateEligible('mesh', 'peer', 1n),
    false,
    'an invalid candidate stays excluded while its exact lifecycle is connected'
  );
  sources.pruneDisconnectedTargetCandidates('mesh', () => false);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer', 1n), true);
  stopDescriptorListener();

  assert.equal(sources.isTargetCandidateEligible('mesh', 'manual-peer', 7n), true);
  sources.dispose();
});

function locationDescriptor(overrides = {}) {
  return {
    rid: 'peer',
    meshName: 'mesh',
    lifecycleGeneration: 1n,
    ownerId: 'owner',
    leaseGeneration: 1n,
    endpoint: 'tcp://peer:9000',
    state: 1,
    objectRole: 'server',
    placementWeight: 100,
    objectCapabilities: [],
    ...overrides
  };
}

function liveLease(ownerId, leaseGeneration) {
  return {
    kind: 'found',
    token: { ownerId, leaseGeneration },
    leaseExpiresAt: new Date(10_000),
    storeNow: new Date(2_000)
  };
}

function autoPeerLocation() {
  return {
    autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
    meshName: 'mesh',
    nodeRid: 'z-peer',
    role: ZLinkLocationRole.Router,
    endpoint: 'tcp://peer:9000',
    weight: 100,
    draining: false,
    value: 1n,
    ownerId: 'owner',
    generation: 1n,
    updatedAt: new Date(1)
  };
}

test('a confirmed owner lease loss excludes the admitted peer from selectChannel after a pending read', async () => {
  let nextLease;
  let deferNextRead = false;
  let resolveNextLease;
  let leaseReadStarted;
  const entered = new Promise((resolve) => {
    leaseReadStarted = resolve;
  });
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [locationDescriptor()],
    readOwnerLease: async () => {
      if (!deferNextRead) return nextLease ?? liveLease('owner', 1n);
      leaseReadStarted();
      return await new Promise((resolve) => {
        resolveNextLease = resolve;
      });
    }
  });
  const topology = new ServiceTopologyRegistry(
    descriptor('local', { objectRole: 'client', statefulCapabilities: [] })
  );
  assert.equal(
    topology.admit(
      descriptor('peer'),
      'peer-route',
      undefined,
      undefined,
      ServiceWireCommand.admit
    ),
    'admitted'
  );
  topology.setTargetCandidateEligibility((rid, generation) =>
    sources.isTargetCandidateEligible('mesh', rid, generation)
  );

  await sources.observeLiveDescriptors('mesh', [locationDescriptor()]);
  assert.equal(topology.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');

  nextLease = { kind: 'missing', storeNow: new Date(2_000) };
  deferNextRead = true;
  const refresh = sources.observeLiveDescriptors('mesh', [locationDescriptor()]);
  await entered;
  assert.equal(
    topology.selectChannel('work')?.descriptor.nodeRoutingId,
    'peer',
    'the existing valid lease remains selectable while its refresh is pending'
  );
  resolveNextLease(nextLease);
  await refresh;
  assert.equal(topology.selectChannel('work'), undefined);
  deferNextRead = false;
  nextLease = liveLease('owner', 1n);
  await sources.observeLiveDescriptors('mesh', [locationDescriptor()]);
  assert.equal(topology.selectChannel('work')?.descriptor.nodeRoutingId, 'peer');
  sources.dispose();
});

test('1000 unchanged owner reads do not rebuild target candidates; one eligibility change notifies once', async () => {
  const rows = Array.from({ length: 1_000 }, (_, index) =>
    locationDescriptor({ rid: `peer-${index}`, ownerId: `owner-${index}` })
  );
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => rows,
    readOwnerLease: async (ownerId) => liveLease(ownerId, 1n)
  });
  await sources.observeLiveDescriptors('mesh', rows);
  let notifications = 0;
  sources.onPlacementChanged('mesh', () => notifications++);

  for (let index = 0; index < rows.length; index++) {
    const ownerId = `owner-${index}`;
    sources.onOwnerLeaseRead(ownerId, sources.beginRead(), liveLease(ownerId, 1n));
  }
  assert.equal(notifications, 0);

  const changedOwnerId = 'owner-500';
  sources.onOwnerLeaseRead(changedOwnerId, sources.beginRead(), {
    kind: 'missing',
    storeNow: new Date(2_000)
  });
  assert.equal(notifications, 1);
  sources.onOwnerLeaseRead(changedOwnerId, sources.beginRead(), liveLease(changedOwnerId, 1n));
  assert.equal(notifications, 2);
  assert.equal(sources.isTargetCandidateEligible('mesh', 'peer-500', 1n), true);
  sources.dispose();
});

test('automatic connection intent lifetime follows MeshNode §7.1', async () => {
  const attempts = [];
  const { executor } = spotNodeAutoConnectCapability(
    'mesh',
    { router: true },
    {
      status: () => ({ routingId: 'local', localEndpoint: 'tcp://local:9000' }),
      peers: () => [],
      connectPeer: async () => 42n,
      removePeerConnection(id) {
        attempts.push(id);
        if (attempts.length === 1) throw new Error('disconnect failed');
      }
    }
  );
  const target = { ...autoPeerLocation(), targetKey: 'peer', lifecycleGeneration: 1n };
  await executor.connect(target);
  assert.throws(() => executor.disconnect(target), /disconnect failed/);
  executor.disconnect(target);
  assert.deepEqual(attempts, [42n, 42n]);
});

test('RouteMesh uses one admission snapshot per scan', async () => {
  let rows = Array.from({ length: 100 }, (_, i) => ({
    ...autoPeerLocation(),
    nodeRid: 'z-peer-' + i,
    endpoint: 'tcp://peer:' + (9000 + i)
  }));
  const peers = rows.map((row) => ({
    routingId: row.nodeRid,
    endpoint: row.endpoint,
    lifecycleGeneration: 1n,
    state: MeshPeerRuntimeState.Serving
  }));
  let reads = 0;
  const { local, executor } = spotNodeAutoConnectCapability(
    'mesh',
    { router: true },
    {
      status: () => ({ routingId: 'a-local', localEndpoint: 'tcp://local:9000' }),
      peers: () => {
        reads++;
        return peers;
      },
      hasPeerRouteOrConnectionIntent: () => true
    }
  );
  const reconciler = new ZLinkAutoConnectReconciler({
    local,
    runtime: {},
    peerResolver: { listLivePeers: async () => rows },
    executor,
    errorSink: {}
  });
  await reconciler.tick();
  rows = [];
  for (let i = 0; i < 3; i++) {
    reads = 0;
    await reconciler.tick();
    assert.equal(reads, 1);
  }
});

test('weighted target plans follow Location runtime §4.1 and §10', async (t) => {
  const sources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => liveLease('owner', 1n)
  });
  let defer = false;
  const registry = selectedPeerRegistry(sources);
  registry.setTargetCandidateEligibility((rid, generation) =>
    sources.isTargetCandidateEligible('mesh', rid, generation, defer)
  );
  assert.ok(registry.selectChannel('work'));
  const {
    SmoothWeightedSelection
  } = require('../../packages/framework/dist/runtime/foundation/service-weighted-selection');
  const rebuild = t.mock.method(SmoothWeightedSelection.prototype, 'rebuild');
  const expectBuilds = (count) => {
    const plans = new Map();
    for (const call of rebuild.mock.calls) plans.set(call.this, (plans.get(call.this) ?? 0) + 1);
    if (count === 0) assert.equal(plans.size, 0);
    else assert.ok(plans.size > 0);
    for (const builds of plans.values()) assert.equal(builds, count);
  };
  sources.onPlacementChanged('mesh', () => registry.refreshTargetCandidates());
  async function scan(rows) {
    await sources.observeLiveDescriptors('mesh', rows);
    registry.replaceDiscoveredNotRequired([]);
    registry.refreshTargetCandidates();
  }
  for (let i = 0; i < 10; i++) await scan([locationDescriptor()]);
  expectBuilds(0);
  await scan([]);
  assert.equal(registry.selectChannel('work'), undefined);
  expectBuilds(1);
  defer = true;
  await scan([]);
  assert.ok(registry.selectChannel('work'));
  expectBuilds(2);
  defer = false;
  await scan([]);
  assert.equal(registry.selectChannel('work'), undefined);
  await scan([]);
  expectBuilds(3);
  await scan([locationDescriptor()]);
  assert.ok(registry.selectChannel('work'));
  expectBuilds(4);
  sources.dispose();
});
