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
      isAdmitted: () => admitted,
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
      isAdmitted: () => admitted,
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
  assert.equal(capability.executor.isAdmitted(target), true);
  state = MeshPeerRuntimeState.Draining;
  assert.equal(capability.executor.isAdmitted(target), true);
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

test('same endpoint replacement removes the admitted old peer immediately', async () => {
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
      isAdmitted: (target) => target.nodeRid === 'z-old',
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
  assert.equal(ownerChangeNotifications, 1);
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
  assert.equal(
    sources.isTargetCandidateEligible('mesh', 'peer', 1n, true),
    false,
    'confirmed lease loss remains ineligible during the recovery defer window'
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
    true,
    'a descriptor omitted from a recovery scan may be deferred'
  );
  assert.ok(descriptorNotifications > 0);
  sources.forgetTargetCandidate('mesh', 'peer', 1n, 'tcp://peer:9000');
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
