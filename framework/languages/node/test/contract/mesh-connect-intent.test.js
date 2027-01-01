const assert = require('node:assert/strict');
const test = require('node:test');
const {
  MeshPeerRuntimeState,
  ZLinkLocationRole,
  ZLinkRouteMeshRuntimeCoordinator,
  ZLinkRuntimeAdmissionGate
} = require('../../packages/framework/dist/internal');
const {
  ZLinkNodeRawMeshBackend
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  spotNodeAutoConnectCapability
} = require('../../packages/framework/dist/runtime/spots/spot-node-autoconnect');
const {
  ZLinkAutoConnectReconciler
} = require('../../packages/framework/dist/runtime/locations/auto-connect-reconciler');
const {
  ZLinkLocationAutoConnectType,
  ZLinkLocationWriteStatus
} = require('../../packages/framework/dist/runtime/locations/internal-location-contracts');
const {
  M6aServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');

function fixture(objectRole) {
  const calls = [];
  const router = {
    setRoutingId() {},
    setReceiveFlowState() {},
    setReadableHandler() {},
    bind() {},
    close() {},
    localEndpoint: () => 'inproc://connect-intent-local',
    routesSnapshot: () => [],
    connect(endpoint) {
      calls.push(['connect', endpoint]);
    },
    connectToRoutingId(rid, endpoint) {
      calls.push(['connect', endpoint, rid]);
    },
    disconnect(endpoint) {
      calls.push(['disconnect', endpoint]);
    }
  };
  const node = new ZLinkNodeRawMeshBackend(
    'mesh',
    'local',
    {
      createHost: () => ({ createRouter: () => router, shutdown() {}, close() {} })
    },
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration())
  );
  node.setBind('inproc://connect-intent-local');
  if (objectRole !== undefined) {
    node.configureObjectPlacement({
      role: objectRole,
      placementWeight: 0,
      activeCapacityLimit: 1,
      pendingCapacityLimit: 1,
      statefulCapabilities: [], spotTypes: []
    });
  }
  node.start();
  return { node, calls };
}

test('disconnected peer retains its last known endpoint and channel count', async () => {
  const { node } = fixture();
  try {
    const intent = await node.connectPeer({ endpoint: 'inproc://configured', expectedRid: 'peer' });
    const topology = node.runtime.topology;
    const descriptor = {
      ...topology.localDescriptor(),
      nodeRoutingId: 'peer',
      advertisedEndpoint: 'inproc://advertised',
      channels: [{ name: 'orders', weight: 1 }]
    };
    assert.equal(topology.admit(descriptor, 'route:peer', undefined, undefined, M6aServiceWireCommand.admit), 'admitted');
    assert.equal(topology.disconnect('peer', 'route:peer'), true);
    const peer = node.peers().find((row) => row.connectionIntentId === intent);
    assert.equal(peer?.endpoint, descriptor.advertisedEndpoint);
    assert.equal(peer?.channelCount, descriptor.channels.length);
  } finally {
    await node.close();
  }
});

for (const expectedRid of [undefined, 'peer']) {
  test(`repeated mesh configuration retains one connect intent (${expectedRid ?? 'endpoint'})`, async () => {
    const { node, calls } = fixture();
    try {
      const options = { endpoint: 'inproc://peer', expectedRid };
      const intent = await node.connectPeer(options);
      assert.equal(await node.connectPeer(options), intent);
      assert.equal(calls.filter(([kind]) => kind === 'connect').length, 1);
      node.removePeerConnection(intent);
      assert.notEqual(await node.connectPeer(options), intent);
      assert.equal(calls.filter(([kind]) => kind === 'connect').length, 2);
    } finally {
      await node.close();
    }
  });
}

for (const replacement of [
  { expectedRid: 'replacement', expectedSecurityIdentity: 'a' },
  { expectedRid: 'peer', expectedSecurityIdentity: 'b' },
  { expectedRid: 'peer', expectedSecurityIdentity: 'a', expectedLifecycleGeneration: 19n },
  { expectedSecurityIdentity: 'a' }
]) {
  test(`mesh expectation changes retire the endpoint before reconnect (${String(replacement.expectedRid)}, ${replacement.expectedSecurityIdentity}, ${String(replacement.expectedLifecycleGeneration)})`, async () => {
    const { node, calls } = fixture();
    try {
      const endpoint = 'inproc://peer';
      const first = await node.connectPeer({
        endpoint,
        expectedRid: 'peer',
        expectedSecurityIdentity: 'a'
      });
      const second = await node.connectPeer({ endpoint, ...replacement });
      assert.notEqual(first, second);
      assert.deepEqual(calls, [
        ['connect', endpoint, 'peer'],
        ['disconnect', endpoint],
        replacement.expectedRid === undefined
          ? ['connect', endpoint]
          : ['connect', endpoint, replacement.expectedRid]
      ]);
      node.removePeerConnection(first);
      assert.equal(calls.length, 3, 'a retired handle cannot disconnect the replacement');
    } finally {
      await node.close();
    }
  });
}

test('removing an old intent unregisters its endpoint and preserves the replacement expectation', async () => {
  const { node, calls } = fixture();
  const endpoint = 'inproc://peer';
  try {
    const first = await node.connectPeer({
      endpoint,
      expectedRid: 'peer',
      expectedLifecycleGeneration: 1n
    });
    node.expectPeer({ endpoint, nodeRoutingId: 'peer', lifecycleGeneration: 2n });
    node.removePeerConnection(first);

    assert.deepEqual(calls, [
      ['connect', endpoint, 'peer'],
      ['disconnect', endpoint]
    ]);
    assert.equal(node.observePeerRoute('peer').expectation.lifecycleGeneration, 2n);
  } finally {
    await node.close();
  }
});

test('retiring an automatic intent leaves the admitted replacement at the same endpoint', async () => {
  const bind = 'tcp://127.0.0.1:5001';
  const target = {
    targetKey: 'shared:1',
    nodeRid: 'shared',
    lifecycleGeneration: 1n,
    endpoint: 'tcp://127.0.0.1:5002',
    role: ZLinkLocationRole.Router
  };
  const removedIntents = [];
  const disconnectedLifecycles = [];
  const { executor } = spotNodeAutoConnectCapability(
    'mesh',
    { router: { bind } },
    {
      status: () => ({ routingId: 'game', localEndpoint: bind }),
      connectPeer: async () => 1n,
      removePeerConnection: (id) => removedIntents.push(id),
      peers: () => [
        {
          routingId: target.nodeRid,
          endpoint: target.endpoint,
          lifecycleGeneration: 2n
        }
      ],
      disconnectPeer: (_rid, lifecycle) => disconnectedLifecycles.push(lifecycle)
    }
  );

  assert.equal(await executor.connect(target), true);
  executor.disconnect(target);

  assert.deepEqual(removedIntents, [1n]);
  assert.deepEqual(disconnectedLifecycles, []);
});

test('route manual configuration uses one connect per normalized endpoint', async () => {
  const calls = [];
  const router = {
    setChannelName() {},
    setRoutingId() {},
    dispose() {},
    connect(endpoint) {
      calls.push(endpoint);
    }
  };
  const registry = new ZLinkChannelSocketRegistry(
    {
      routeChannelOptions: new Map([
        [
          'route',
          { routerChannelId: 'route', manualConnections: ['inproc://peer', 'inproc://peer'] }
        ]
      ])
    },
    { createRouterSocket: () => router },
    {}
  );
  try {
    assert.equal(registry.routeMeshSocket('route'), router);
    assert.equal(registry.routeMeshSocket('route'), router);
    assert.deepEqual(calls, ['inproc://peer']);
  } finally {
    await registry.dispose();
  }
});

test('RouteMesh traversal preserves peer positions when routing IDs collate equally', async () => {
  const { node } = fixture();
  const composed = '\u00e9';
  const decomposed = 'e\u0301';
  try {
    assert.equal(composed.localeCompare(decomposed), 0);
    const first = await node.connectPeer({ endpoint: 'inproc://peer-first', expectedRid: composed });
    await node.connectPeer({ endpoint: 'inproc://peer-second', expectedRid: decomposed });
    await node.connectPeer({ endpoint: 'inproc://peer-third', expectedRid: composed });
    const previous = node.peers().map(({ routingId }) => ({ nodeRid: routingId }));
    assert.deepEqual(previous.map(({ nodeRid }) => nodeRid), [composed, decomposed, composed]);

    const current = [];
    const visit = (index, nodeRid) => {
      current[index] = nodeRid;
      return true;
    };
    assert.equal(node.visitRouteMeshPeers(previous, visit), 3);
    assert.deepEqual(current, [composed, decomposed, composed]);
    node.removePeerConnection(first);
    assert.equal(node.visitRouteMeshPeers(previous, visit), 2);
    assert.deepEqual(current.slice(0, 2), [decomposed, composed]);
  } finally {
    await node.close();
  }
});

const composedRid = '\u00e9';
const decomposedRid = 'e\u0301';
const notRequiredRid = 'e\u034f\u0301';

async function withMixedRouteMesh(random, check) {
  const { node } = fixture('client');
  const { topology } = node.runtime;
  const local = topology.localDescriptor();
  const admit = (rid, role = 'server') => {
    const descriptor = {
      ...local,
      nodeRoutingId: rid,
      advertisedEndpoint: `inproc://route-${rid}`,
      objectRole: role,
      channels: role === 'server' ? [{ name: 'orders', weight: 1 }] : []
    };
    assert.equal(
      topology.admit(descriptor, `route:${rid}`, undefined, undefined, M6aServiceWireCommand.admit),
      role === 'server' ? 'admitted' : 'notRequired'
    );
  };
  const connect = (rid, endpoint) =>
    node.connectPeer({ expectedRid: rid, endpoint: `inproc://${endpoint}` });
  let offlineIntent;
  let duplicateIntent;
  const actions = [
    () => admit(composedRid),
    () => admit(decomposedRid),
    () => admit('omega'),
    () => admit(notRequiredRid, 'client'),
    () => connect(composedRid, 'duplicate-a'),
    async () => {
      duplicateIntent = await connect(composedRid, 'duplicate-b');
    },
    () => connect(decomposedRid, 'duplicate-c'),
    async () => {
      offlineIntent = await connect('offline', 'offline');
    }
  ];
  const order = actions.map((_, index) => index);
  try {
    for (let index = order.length - 1; index > 0; index--) {
      const other = Math.floor(random() * (index + 1));
      [order[index], order[other]] = [order[other], order[index]];
    }
    for (const index of order) await actions[index]();

    assert.equal(composedRid.localeCompare(decomposedRid), 0);
    assert.equal(composedRid.localeCompare(notRequiredRid), 0);
    const rows = node.peers();
    assert.deepEqual(
      rows.filter((row) => row.routingId === composedRid).map((row) => row.state),
      [MeshPeerRuntimeState.Serving, 0]
    );
    assert.equal(
      rows.find((row) => row.routingId === notRequiredRid)?.state,
      MeshPeerRuntimeState.NotRequired
    );
    assert.equal(
      rows.find((row) => row.routingId === 'offline')?.state,
      MeshPeerRuntimeState.Connecting
    );
    check(node, `initial order ${order}`);

    admit('alpha');
    check(node, `after adding alpha, order ${order}`);

    node.removePeerConnection(offlineIntent);
    check(node, `after removing offline, order ${order}`);

    assert.equal(topology.disconnect(composedRid, `route:${composedRid}`), true);
    assert.deepEqual(
      node.peers().filter((row) => row.routingId === composedRid).map((row) => row.state),
      [0, 0]
    );
    check(node, `after disconnecting the composed RID, order ${order}`);

    admit(composedRid);
    check(node, `after reconnecting the composed RID, order ${order}`);

    node.removePeerConnection(duplicateIntent);
    check(node, `after removing one of two same-RID intents, order ${order}`);
    return order.join(',');
  } finally {
    await node.close();
  }
}

function seededRandom() {
  let seed = 4590;
  return () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed / 2 ** 32;
  };
}

test('RouteMesh traversal matches peers() positions across mixed backend topologies', async () => {
  const random = seededRandom();
  const orders = new Set();
  for (let trial = 0; trial < 24; trial++) {
    orders.add(await withMixedRouteMesh(random, (node, stage) => {
      const expected = node.peers();
      const previous = expected.map((peer) => ({ nodeRid: String(peer.routingId) }));
      const visited = new Set();
      const count = node.visitRouteMeshPeers(previous, (index, rid, state) => {
        assert.equal(visited.has(index), false, `${stage}: duplicate position ${index}`);
        assert.deepEqual(
          [rid, state],
          [previous[index]?.nodeRid, expected[index]?.state],
          `${stage}: wrong peer at position ${index}`
        );
        visited.add(index);
        return true;
      });
      assert.equal(count, expected.length, stage);
      assert.equal(visited.size, expected.length, stage);
    }));
  }
  assert.equal(orders.size, 24);
});

test('RouteMesh producer hints detect exactly the changes since the previous peer rows', async () => {
  const random = seededRandom();
  for (let trial = 0; trial < 24; trial++) {
    let previous;
    await withMixedRouteMesh(random, (node, stage) => {
      const current = node.peers().map((peer) => ({
        nodeRid: String(peer.routingId), state: peer.state
      }));
      for (const prior of [current, previous].filter(Boolean)) {
        let changedAtHint = prior.length !== current.length;
        let visits = 0;
        const count = node.visitRouteMeshPeers(prior, (index, rid, state) => {
          visits++;
          if (index < 0 || prior[index].nodeRid !== rid || prior[index].state !== state) {
            changedAtHint = true;
          }
          return true;
        });
        assert.equal(count, current.length, stage);
        assert.equal(visits, current.length, stage);
        assert.equal(changedAtHint, !require('node:util').isDeepStrictEqual(prior, current),
          `${stage}: hint must report exactly the public peer changes`);
      }
      previous = current;
    });
  }
});

test('RouteMesh collation-equivalent hint positions do not duplicate sequence', async () => {
  let runtime;
  let previous;
  await withMixedRouteMesh(seededRandom(), (node, stage) => {
    if (runtime === undefined) {
      runtime = new ZLinkRouteMeshRuntimeCoordinator({
        meshNames: ['mesh'],
        meshOptions: new Map([['mesh', { meshChannels: { orders: { client: true } } }]]),
        meshNode: () => node,
        admission: new ZLinkRuntimeAdmissionGate(),
        publishRetiring: async () => {},
        rollbackRetiring: async () => {},
        publishDraining: async () => {},
        publishHostDraining: async () => {},
        drainResources: async () => {},
        cleanupHostResources: async () => {},
        forceStopResources: async () => {}
      });
      runtime.markServing();
    }
    const snapshot = runtime.snapshot('mesh');
    assert.equal(snapshot.sequence, (previous?.sequence ?? 0n) + 1n, stage);
    for (let query = 0; query < 5; query++) {
      const repeated = runtime.snapshot('mesh');
      assert.equal(repeated.sequence, snapshot.sequence, stage);
      assert.strictEqual(repeated, snapshot, stage);
    }
    previous = snapshot;
  });
});

const { ZLinkPeerState, ZLinkTopologyReason, ZLinkTopologyState } = require('../../packages/framework/dist');

function monitoringRuntime(node) {
  return new ZLinkRouteMeshRuntimeCoordinator({
    meshNames: ['mesh'],
    meshOptions: new Map([['mesh', { meshChannels: { orders: { client: true } } }]]),
    meshNode: () => node,
    admission: new ZLinkRuntimeAdmissionGate(),
    publishRetiring: async () => {},
    rollbackRetiring: async () => {},
    publishDraining: async () => {},
    publishHostDraining: async () => {},
    drainResources: async () => {},
    cleanupHostResources: async () => {},
    forceStopResources: async () => {}
  });
}

test('RouteMesh draining peer remains not required between clients', async () => {
  const { node } = fixture('client');
  try {
    const { topology } = node.runtime;
    const descriptor = {
      ...topology.localDescriptor(),
      nodeRoutingId: 'other-client',
      advertisedEndpoint: 'inproc://other-client',
      state: 'draining',
      channels: []
    };
    assert.equal(topology.admit(descriptor, 'route:client', undefined, undefined,
      M6aServiceWireCommand.admit), 'notRequired');
    const runtime = monitoringRuntime(node);
    runtime.markServing();
    const status = runtime.snapshot('mesh');
    assert.equal(status.peers[0].state, ZLinkPeerState.NotRequired);
    assert.equal(status.peers[0].unavailableReason, undefined);
    assert.equal(status.isReady, true);
  } finally {
    await node.close();
  }
});

for (const state of ['retiring', 'draining']) {
  for (const route of ['ready', 'connecting', 'disconnected']) {
    test(`RouteMesh draining peer ${state} on ${route} route`, { timeout: 5000 }, async () => {
      const { node } = fixture();
      try {
        await node.connectPeer({ endpoint: 'inproc://configured', expectedRid: 'peer' });
        const { topology } = node.runtime;
        const descriptor = {
          ...topology.localDescriptor(),
          nodeRoutingId: 'peer',
          advertisedEndpoint: 'inproc://advertised'
        };
        const admit = (value, command) =>
          topology.admit(value, 'route:peer', undefined, undefined, command);
        assert.equal(admit(descriptor, M6aServiceWireCommand.admit), 'admitted');
        node.runtime.isPeerRouteReady = () => route === 'ready';
        const runtime = monitoringRuntime(node);
        runtime.markServing();
        const before = runtime.snapshot('mesh');
        assert.equal(admit({
          ...descriptor,
          state,
          descriptorRevision: descriptor.descriptorRevision + 1n
        }, M6aServiceWireCommand.update), 'admitted');
        if (route === 'disconnected') assert.equal(topology.disconnect('peer', 'route:peer'), true);
        const after = runtime.snapshot('mesh');
        const peer = after.peers[0];
        assert.equal(peer.state, ZLinkPeerState.Draining);
        assert.equal(peer.unavailableReason, ZLinkTopologyReason.Draining);
        assert.equal(after.readyPeerCount, 0);
        assert.equal(after.state, ZLinkTopologyState.Ready);
        assert.equal(after.isReady, true);
        assert.equal(after.sequence, before.sequence + 1n);
        assert.strictEqual(runtime.snapshot('mesh'), after);
        const fresh = monitoringRuntime(node);
        fresh.markServing();
        assert.deepEqual(fresh.snapshot('mesh').peers, after.peers);
        if (route === 'disconnected') {
          assert.equal(admit({
            ...descriptor,
            lifecycleGeneration: descriptor.lifecycleGeneration + 1n
          }, M6aServiceWireCommand.admit), 'admitted');
          assert.equal(topology.disconnect('peer', 'route:peer'), true);
          const replacement = runtime.snapshot('mesh');
          assert.equal(replacement.peers[0].state, ZLinkPeerState.NotConnected);
          assert.equal(replacement.state, ZLinkTopologyState.Degraded);
          assert.equal(replacement.isReady, false);
        }
      } finally {
        await node.close();
      }
    });
  }
}

test('RouteMesh draining peer announced in Location before any connection', async () => {
  const { node } = fixture();
  try {
    const endpoint = 'inproc://location';
    const runtime = monitoringRuntime(node);
    runtime.markServing();
    const publish = (hostDraining) =>
      node.expectPeer({ nodeRoutingId: 'peer', endpoint, lifecycleGeneration: 1n, hostDraining });
    publish(true);
    await node.connectPeer({ endpoint, expectedRid: 'peer' });
    const announced = runtime.snapshot('mesh');
    assert.equal(announced.peers[0].state, ZLinkPeerState.Draining,
      'a connection attempt keeps the announcement');
    assert.equal(announced.peers[0].unavailableReason, ZLinkTopologyReason.Draining);
    assert.equal(announced.readyPeerCount, 0);
    assert.equal(announced.state, ZLinkTopologyState.Ready);
    assert.equal(announced.isReady, true);
    publish(false);
    const serving = runtime.snapshot('mesh');
    assert.equal(serving.peers[0].state, ZLinkPeerState.Connecting);
    assert.equal(serving.isReady, false);
    assert.equal(serving.sequence, announced.sequence + 1n);
  } finally {
    await node.close();
  }
});

test('RouteMesh draining peer announcement ends with its lifecycle generation', async () => {
  const { node } = fixture();
  try {
    const endpoint = 'inproc://location';
    await node.connectPeer({ endpoint, expectedRid: 'peer' });
    const { topology } = node.runtime;
    const publish = (lifecycleGeneration, hostDraining) =>
      node.expectPeer({ nodeRoutingId: 'peer', endpoint, lifecycleGeneration, hostDraining });
    const admit = (lifecycleGeneration, state) =>
      topology.admit({
        ...topology.localDescriptor(),
        nodeRoutingId: 'peer',
        advertisedEndpoint: endpoint,
        lifecycleGeneration,
        state
      }, 'route:peer', undefined, undefined, M6aServiceWireCommand.admit);
    node.runtime.isPeerRouteReady = () => true;
    const runtime = monitoringRuntime(node);
    runtime.markServing();
    const expectState = (state, message) => {
      const status = runtime.snapshot('mesh');
      assert.equal(status.peers[0].state, state, message);
      assert.equal(status.readyPeerCount, state === ZLinkPeerState.Ready ? 1 : 0, message);
      assert.equal(status.isReady, state !== ZLinkPeerState.NotConnected, message);
    };

    publish(1n, false);
    assert.equal(admit(1n, 'serving'), 'admitted');
    expectState(ZLinkPeerState.Ready, 'connected and serving');
    publish(1n, true);
    expectState(ZLinkPeerState.Draining, 'Location announces a connected peer');
    publish(1n, false);
    expectState(ZLinkPeerState.Ready, 'Location withdraws the announcement');

    assert.equal(topology.disconnect('peer', 'route:peer'), true);
    assert.equal(admit(1n, 'retiring'), 'admitted');
    assert.equal(topology.disconnect('peer', 'route:peer'), true);
    expectState(ZLinkPeerState.Draining, 'the wire announcement outlives the connection');
    publish(2n, false);
    expectState(ZLinkPeerState.NotConnected, 'a new generation drops the wire announcement');
    publish(2n, true);
    expectState(ZLinkPeerState.Draining, 'the new generation announces');
    publish(3n, false);
    expectState(ZLinkPeerState.NotConnected, 'a new generation drops the Location announcement');
    publish(3n, true);
    node.forgetPeer('peer', 3n);
    expectState(ZLinkPeerState.NotConnected, 'a peer absent from Location drops the announcement');

    publish(3n, true);
    assert.equal(admit(4n, 'serving'), 'admitted');
    expectState(ZLinkPeerState.Ready, 'a newer connected generation ignores the old announcement');
  } finally {
    await node.close();
  }
});

test('RouteMesh required peer in Location appears once whichever side connects', async () => {
  const { node } = fixture();
  try {
    const endpoint = 'inproc://location';
    const { topology } = node.runtime;
    node.runtime.isPeerRouteReady = () => true;
    const runtime = monitoringRuntime(node);
    runtime.markServing();
    let previous = runtime.snapshot('mesh');
    const expectPeers = (peers, isReady, message) => {
      const status = runtime.snapshot('mesh');
      assert.deepEqual(status.peers.map((peer) => peer.state), peers, message);
      assert.equal(status.isReady, isReady, message);
      assert.equal(status.state,
        isReady ? ZLinkTopologyState.Ready : ZLinkTopologyState.Degraded, message);
      assert.equal(status.sequence, previous.sequence + 1n, message);
      assert.strictEqual(runtime.snapshot('mesh'), status, message);
      previous = status;
    };
    const publish = (hostDraining) =>
      node.expectPeer({ nodeRoutingId: 'peer', endpoint, lifecycleGeneration: 1n, hostDraining });
    const descriptor = {
      ...topology.localDescriptor(),
      nodeRoutingId: 'peer',
      advertisedEndpoint: endpoint,
      lifecycleGeneration: 1n
    };

    publish(false);
    expectPeers([ZLinkPeerState.NotConnected], false, 'Location lists a peer that has to connect');
    assert.deepEqual(node.peers(), [], 'the connection view does not change');
    publish(true);
    expectPeers([ZLinkPeerState.Draining], true, 'the unconnected peer drains');
    publish(false);
    expectPeers([ZLinkPeerState.NotConnected], false, 'the unconnected peer serves again');
    const intent = await node.connectPeer({ endpoint, expectedRid: 'peer' });
    expectPeers([ZLinkPeerState.Connecting], false, 'an intent replaces the Location row');
    assert.equal(topology.admit(descriptor, 'route:peer', undefined, undefined,
      M6aServiceWireCommand.admit), 'admitted');
    expectPeers([ZLinkPeerState.Ready], true, 'an admission replaces both');
    node.removePeerConnection(intent);
    publish(false);
    previous = runtime.snapshot('mesh');
    assert.deepEqual(previous.peers.map((peer) => peer.state), [ZLinkPeerState.Ready]);
    assert.equal(previous.isReady, true);
    assert.equal(topology.disconnect('peer', 'route:peer'), true);
    expectPeers([ZLinkPeerState.NotConnected], false, 'only Location remains');
    node.forgetPeer('peer', 1n);
    expectPeers([], true, 'Location no longer lists the peer');
  } finally {
    await node.close();
  }
});

test('RouteMesh required peer rows keep not required peers and their order', async () => {
  const { node } = fixture('client');
  try {
    const { topology } = node.runtime;
    const publish = (rid) => node.expectPeer({
      nodeRoutingId: rid, endpoint: `inproc://${rid}`, lifecycleGeneration: 1n
    });
    const admit = (rid) => assert.equal(topology.admit({
      ...topology.localDescriptor(),
      nodeRoutingId: rid,
      advertisedEndpoint: `inproc://${rid}`,
      objectRole: 'server'
    }, `route:${rid}`, undefined, undefined, M6aServiceWireCommand.admit), 'admitted');
    const runtime = monitoringRuntime(node);
    runtime.markServing();
    const overlap = () => node.connectPeer({
      endpoint: 'inproc://second', expectedRid: composedRid
    });
    const steps = [
      () => publish(notRequiredRid),
      () => node.replaceDiscoveredNotRequiredPeers([{
        nodeRoutingId: notRequiredRid, lifecycleGeneration: 1n, descriptorRevision: 1n,
        endpoint: `inproc://${notRequiredRid}`
      }]),
      () => publish('omega'),
      () => publish(decomposedRid),
      () => publish(composedRid),
      () => admit(composedRid),
      () => publish('alpha'),
      overlap,
      () => node.connectPeer({ endpoint: 'inproc://beta', expectedRid: 'beta' }),
      () => topology.disconnect(composedRid, `route:${composedRid}`),
      () => publish('a')
    ];
    let previous = runtime.snapshot('mesh');
    for (const [index, step] of steps.entries()) {
      await step();
      const status = runtime.snapshot('mesh');
      const change = step === overlap ? 0n : 1n;
      assert.equal(status.sequence, previous.sequence + change, `step ${index}`);
      assert.strictEqual(runtime.snapshot('mesh'), status, `step ${index}`);
      const rids = status.peers.map((peer) => peer.nodeRid);
      assert.equal(new Set(rids).size, rids.length, `step ${index}: ${rids}`);
      previous = status;
    }
    const states = Object.fromEntries(previous.peers.map((peer) => [peer.nodeRid, peer.state]));
    assert.deepEqual(states, {
      a: ZLinkPeerState.NotConnected,
      alpha: ZLinkPeerState.NotConnected,
      beta: ZLinkPeerState.Connecting,
      [composedRid]: ZLinkPeerState.NotConnected,
      [decomposedRid]: ZLinkPeerState.NotConnected,
      [notRequiredRid]: ZLinkPeerState.NotRequired,
      omega: ZLinkPeerState.NotConnected
    });
  } finally {
    await node.close();
  }
});

test('RouteMesh peer list follows live discovery descriptors independently of §10 recovery grace', async () => {
  const { node } = fixture('client');
  try {
    const { topology } = node.runtime;
    const capability = spotNodeAutoConnectCapability(
      'mesh',
      { objectRole: 'client', router: { bind: 'inproc://connect-intent-local' } },
      node
    );
    let nowMs = 1_000;
    let failReads = false;
    let livePeers = [];
    const reconciler = new ZLinkAutoConnectReconciler({
      local: capability.local,
      runtime: {
        async writePeer() {
          return { status: ZLinkLocationWriteStatus.Applied, revision: 1n };
        },
        async removePeer() {
          return { status: ZLinkLocationWriteStatus.Applied, revision: 1n };
        }
      },
      peerResolver: {
        async listLivePeers() {
          if (failReads) throw new Error('store unavailable');
          return livePeers;
        }
      },
      executor: capability.executor,
      options: { ownerLeaseTtlMs: 10_000 },
      monotonicNowMs: () => nowMs,
      errorSink: { report() {} }
    });
    const peerRow = (rid, objectRole) => ({
      autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
      meshName: 'mesh',
      nodeRid: rid,
      role: ZLinkLocationRole.Router,
      endpoint: `inproc://${rid}`,
      weight: 100,
      draining: false,
      value: 1n,
      ownerId: `owner-${rid}`,
      generation: 1n,
      updatedAt: new Date(nowMs),
      metadata: {
        objectRole,
        hasRouteMeshServerChannel: 'false',
        descriptorRevision: '1',
        securityIdentity: 'default',
        hostDraining: 'false'
      }
    });

    const runtime = monitoringRuntime(node);
    runtime.markServing();

    // 1. Live server peer + live not_required client peer both appear in monitoring list.
    livePeers = [peerRow('server-a', 'server'), peerRow('client-nr', 'client')];
    await reconciler.tick();
    assert.equal(
      topology.admit(
        {
          ...topology.localDescriptor(),
          nodeRoutingId: 'server-a',
          advertisedEndpoint: 'inproc://server-a',
          objectRole: 'server'
        },
        'route:server-a',
        undefined,
        undefined,
        M6aServiceWireCommand.admit
      ),
      'admitted'
    );
    const initial = runtime.snapshot('mesh');
    assert.deepEqual(
      Object.fromEntries(initial.peers.map((peer) => [peer.nodeRid, peer.state])),
      { 'client-nr': ZLinkPeerState.NotRequired, 'server-a': ZLinkPeerState.Ready }
    );
    assert.equal(initial.isReady, true);

    // 2. Unchanged live peer set does not wake status observers.
    await reconciler.tick();
    assert.strictEqual(runtime.snapshot('mesh'), initial);

    // 3. Both descriptors expire: not_required peer leaves immediately; admitted peer stays
    //    while connected, then leaves immediately on disconnect without another Store read.
    livePeers = [];
    await reconciler.tick();
    const afterExpiry = runtime.snapshot('mesh');
    assert.deepEqual(
      Object.fromEntries(afterExpiry.peers.map((peer) => [peer.nodeRid, peer.state])),
      { 'server-a': ZLinkPeerState.Ready }
    );
    failReads = true;
    assert.equal(topology.disconnect('server-a', 'route:server-a'), true);
    const afterDisconnect = runtime.snapshot('mesh');
    assert.deepEqual(afterDisconnect.peers, []);
    assert.equal(afterDisconnect.isReady, true);

    // 4. Store failure preserves unadmitted peer; first successful read after recovery removes
    //    an expired unadmitted peer immediately without waiting for §10 recovery grace.
    failReads = false;
    livePeers = [peerRow('server-b', 'server')];
    await reconciler.tick();
    const connecting = runtime.snapshot('mesh');
    assert.deepEqual(
      Object.fromEntries(connecting.peers.map((peer) => [peer.nodeRid, peer.state])),
      { 'server-b': ZLinkPeerState.Connecting }
    );
    assert.equal(connecting.isReady, false);

    failReads = true;
    await reconciler.tick();
    assert.equal(reconciler.storeFailed, true);
    const duringFailure = runtime.snapshot('mesh');
    assert.deepEqual(
      Object.fromEntries(duringFailure.peers.map((peer) => [peer.nodeRid, peer.state])),
      { 'server-b': ZLinkPeerState.Connecting }
    );

    // Recover Store with server-b expired; nowMs is well within the 10s §10 grace window.
    // Subscribe before recovery so we verify Store-expiry-only change pushes ONE notification
    // immediately without waiting for any transport event, while unchanged reads push nothing.
    const observed = [];
    const subscription = runtime.observe('mesh');
    const iterator = subscription[Symbol.asyncIterator]();
    const firstObserved = await iterator.next();
    observed.push(firstObserved.value.status);
    assert.equal(firstObserved.value.status.state, ZLinkTopologyState.Degraded);

    failReads = false;
    livePeers = [];
    nowMs += 100;
    await reconciler.tick();
    assert.equal(reconciler.shouldDeferMissingTarget(), true);
    const notified = await iterator.next();
    observed.push(notified.value.status);
    assert.deepEqual(notified.value.status.peers, []);
    assert.equal(notified.value.status.isReady, true);
    assert.equal(notified.value.status.state, ZLinkTopologyState.Ready);

    // A subsequent read with the same empty live set does not wake the observer.
    const sequenceAfterRecovery = notified.value.status.sequence;
    await reconciler.tick();
    assert.equal(runtime.snapshot('mesh').sequence, sequenceAfterRecovery);
    await iterator.return();
  } finally {
    await node.close();
  }
});
