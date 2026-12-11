const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ServiceDiscoveryRegistry,
  ServiceTopologyRegistry
} = require('../../packages/framework/dist/internal');
const {
  SmoothWeightedSelection
} = require('../../packages/framework/dist/runtime/foundation/service-weighted-selection');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants.generated');

function serviceNode(nodeRoutingId, weight) {
  return {
    meshName: 'selection.mesh',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: `tcp://${nodeRoutingId}`,
    channels: [{ name: 'orders', weight }],
    state: 'serving',
    securityIdentity: 'test',
    applicationVersion: 0n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'none',
    placementWeight: weight,
    activeCapacityLimit: 10,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

function clientServer(serverRoutingId, weight, state = 'serving', revision = 1n) {
  return {
    channelName: 'orders',
    serverRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: revision,
    weight,
    state,
    securityIdentity: 'test',
    effectiveMaxMessageBytes: 1024,
    advertisedEndpoint: `tcp://${serverRoutingId}`
  };
}

test('RouteMesh excludes its own serving node from selectable and known targets', () => {
  const topology = new ServiceTopologyRegistry(serviceNode('local', 100));
  assert.equal(topology.selectChannel('orders'), undefined);
  assert.equal(topology.hasKnownChannelTarget('orders'), false);
});

test('RouteMesh selects only the admitted peer when its own node has higher weight', () => {
  const topology = new ServiceTopologyRegistry(serviceNode('local', 10000));
  assert.equal(topology.admit(serviceNode('peer', 1), 'peer-connection', undefined, undefined, ServiceWireCommand.admit), 'admitted');
  for (let index = 0; index < 10; index++) {
    assert.equal(topology.selectChannel('orders')?.descriptor.nodeRoutingId, 'peer');
  }
  assert.equal(topology.hasKnownChannelTarget('orders'), true);
});

test('object placement uses current descriptor capacity and keeps selection unchanged when no route is ready', () => {
  const objectNode = (rid, weight, overrides = {}) => ({
    ...serviceNode(rid, weight),
    objectRole: 'server',
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'T', policy: 'disabled' }],
    ...overrides
  });
  const topology = new ServiceTopologyRegistry(objectNode('local', 0));
  assert.equal(topology.admit(objectNode('a', 5), 'a', undefined, undefined, ServiceWireCommand.admit), 'admitted');
  assert.equal(topology.admit(objectNode('b', 1), 'b', undefined, undefined, ServiceWireCommand.admit), 'admitted');
  assert.equal(topology.selectObjectPlacementWithStatus('T', () => false).status, 'unavailable');
  assert.equal(topology.selectObjectPlacement('T').nodeRoutingId, 'a');
  assert.equal(
    topology.admit(objectNode('a', 5, { descriptorRevision: 2n, activeCapacityUsed: 10 }), 'a', undefined, undefined, ServiceWireCommand.update),
    'admitted'
  );
  assert.equal(topology.selectObjectPlacement('T').nodeRoutingId, 'b');
});

test('RouteMesh weighted selection uses smooth cumulative credit with RID tiebreak', () => {
  // Channel messaging §2 excludes the requesting node from select-one targets.
  const topology = new ServiceTopologyRegistry(serviceNode('local', 0));
  assert.equal(topology.admit(serviceNode('node-a', 5), 'connection-a', undefined, undefined, ServiceWireCommand.admit), 'admitted');
  assert.equal(topology.admit(serviceNode('node-b', 1), 'connection-b', undefined, undefined, ServiceWireCommand.admit), 'admitted');

  const selected = Array.from(
    { length: 12 },
    () => topology.selectChannel('orders').descriptor.nodeRoutingId
  );

  assert.deepEqual(selected, [
    'node-a',
    'node-a',
    'node-a',
    'node-b',
    'node-a',
    'node-a',
    'node-a',
    'node-a',
    'node-a',
    'node-b',
    'node-a',
    'node-a'
  ]);
});

test('weighted selection keeps its cumulative state across descriptor updates', () => {
  const topology = new ServiceTopologyRegistry(serviceNode('local', 0));
  assert.equal(topology.admit(serviceNode('node-a', 1), 'connection-a', undefined, undefined, ServiceWireCommand.admit), 'admitted');
  assert.equal(topology.admit(serviceNode('node-b', 1), 'connection-b', undefined, undefined, ServiceWireCommand.admit), 'admitted');

  assert.equal(topology.selectChannel('orders').descriptor.nodeRoutingId, 'node-a');
  assert.equal(
    topology.admit(
      {
        ...serviceNode('node-a', 1),
        descriptorRevision: 2n,
        activeCapacityUsed: 1
      },
      'connection-a', undefined, undefined, ServiceWireCommand.update
    ),
    'admitted'
  );
  assert.equal(topology.selectChannel('orders').descriptor.nodeRoutingId, 'node-b');
});

test('cycle selection materializes cumulative state only when candidates rebuild', (t) => {
  const candidates = [
    { id: 'A', value: 'A', weight: 5 },
    { id: 'B', value: 'B', weight: 1 }
  ];
  const selection = new SmoothWeightedSelection(() => candidates);
  let clears = 0;
  const originalClear = Map.prototype.clear;
  t.mock.method(Map.prototype, 'clear', function () {
    clears += 1;
    return originalClear.call(this);
  });

  Array.from({ length: 12 }, () => selection.select());
  assert.equal(clears, 0);
  selection.rebuild();
  assert.equal(clears, 2);
});

test('ClientServer selection invalidates its cached eligible set on disconnect', () => {
  const discovery = new ServiceDiscoveryRegistry();
  assert.equal(discovery.admitClientServer(clientServer('server-a', 1), 'connection-a'), true);
  assert.equal(discovery.admitClientServer(clientServer('server-b', 1), 'connection-b'), true);

  // Populate the candidate cache before the state transition.
  assert.equal(
    discovery.selectClientServerConnection('orders')?.descriptor.serverRoutingId,
    'server-a'
  );
  assert.equal(discovery.markClientServerDisconnected('orders', 'server-b', 'connection-b'), true);

  assert.equal(
    discovery.selectClientServerConnection('orders')?.descriptor.serverRoutingId,
    'server-a'
  );
});

test('ClientServer weighted selection preserves credit across membership changes', () => {
  const discovery = new ServiceDiscoveryRegistry();
  assert.equal(discovery.admitClientServer(clientServer('A', 100), 'connection-a'), true);
  assert.equal(discovery.admitClientServer(clientServer('B', 300), 'connection-b'), true);

  assert.equal(discovery.selectClientServerConnection('orders').descriptor.serverRoutingId, 'B');
  assert.equal(discovery.admitClientServer(clientServer('C', 100), 'connection-c'), true);
  assert.equal(discovery.selectClientServerConnection('orders').descriptor.serverRoutingId, 'A');
});

test('weighted selection falls back without precomputing a cycle proportional to large weights', () => {
  const discovery = new ServiceDiscoveryRegistry();
  assert.equal(discovery.admitClientServer(clientServer('A', 4_999), 'connection-a'), true);
  assert.equal(discovery.admitClientServer(clientServer('B', 5_000), 'connection-b'), true);

  const selected = Array.from(
    { length: 8 },
    () => discovery.selectClientServerConnection('orders').descriptor.serverRoutingId
  );
  assert.deepEqual(selected, ['B', 'A', 'B', 'A', 'B', 'A', 'B', 'A']);
});
