'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { decodeRoutingId } = require('../../packages/framework/dist/runtime/routing-id');
const {
  DefaultZLinkSessionContext
} = require('../../packages/framework/dist/runtime/streams/session-context');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  ServiceTopologyRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-topology-registry');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  encodeMessageFollowHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');

const rid = (hex) => decodeRoutingId('same', hex);

function descriptor(nodeRoutingId, endpoint) {
  return {
    meshName: 'mesh',
    nodeRoutingId,
    lifecycleGeneration: 7n,
    descriptorRevision: 1n,
    advertisedEndpoint: 'inproc://' + endpoint,
    channels: [],
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server',
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 16,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

test('Message Follow resolves both decoded remote owners against admitted peers', async () => {
  const topology = new ServiceTopologyRegistry(descriptor('local', 'local'));
  for (const hex of ['ff01', 'ff02']) {
    assert.equal(
      topology.admit(
        descriptor(rid(hex), hex),
        hex,
        undefined,
        undefined,
        ServiceWireCommand.hello
      ),
      'admitted'
    );
  }
  const runtime = new ServiceStatefulRuntime({ topology, setServiceIngress() {} }, 'local', 7n);
  const route = (hex, generation) => ({
    kind: 'actor',
    actor: { actorId: 'player', generation: 1n, nodeRid: rid(hex) },
    targetNodeRid: rid(hex),
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: generation,
    ownerLeaseGeneration: 1n
  });
  const parts = [
    encodeMessageFollowHeader({
      source: route('ff01', 1n),
      target: route('ff02', 2n),
      hopCount: 1,
      queuedMessages: 1,
      queuedBytes: 1,
      originalOperation: { high: 7n, low: 1n },
      originalReplyRouteId: 0n
    })
  ];
  let handled = 0;
  runtime.setMessageFollowHandler(() => handled++);
  await runtime.ingress({
    ...decodeRouteMeshIngress(parts, false),
    parts,
    sourceRoutingId: rid('ff01'),
    sourceNodeGeneration: 7n
  });
  assert.equal(handled, 1);
  assert.equal(topology.disconnect(rid('ff01'), 'ff01'), true);
  assert.equal(topology.peer(rid('ff01')), undefined);
  assert.ok(topology.peer(rid('ff02')));
});

test('retired binding matches decoded bytes and distinguishes owners with identical labels', () => {
  const context = new DefaultZLinkSessionContext({}, {});
  const actor = { actorId: 'player', generation: 1n };
  const retired = () => ({
    sessionOwnerNodeRid: rid('fe01'),
    sessionOwnerNodeGeneration: 7n,
    sessionOwnerId: 'owner',
    sessionOwnerLeaseGeneration: 1n,
    sessionRid: rid('ff00'),
    retiredBindingGeneration: 3n
  });
  assert.equal(context.beginActorBindingReplacement(actor, retired()), true);
  assert.equal(context.isExactRetiredActorBinding(actor, retired()), true);
  assert.equal(context.beginActorBindingReplacement(actor, retired()), false);
  assert.equal(
    context.beginActorBindingReplacement(actor, { ...retired(), sessionOwnerNodeRid: rid('fe02') }),
    true
  );
});

test('a replacement notice from the wire retires the local binding exactly once', async () => {
  const {
    withTestSessionOwners,
    testSessionOwnerToken
  } = require('./fixtures/session-owner-descriptors');
  const { sessionBindingControlPorts } = require('./fixtures/session-binding-control');
  const {
    encodeBoundSessionReplacedHeader
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const runtime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        setServiceIngress() {}
      },
      rid('fe01'),
      7n,
      undefined,
      undefined,
      'entry'
    )
  );
  const actor = runtime.createActor('player').ref;
  const replaced = [];
  await runtime.bindSession(
    'session',
    actor,
    1000,
    async () => true,
    (id) => replaced.push(id)
  ).promise;
  const binding = runtime.sessionBindings('session')[0];
  const token = testSessionOwnerToken(runtime.nodeRid, 7n);
  const authority = {
    actor,
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 7n
  };
  async function replace(hex) {
    const parts = [
      encodeBoundSessionReplacedHeader(authority, {
        sessionOwnerNodeRid: rid(hex),
        sessionOwnerNodeGeneration: 7n,
        sessionOwnerId: token.ownerId,
        sessionOwnerLeaseGeneration: token.leaseGeneration,
        sessionRid: 'session',
        retiredBindingGeneration: binding.bindingGeneration
      })
    ];
    await runtime.ingress({
      ...decodeRouteMeshIngress(parts, false),
      parts,
      sourceRoutingId: rid('fe01'),
      sourceNodeGeneration: 7n
    });
  }
  await replace('fe02');
  assert.deepEqual(replaced, []);
  await replace('fe01');
  await replace('fe01');
  assert.deepEqual(replaced, ['player']);
});

test('automatic Spot IDs keep text layout and distinguish opaque MeshNodes', () => {
  function id(node) {
    const runtime = new ServiceStatefulRuntime(
      { setServiceIngress() {} },
      node,
      7n,
      undefined,
      undefined,
      'entry'
    );
    return runtime.createSpot().ref.spotId;
  }
  assert.equal(id('local'), 'spot-local-1');
  assert.notEqual(id(rid('ff01')), id(rid('ff02')));
  assert.equal(id(rid('ff01')), id(rid('ff01')));
});

test('non-required and admitted indexes survive descriptor refresh and removal by bytes', () => {
  const topology = new ServiceTopologyRegistry({
    ...descriptor('local', 'local'),
    objectRole: 'client'
  });
  const client = { ...descriptor(rid('fe01'), 'client'), objectRole: 'client' };
  const decoded = rid('fe01');
  topology.replaceDiscoveredNotRequired([client]);
  assert.equal(
    topology.routeAdmission(decoded).descriptor.advertisedEndpoint,
    client.advertisedEndpoint
  );
  topology.replaceDiscoveredNotRequired([
    { ...client, nodeRoutingId: rid('fe01'), descriptorRevision: 2n }
  ]);
  assert.equal(topology.notRequiredPeerDescriptor(decoded).descriptorRevision, 2n);
  topology.forgetNotRequired(decoded);
  assert.equal(topology.routeAdmission(rid('fe01')), undefined);
  assert.equal(topology.notRequiredPeerDescriptor(rid('fe01')), undefined);
});

test('RID map retains transport values for iteration and releases removed representatives', () => {
  const { RoutingIdMap } = require('../../packages/framework/dist/runtime/routing-id');
  const map = new RoutingIdMap();
  const original = rid('fe01');
  map.set(original, 1);
  map.set(rid('fe01'), 2);
  map.set('same', 3);
  assert.deepEqual([...map.keys()], [original, 'same']);
  assert.equal(map.get(rid('fe01')), 2);
  assert.equal(map.delete(rid('fe01')), true);
  assert.equal(map.has(original), false);
  const next = rid('fe01');
  map.set(next, 4);
  assert.equal([...map.keys()][1], next);
  map.clear();
  assert.equal(map.size, 0);
  assert.equal(map.has(next), false);
});

test('native text handles and wire text have one key in both insertion orders', () => {
  const {
    RoutingIdMap,
    toBackendRoutingId
  } = require('../../packages/framework/dist/runtime/routing-id');
  const native = toBackendRoutingId({ toBytes: () => Buffer.from('peer') });
  const peers = new RoutingIdMap();
  peers.set('peer', 1);
  assert.equal(peers.get(native), 1);
  peers.clear();
  peers.set(native, 2);
  assert.equal(peers.get('peer'), 2);
});

test('a peer connection key round trips opaque peer bytes across the probe cache', () => {
  const {
    formatMeshStoreConnection,
    parseMeshStoreConnection
  } = require('../../packages/framework/dist/runtime/locations/mesh-store-contacts');
  const connection = formatMeshStoreConnection('mesh', rid('ff01'), 7n);
  assert.notEqual(connection, formatMeshStoreConnection('mesh', rid('ff02'), 7n));
  assert.equal(parseMeshStoreConnection('mesh', connection).nodeRoutingId.toHex(), 'ff01');
  assert.equal(formatMeshStoreConnection('mesh', 'plain', 7n), 'mesh/plain/7');
});
