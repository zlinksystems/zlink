const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ServiceTopologyRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-topology-registry');
const { SERVICE_WIRE_REQUIRED_CAPABILITY, ServiceWireCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

function descriptor(nodeRoutingId, notRequired) {
  return {
    meshName: 'admission-integrity',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 2n,
    advertisedEndpoint: `inproc://${nodeRoutingId}`,
    channels: [],
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: notRequired ? 'client' : 'server',
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 16,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

for (const notRequired of [false, true]) {
  const cases = [
    ['higher HELLO', 'hello', { descriptorRevision: 3n, placementWeight: 50 }, undefined],
    ['higher ADMIT', 'admit', { descriptorRevision: 3n, placementWeight: 50 }, undefined],
    ['higher UPDATE', 'update', { descriptorRevision: 3n, placementWeight: 50 }, undefined],
    ['identical HELLO', 'hello', {}, undefined],
    ['lower UPDATE', 'update', { descriptorRevision: 1n }, 'staleDescriptor'],
    ['conflicting revision', 'update', { placementWeight: 50 }, 'staleDescriptor'],
    ...['hello', 'admit', 'update'].map((command) => [
      `immutable endpoint in ${command}`,
      command,
      { descriptorRevision: 3n, advertisedEndpoint: 'inproc://changed' },
      'invalidDescriptor'
    ])
  ];
  for (const [name, command, change, rejected] of cases) {
    test(`admission integrity ${name} (notRequired=${notRequired})`, () => {
      const registry = new ServiceTopologyRegistry(descriptor('local', notRequired));
      const peer = descriptor('peer', notRequired);
      const accepted = notRequired ? 'notRequired' : 'admitted';
      assert.equal(
        registry.admit(peer, 'route', undefined, undefined, ServiceWireCommand.hello),
        accepted
      );
      let livenessCalls = 0;
      const incoming = { ...peer, ...change };
      assert.equal(
        registry.admit(
          incoming,
          'route',
          undefined,
          () => {
            livenessCalls++;
          },
          ServiceWireCommand[command]
        ),
        rejected ?? accepted
      );
      assert.deepEqual(registry.routeAdmission('peer').descriptor, rejected ? peer : incoming);
      if (rejected) assert.equal(livenessCalls, 0, 'rejected input cannot mutate liveness');
    });
  }
}

test('same revision compares parsed descriptor values before accepting idempotence', () => {
  const registry = new ServiceTopologyRegistry(descriptor('local', false));
  const peer = descriptor('peer', false);
  peer.channels = [{ name: 'service', weight: 50 }];
  assert.equal(
    registry.admit(peer, 'route', undefined, undefined, ServiceWireCommand.hello),
    'admitted'
  );
  const { meshName, channels, ...extension } = peer;
  const equivalent = {
    ...extension,
    channels: channels.map(({ name, weight }) => ({ weight, name })),
    meshName,
    maintenanceWave: undefined
  };
  channels[0].weight = 75;
  assert.equal(
    registry.admit(equivalent, 'route', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  let livenessCalls = 0;
  assert.equal(
    registry.admit(
      peer,
      'route',
      undefined,
      () => livenessCalls++,
      ServiceWireCommand.hello
    ),
    'staleDescriptor'
  );
  assert.equal(registry.routeAdmission('peer').descriptor.channels[0].weight, 50);
  assert.equal(livenessCalls, 0);
});
