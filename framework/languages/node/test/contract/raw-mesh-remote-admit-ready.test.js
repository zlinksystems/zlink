const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeRouteMeshAdmission,
  serviceRecordCommand
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const { SERVICE_WIRE_REQUIRED_CAPABILITY, ServiceWireCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');

const PROBE_INTERVAL_MS = 100;

const applicationPayload = {
  packetName: 'Notice',
  contentType: 'application/octet-stream',
  payload: Buffer.from('payload')
};

function descriptor(nodeRoutingId) {
  return {
    meshName: 'hello-cadence',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: `inproc://hello-cadence-${nodeRoutingId}`,
    channels: [{ name: 'alpha', weight: 100 }],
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

function fixture(deferred) {
  const sent = [];
  const received = [];
  const requested = [];
  let complete;
  const runtime = new RawServiceMeshRuntime({
    descriptor: descriptor('local'),
    probeIntervalMs: PROBE_INTERVAL_MS,
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: {
      createHost: () => ({
        createRouter: () => ({
          receive: () => received.shift(),
          allocateRecord: require('./helpers/framework-record').allocateRecordBuffer,
    setRoutingId() {},
          setReceiveFlowState() {},
          setReadableHandler() {},
          bind() {},
          localEndpoint: () => descriptor('local').advertisedEndpoint,
          routesSnapshot: () => [{ routingId: 'peer', routeGeneration: 11n }],
          submitSend(target, parts) {
            const command = serviceRecordCommand(decodeServiceWireRecord(parts).value);
            sent.push(command);
            if (deferred && command === ServiceWireCommand.hello) {
              return {
                result: SubmitResult.Backpressured,
                admitted: new Promise((resolve) => {
                  complete = resolve;
                })
              };
            }
            return { result: SubmitResult.Ok, admitted: Promise.resolve() };
          },
          request(target) {
            requested.push(target);
            throw new Error('Core request reached');
          },
          close() {}
        }),
        shutdown() {},
        close() {}
      })
    }
  });
  runtime.start();
  return {
    runtime,
    sent,
    requested,
    hellos: () => sent.filter((command) => command === ServiceWireCommand.hello).length,
    async completeHello() {
      complete?.();
      await new Promise(setImmediate);
    },
    receive(command) {
      received.push({
        sourceRid: 'peer', sourceRoute: Buffer.from('peer'), routeGeneration: 11n,
        parts: serviceRecord([encodeRouteMeshAdmission(command, descriptor('peer'))]), close() {}
      });
      return runtime.pumpOne();
    },
    receiveRecord(record) {
      received.push(record);
      return runtime.pumpOne();
    }
  };
}

const {
  ZLinkNodeRawMeshBackend
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');

for (const deferred of [false, true]) {
  test(`peer readiness requires inbound ADMIT (deferred HELLO=${deferred})`, async (t) => {
    let now = 1000;
    t.mock.method(performance, 'now', () => now);
    const f = fixture(deferred);
    const backend = new ZLinkNodeRawMeshBackend(
      'hello-cadence', 'local', {}, undefined, undefined, undefined, undefined, { raw: f.runtime }
    );
    const readyTransitions = [];
    const unobserve = f.runtime.observePeerRouteChanged(() => {
      if (f.runtime.isPeerRouteReady('peer')) readyTransitions.push(true);
    });
    try {
      await f.runtime.observeSelectedRoutes();
      await f.completeHello();
      await f.receive(ServiceWireCommand.hello);
      assert.ok(
        f.sent.includes(ServiceWireCommand.admit),
        'local ADMIT submission succeeds'
      );
      assert.ok(
        f.runtime.topology.admittedPeer('peer'),
        'local admission remains available to ingress'
      );
      assert.equal(f.runtime.isPeerRouteReady('peer'), false);
      assert.deepEqual(f.runtime.observePeerRoute('peer'), { generation: 11n, ready: false, selected: true, lifecycleGeneration: 1n, endpoint: descriptor('peer').advertisedEndpoint, connectionAttempts: [] });
      assert.equal(backend.status().admittedPeerCount, 0);
      assert.equal(f.runtime.topology.selectChannel('alpha'), undefined);
      assert.equal(f.runtime.topology.selectPlacement(), undefined);
      const before = f.sent.length;
      assert.equal(await f.runtime.sendToNode('peer', applicationPayload), false);
      assert.equal(
        await f.runtime.sendToChannel('alpha', applicationPayload),
        SubmitResult.NotConnected
      );
      const request = f.runtime.requestToNode('peer', applicationPayload, 1000);
      let completed = false;
      void request.promise.then(() => { completed = true; }, () => { completed = true; });
      await new Promise(setImmediate);
      assert.equal(completed, false, 'Submit §5 waits for inbound ADMIT');
      assert.equal(f.sent.length, before, 'not-ready application records never reach Core');
      assert.deepEqual(f.requested, []);
      for (let period = 1; period <= 2; period++) {
        now += PROBE_INTERVAL_MS;
        f.runtime.tickLiveness(now);
        await f.completeHello();
        assert.equal(f.hellos(), period + 1);
      }
      await f.receive(ServiceWireCommand.admit);
      await assert.rejects(request.promise, /Core request reached/);
      assert.deepEqual(f.requested, ['peer']);
      assert.equal(f.runtime.isPeerRouteReady('peer', 1n), true);
      assert.equal(f.runtime.isPeerRouteReady('peer', 2n), false);
      assert.deepEqual(f.runtime.observePeerRoute('peer'), { generation: 11n, ready: true, selected: true, lifecycleGeneration: 1n, endpoint: descriptor('peer').advertisedEndpoint, connectionAttempts: [] });
      assert.equal(backend.status().admittedPeerCount, 1);
      assert.equal(f.runtime.topology.selectChannel('alpha').descriptor.nodeRoutingId, 'peer');
      assert.equal(f.runtime.topology.selectPlacement().descriptor.nodeRoutingId, 'peer');
      assert.equal(await f.runtime.sendToNode('peer', applicationPayload), true);
      await assert.rejects(
        f.runtime.requestToNode('peer', applicationPayload, 1000).promise,
        /Core request reached/
      );
      assert.deepEqual(f.requested, ['peer', 'peer']);
      await f.receive(ServiceWireCommand.admit);
      await f.receive(ServiceWireCommand.hello);
      assert.equal(backend.status().admittedPeerCount, 1);
      assert.equal(
        readyTransitions.length,
        1,
        'duplicate admission does not publish readiness twice'
      );
      for (let period = 0; period < 2; period++) {
        now += PROBE_INTERVAL_MS;
        f.runtime.tickLiveness(now);
        assert.equal(f.hellos(), 3, 'remote ADMIT ends HELLO retransmission');
      }
    } finally {
      unobserve();
      await f.completeHello();
      f.runtime.close();
    }
  });
}

test('object placement and route replacement use the same inbound ADMIT fact', () => {
  const {
    ServiceTopologyRegistry
  } = require('../../packages/framework/dist/runtime/foundation/service-topology-registry');
  const topology = new ServiceTopologyRegistry(descriptor('local'));
  const peer = {
    ...descriptor('peer'),
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'T', policy: 'disabled' }]
  };
  const receive = (command, route) => topology.admit(peer, route, undefined, undefined, command);
  assert.equal(receive(ServiceWireCommand.hello, 'route:11'), 'admitted');
  assert.equal(topology.selectObjectPlacementWithStatus('T').status, 'unavailable');
  assert.equal(
    topology.selectObjectPlacement('T', () => true),
    undefined
  );
  assert.equal(receive(ServiceWireCommand.admit, 'route:11'), 'admitted');
  assert.equal(topology.selectObjectPlacement('T').nodeRoutingId, 'peer');
  assert.equal(receive(ServiceWireCommand.hello, 'route:12'), 'admitted');
  assert.equal(topology.hasRemoteAdmit('peer', 'route:12'), false);
  assert.equal(topology.selectObjectPlacementWithStatus('T').status, 'unavailable');
  assert.equal(
    topology.selectChannel('alpha', () => true),
    undefined
  );
  assert.equal(
    topology.selectPlacement(() => true),
    undefined
  );
  assert.equal(receive(ServiceWireCommand.admit, 'route:12'), 'admitted');
  assert.equal(topology.selectObjectPlacement('T').nodeRoutingId, 'peer');
});

test('local HELLO admission permits inbound liveness before remote ADMIT', async () => {
  const f = fixture(false);
  try {
    await f.runtime.observeSelectedRoutes();
    await f.receive(ServiceWireCommand.hello);
    assert.equal(f.runtime.isPeerRouteReady('peer'), false);
    assert.equal(
      await f.receiveRecord(
        {
          sourceRid: 'peer',
          sourceRoute: Buffer.from('peer'),
          routeGeneration: 11n,
          parts: serviceRecord([
            encodeServiceRecord('livenessProbe', { probeId: 1n })
          ]),
          close() {}
        }
      ),
      'infrastructure'
    );
    assert.equal(f.sent.at(-1), ServiceWireCommand.livenessAck);
    assert.equal(f.runtime.isPeerRouteReady('peer'), false);
  } finally {
    f.runtime.close();
  }
});
