const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const { ZLinkBackendResultError, SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const assert = require('node:assert/strict');
const test = require('node:test');
const { RawServiceMeshRuntime } = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const { ApplicationJobQueue, resolveApplicationJobQueueConfiguration } = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  routeMeshDescriptor,
  serviceRecordCommand
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const { decodeServiceWireRecord } = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const { SERVICE_WIRE_REQUIRED_CAPABILITY, ServiceWireCommand } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

for (const endpointOnly of [false, true]) {
  for (const hostAttached of [false, true]) {
    test(`NotRequired exchanges both descriptors before retiring the intent (endpointOnly=${endpointOnly}, hostAttached=${hostAttached})`, async () => {
      const pair = createPair({ endpointOnly, hostAttached });
      const { left, right, disconnected, sent } = pair;
      try {
        // Both canonical HELLO records precede descriptor consumption.
        await left.observeSelectedRoutes();
        await right.observeSelectedRoutes();
        assert.equal(await right.pumpOne(), 'infrastructure');
        assert.equal(await left.pumpOne(), 'infrastructure');
        assert.equal(left.topology.notRequiredPeerDescriptor('right')?.nodeRoutingId, 'right');
        assert.equal(right.topology.notRequiredPeerDescriptor('left')?.nodeRoutingId, 'left');
        assert.deepEqual(disconnected, [], 'Hello alone must not terminate the outbound intent');
        const response = sent.at(-1);
        const { value } = decodeServiceWireRecord(response.parts);
        assert.equal(serviceRecordCommand(value), ServiceWireCommand.admit);
        assert.deepEqual(
          routeMeshDescriptor(value, 'left'),
          left.topology.localDescriptor()
        );

        assert.equal(await right.pumpOne(), 'infrastructure');
        assert.deepEqual(disconnected, []);
        assert.equal(await left.pumpOne(), 'infrastructure');
        await assertTerminalPair(pair);
      } finally {
        left.close();
        right.close();
      }
    });
  }
}

test('NotRequired Admit conveys the peer descriptor before the connector closes', async () => {
  const pair = createPair({ endpointOnly: false, hostAttached: false });
  const { left, right, disconnected } = pair;
  try {
    assert.equal(await left.observeSelectedRoutes(), 1);
    assert.equal(await right.pumpOne(), 'infrastructure');
    assert.equal(right.topology.notRequiredPeerDescriptor('left')?.nodeRoutingId, 'left');
    assert.equal(left.topology.notRequiredPeerDescriptor('right'), undefined);
    assert.deepEqual(disconnected, []);
    assert.equal(await left.pumpOne(), 'infrastructure');
    assert.deepEqual(disconnected, [], 'HELLO leaves the intent in place');
    assert.equal(await left.pumpOne(), 'infrastructure');
    await assertTerminalPair(pair);
  } finally {
    left.close();
    right.close();
  }
});

async function assertTerminalPair({ left, right, disconnected, sent, selectRoute }) {
  assert.deepEqual(left.topology.notRequiredPeerDescriptor('right'), right.topology.localDescriptor());
  assert.deepEqual(right.topology.notRequiredPeerDescriptor('left'), left.topology.localDescriptor());
  assert.equal(left.topology.peers().length, 0);
  assert.equal(right.topology.peers().length, 0);
  assert.equal(left.liveness.size, 0);
  assert.equal(right.liveness.size, 0);
  assert.deepEqual(disconnected, [right.topology.localDescriptor().advertisedEndpoint]);

  // A later selected route handshakes without recreating the retired intent (MeshNode §7.1).
  const sentBeforeReady = sent.length;
  selectRoute(17n);
  assert.equal(await left.observeSelectedRoutes(), 1);
  assert.equal(await left.announceExpectedPeers(), 0);
  assert.equal(await right.announceExpectedPeers(), 0);
  assert.equal(sent.length, sentBeforeReady + 1);
  assert.equal(left[inspectRuntime]().expectedPeers, 0);
  assert.equal(left.endpointOnlyPeers.size, 0);
  assert.deepEqual(disconnected, [right.topology.localDescriptor().advertisedEndpoint]);
  assert.equal(left.topology.notRequiredPeerDescriptor('right')?.nodeRoutingId, 'right');
  assert.equal(right.topology.notRequiredPeerDescriptor('left')?.nodeRoutingId, 'left');
}

test('HELLO repeats on liveness maintenance until NotRequired ADMIT retires the intent', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const pair = createPair({ endpointOnly: false, hostAttached: false });
  const { left, right, sent } = pair;
  try {
    assert.equal(await left.observeSelectedRoutes(), 1);
    assert.equal(sent.length, 1);
    now = 5000;
    await left.pumpBatch(false);
    now = 10000;
    await left.pumpBatch(false);
    assert.equal(sent.length, 3);
    assert.equal(await right.pumpOne(), 'infrastructure');
    assert.equal(await left.pumpOne(), 'infrastructure');
    assert.equal(left[inspectRuntime]().expectedPeers, 1);
    assert.equal(await left.pumpOne(), 'infrastructure');
    const admitted = sent.length;
    left.topology.replaceDiscoveredNotRequired([right.topology.localDescriptor()]);
    left.tickLiveness();
    assert.equal(await left.announcePeer('right'), false);
    assert.equal(sent.length, admitted, 'remote ADMIT stops HELLO on the admitted route');
    assert.equal(left[inspectRuntime]().expectedPeers, 0);
    assert.equal(left.liveness.size, 0);
  } finally { left.close(); right.close(); }
});

test('a rejected HELLO does not record acceptance for its selected route', async () => {
  const pair = createPair({ endpointOnly: false, hostAttached: false });
  const { left, right, sent, rejectNextSubmit } = pair;
  try {
    rejectNextSubmit();
    await left.observeSelectedRoutes();
    assert.equal(sent.length, 0);
    assert.equal(await left.announceExpectedPeers(), 1);
    assert.equal(sent.length, 1);
    assert.equal(await left.announceExpectedPeers(), 1);
    assert.equal(sent.length, 2);
  } finally {
    left.close();
    right.close();
  }
});

test('an unexpected HELLO submission failure propagates without recording acceptance', async () => {
  const pair = createPair({ endpointOnly: false, hostAttached: false });
  const cause = new Error('Unexpected adapter failure');
  try {
    pair.rejectNextSubmit(cause);
    await assert.rejects(pair.left.observeSelectedRoutes(), error => error === cause);
    assert.equal(pair.sent.length, 0);
    assert.equal(await pair.left.announceExpectedPeers(), 1);
  } finally {
    pair.left.close();
    pair.right.close();
  }
});

test('late HELLO acceptance belongs to the route generation submitted', async () => {
  const pair = createPair({ endpointOnly: false, hostAttached: false });
  const { left, right, sent, selectRoute, holdNextSubmit } = pair;
  try {
    const accept = holdNextSubmit();
    const oldObservation = left.observeSelectedRoutes();
    selectRoute(17n);
    await left.observeSelectedRoutes();
    accept();
    await oldObservation;
    assert.equal(sent.length, 2);
    assert.equal(await left.announceExpectedPeers(), 1);
    assert.equal(sent.length, 3, 'local acceptance alone must not stop HELLO');
  } finally {
    left.close();
    right.close();
  }
});

function createPair({ endpointOnly, hostAttached }) {
  const queues = { left: [], right: [] };
  let routeGeneration = 1n;
  const disconnected = [];
  const sent = [];
  let connected = false;
  let rejectSubmit;
  let heldSubmit;
  const descriptors = Object.fromEntries(['left', 'right'].map((rid, index) => [rid, {
    meshName: 'not-required-mesh', nodeRoutingId: rid,
    lifecycleGeneration: BigInt(index + 41), descriptorRevision: 7n,
    advertisedEndpoint: `inproc://not-required-${rid}`, channels: [], state: 'preparing',
    securityIdentity: 'default', applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY], objectRole: 'client',
    spotTypes: [], statefulCapabilities: [],
    placementWeight: 100, activeCapacityLimit: 100, pendingCapacityLimit: 16,
    activeCapacityUsed: 0, pendingCapacityUsed: 0
  }]));
  function runtime(rid) {
    const remote = rid === 'left' ? 'right' : 'left';
    const connect = endpoint => {
      assert.equal(endpoint, descriptors[remote].advertisedEndpoint);
      connected = true;
    };
    const router = {
      setRoutingId(value) { assert.equal(value, rid); },
      bind(endpoint) { assert.equal(endpoint, descriptors[rid].advertisedEndpoint); },
      localEndpoint() { return descriptors[rid].advertisedEndpoint; },
      allocateRecord: require('./helpers/framework-record').allocateRecordBuffer,
      setReceiveFlowState() {},
      connect,
      connectToRoutingId(target, endpoint) { assert.equal(target, remote); connect(endpoint); },
      disconnect(endpoint) {
        disconnected.push(endpoint);
        connected = false;
        // Submit acceptance does not guarantee delivery before disconnect.
        queues.left.length = 0;
        queues.right.length = 0;
      },
      submitSend(target, parts) {
        assert.equal(target, remote);
        assert.equal(connected, true);
        if (rejectSubmit !== undefined) {
          const error = rejectSubmit;
          rejectSubmit = undefined;
          throw error;
        }
        const record = {
          sourceRid: rid,
          routeGeneration,
          parts: parts.map((part) => Buffer.from(require('./helpers/framework-record').recordBytes(part)))
        };
        const deliver = () => {
          sent.push(record);
          queues[remote].push(record);
        };
        if (heldSubmit !== undefined) {
          const held = heldSubmit;
          heldSubmit = undefined;
          return { result: SubmitResult.Backpressured, admitted: held.then(deliver) };
        }
        deliver();
        return { result: SubmitResult.Ok, admitted: Promise.resolve() };
      },
      async send(target, parts) {
        await this.submitSend(target, parts).admitted;
      },
      receive() {
        const record = queues[rid].shift();
        return record === undefined ? undefined : {
          ...record, sourceRoute: Buffer.from(record.sourceRid), close() {}
        };
      },
      routesSnapshot() {
        return connected ? [{ routingId: remote, routeGeneration }] : [];
      },
      close() {}
    };
    return new RawServiceMeshRuntime({
      descriptor: descriptors[rid],
      applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
      ...(hostAttached ? { peerAdmissionSealed: () => false } : {}),
      bindingPort: { createHost: () => ({ createRouter: () => router, shutdown() {}, close() {} }) }
    });
  }
  const left = runtime('left');
  const right = runtime('right');
  left.start();
  right.start();
  if (endpointOnly) left.connectPeerEndpoint(descriptors.right.advertisedEndpoint);
  else left.connectPeer(descriptors.right.advertisedEndpoint, descriptors.right);
  const selectRoute = generation => {
    routeGeneration = generation;
    connected = true;
  };
  return { left, right, sent, disconnected, selectRoute,
    rejectNextSubmit(error = new ZLinkBackendResultError('submit', SubmitResult.NotConnected, undefined, { phase: 'submit' })) { rejectSubmit = error; },
    holdNextSubmit() {
      let accept;
      heldSubmit = new Promise(resolve => { accept = resolve; });
      return accept;
    }
  };
}
