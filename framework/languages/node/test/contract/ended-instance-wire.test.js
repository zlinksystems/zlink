const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const test = require('node:test');
const golden = require('../fixtures/service-record-v2-protoc.json');
const { admitRawMeshPeer, rawMeshFixture, serviceNodeDescriptor } = require('./fixtures/raw-mesh-binding');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const { encodeServiceRecord, parseServiceWireMessage, ServiceWireValidationError } =
  require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');

const target = {
  targetNodeRid: 'target',
  targetNodeGeneration: 7n,
  targetSpotId: 'room',
  targetMeshName: 'game',
  stableType: 'Room',
  descriptorVersion: 'v1'
};

const application = { packetName: 'Ping', contentType: 'application/json', payload: Buffer.from('{}') };

test('kind 2 uses the canonical route bytes including Mesh and route deadline', () => {
  const header = wire.encodeInstanceSpotActivationHeader(
    target,
    3n,
    'source',
    undefined,
    'request',
    { high: 3n, low: 9n },
    123456n,
    9n,
    undefined,
    application
  );
  assert.equal(header.toString('hex'), golden.endedInstance);
  const { wire: value } = decodeRouteMeshIngress([header, application.payload], true);
  const decoded = wire.decodeStatefulHeader(value);
  assert.equal(decoded.activation, 'missing');
  assert.deepEqual(decoded.target, target);
  assert.equal(decoded.deadlineUnixMs, 123456n);
  assert.equal(value.instanceSpot.deadlineUnixMs, undefined);
});

test('kind 2 malformed canonical route is rejected as protocolError before authority access', async () => {
  const header = wire.encodeInstanceSpotActivationHeader(
    target,
    3n,
    'source',
    undefined,
    'send',
    { high: 3n, low: 9n },
    123456n,
    undefined,
    undefined,
    application
  );
  // An empty Mesh violates the generated text bound inside the cold route.
  const { instanceSpot } = parseServiceWireMessage('ServiceRecord', header);
  instanceSpot.route.case_2.targetMeshName = '';
  const malformed = encodeServiceRecord('instanceSpot', instanceSpot);
  const parts = [malformed, application.payload];
  assert.throws(() => decodeRouteMeshIngress(parts, false), ServiceWireValidationError);
  const protocolErrors = [];
  const { records, runtime: raw } = rawMeshFixture({
    descriptor: serviceNodeDescriptor('target', { lifecycleGeneration: 7n }),
    onProtocolError: (error) => protocolErrors.push(error)
  });
  const runtime = new ServiceStatefulRuntime(raw, 'target', 7n);
  let reads = 0;
  runtime.registerAsyncInstanceActivationAuthority({
    async read() {
      ++reads;
      throw new Error('unexpected authority read');
    }
  });
  try {
    const now = performance.now();
    const peer = serviceNodeDescriptor('source', { lifecycleGeneration: 3n });
    admitRawMeshPeer(raw, peer, 1n, now);
    records.push({
      sourceRid: peer.nodeRoutingId,
      sourceRoute: Buffer.from(peer.nodeRoutingId),
      routeGeneration: 1n,
      parts: serviceRecord(parts),
      close() {}
    });
    assert.equal(await raw.pumpOne(now), 'protocolError');
    assert.deepEqual(protocolErrors, [{
      sourceRoutingId: peer.nodeRoutingId,
      request: false,
      replied: false,
      command: wire.M6bServiceWireCommand.instanceSpot
    }]);
    assert.equal(reads, 0);
  } finally {
    runtime.close();
    raw.close();
  }
});
