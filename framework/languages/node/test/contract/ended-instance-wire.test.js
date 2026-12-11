const assert = require('node:assert/strict');
const test = require('node:test');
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
  assert.equal(
    header.toString('hex'),
    'ba026d0a2d122b0a067461726765741107000000000000001a04726f6f6d220467616d' +
    '652a04526f6f6d3202763138c0c4071103000000000000001a06736f757263652803' +
    '320b09030000000000000010093a0208094a180a0450696e6712106170706c69636174696f6e2f6a736f6e'
  );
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
  let ingress;
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(handler) {
        ingress = (parts) => {
          let decoded;
          try {
            decoded = decodeRouteMeshIngress(parts, false);
          } catch (error) {
            assert.ok(error instanceof ServiceWireValidationError);
            return 'protocolError';
          }
          return handler({ ...decoded, sourceRoutingId: 'source', parts });
        };
      }
    },
    'target',
    7n
  );
  let reads = 0;
  runtime.registerAsyncInstanceActivationAuthority({
    async read() {
      ++reads;
      throw new Error('unexpected authority read');
    }
  });
  try {
    assert.equal(await ingress(parts), 'protocolError');
    assert.equal(reads, 0);
  } finally {
    runtime.close();
  }
});
