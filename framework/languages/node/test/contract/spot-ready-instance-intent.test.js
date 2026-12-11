const assert = require('node:assert/strict');
const test = require('node:test');
const { readyInstance } = require('../fixtures/service-record-v2-protoc.json');
const { encodeSavedWork, readSavedWork } = require('./helpers/relocation-stream');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const protocol = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { ZLinkRuntimeRouteTransport } = require('../../packages/framework/dist/runtime/channels/channel-transports');
const { decodeServiceWireRecord, parseServiceWireMessage, ServiceWireValidationError } =
  require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const payload = { packetName: 'Ping', contentType: 'application/json', payload: Buffer.from('{}') };

function project(head) {
  return wire.decodeStatefulHeader(parseServiceWireMessage('ServiceRecord', head));
}
const route = { targetNodeRid: 'owner-node', targetNodeGeneration: 2n, targetSpotId: 'room',
  objectGeneration: 3n, ownerId: 'owner', authorityOwnerGeneration: 4n,
  leaseGeneration: 5n, storeVersion: 'version' };

for (const instanceIntent of [false, true]) {
  test(`Ready route and saved work preserve the generated InstanceIntent field (${instanceIntent})`, () => {
    const header = wire.encodeInstanceSpotHeader(route, 1n, 'source', undefined,
      'request', { high: 1n, low: 2n }, 2n, undefined, instanceIntent, payload);
    const golden = readyInstance[String(instanceIntent)];
    assert.equal(header.toString('hex'), golden.head);
    const decoded = wire.decodeStatefulHeader(decodeServiceWireRecord([
      Buffer.from(golden.head, 'hex'), payload.payload
    ]).value);
    assert.equal(decoded.activation, 'ready');
    assert.equal(decoded.instanceIntent, instanceIntent);
    assert.deepEqual(decoded.route, route);
    const missingIntent = (error) =>
      error instanceof ServiceWireValidationError && error.message.includes('instanceIntent');
    assert.throws(
      () => decodeServiceWireRecord([Buffer.from(readyInstance.absent.head, 'hex'), payload.payload]),
      missingIntent
    );
    const frozen = wire.freezeReadyInstanceSpot({
      nodeRid: 'source', nodeGeneration: 1n, ownerId: 'source-owner', leaseGeneration: 1n
    }, decoded, payload);
    assert.equal(encodeSavedWork(frozen.wire, frozen.rawPayload).toString('hex'), golden.wrapped);
    const recovered = readSavedWork(Buffer.from(golden.wrapped, 'hex'));
    assert.equal(recovered.instanceSpot.instanceIntent, instanceIntent);
    assert.equal(Buffer.from(recovered.recordBytes).toString('hex'), golden.frozen);
    assert.deepEqual(Buffer.from(recovered.rawPayload), payload.payload);
    assert.throws(
      () => readSavedWork(Buffer.from(readyInstance.absent.wrapped, 'hex')),
      missingIntent
    );
  });

  test(`Ready send and request retain the source call intent (${instanceIntent})`, async () => {
    const frames = [];
    const owner = new ServiceStatefulRuntime(
      {
        setServiceIngress() {},
        isPeerRouteReady: () => true,
        peerLifecycleGeneration: (rid) =>
          rid === route.targetNodeRid ? route.targetNodeGeneration : undefined,
        async sendApplication(target, parts) {
          frames.push(parts[0]);
          return true;
        },
        async requestService(target, parts) {
          frames.push(parts[0]);
          const record = project(parts[0]);
          return [wire.encodeStatefulReply(record.replyRouteId, 0, 0)];
        }
      },
      'source',
      1n
    );
    const payload = { packetName: 'Ping', contentType: 'application/json', payload: Buffer.from('{}') };
    await owner.sendToInstanceSpot(route, payload, undefined, undefined, instanceIntent);
    await owner.requestToInstanceSpot(route, payload, 1000, undefined, undefined, instanceIntent).promise;
    assert.deepEqual(frames.map((frame) => project(frame).instanceIntent),
      [instanceIntent, instanceIntent]);
    owner.close();
  });

  test(`Spot address Ready send and request pass the call intent to command 39 (${instanceIntent})`, async () => {
    class Ping {}
    const records = [];
    let replyParts;
    const target = { routerChannelId: 'mesh', targetNodeRid: route.targetNodeRid, spotId: route.targetSpotId,
      spotKind: framework.ZLinkSpotKind.Instance, stableType: 'Room', targetSpotGeneration: route.objectGeneration,
      targetNodeGeneration: route.targetNodeGeneration, authorityOwnerGeneration: route.authorityOwnerGeneration,
      targetOwnerId: route.ownerId, ownerLeaseGeneration: route.leaseGeneration, authorityStoreVersion: route.storeVersion };
    const node = {
      async sendToInstanceSpot(fence, payload, sourceSpot, metadata, intent) {
        records.push(project(wire.encodeInstanceSpotHeader(fence, 1n, 'source', undefined,
          'send', { high: 0n, low: 0n }, undefined, undefined, intent)));
        return 0;
      },
      requestInstanceSpot(fence, payload, timeout, sourceSpot, metadata, intent) {
        records.push(project(wire.encodeInstanceSpotHeader(fence, 1n, 'source', undefined,
          'request', { high: 1n, low: 2n }, 2n, undefined, intent)));
        replyParts = protocol.encodeChannelReplyParts(protocol.decodeChannelEnvelope(payload.map(ZLinkBufferMessage.from)).header, { ok: true }).map(ZLinkBufferMessage.from);
        return 2n;
      }
    };
    const completion = {
      submit(submit, _signal, requestOperation, receiver) {
        submit();
        const result = { terminalResult: 0, failureErrno: 0, parts: replyParts };
        if (receiver !== undefined) {
          receiver.operationCompleted(requestOperation.id, result, undefined);
          return;
        }
        return Promise.resolve(result);
      }
    };
    const routed = new ZLinkRuntimeRouteTransport(() => undefined, undefined,
      () => ({ meshNode: () => node, meshCompletionTable: () => completion }));
    const address = new internal.ZLinkHostSpotAddressTransport({ resolver: () => ({ resolve: async () => target }),
      routed, meshNames: () => ['mesh'], meshNode: () => node, completions: () => completion,
      defaultRequestTimeoutMs: 1000 });
    await address.sendToSpotAddress('room', new Ping(), { instanceSpot: instanceIntent });
    assert.deepEqual(await address.requestToSpotAddress('room', new Ping(), { instanceSpot: instanceIntent }), { ok: true });
    assert.deepEqual(records.map((record) => record.instanceIntent), [instanceIntent, instanceIntent]);
  });
}

test('Missing cold activation retains its original kind 2 contract', () => {
  const target = { targetNodeRid: 'owner-node', targetNodeGeneration: 2n, targetSpotId: 'room',
    stableType: 'Room', targetMeshName: 'mesh', descriptorVersion: '1' };
  const deadline = BigInt(Date.now() + 1000);
  const record = project(wire.encodeInstanceSpotActivationHeader(target, 1n, 'source', undefined,
    'request', { high: 1n, low: 2n }, deadline, 2n));
  assert.equal(record.activation, 'missing');
  assert.equal('instanceIntent' in record, false);
  assert.deepEqual(record.target, target);
  assert.equal(record.deadlineUnixMs, deadline);
});
