import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeStatefulHeader, encodeActorHeader, encodeSpotHeader
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  encodeServiceRecord, serviceApplicationPayload, ServiceWireValidationError, type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import { decodeRouteMeshIngress } from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';

const application = { packetName: 'request', contentType: 'application/json', payload: Buffer.from('{}') };
const operation = { high: 3n, low: 8n };
const spot = {
  spot: { spotId: 'spot-a', generation: 7n },
  targetNodeRid: 'node-b',
  targetNodeGeneration: 3n,
  authorityOwnerGeneration: 9n,
  ownerLeaseGeneration: 4n,
  storeVersion: 'local-only'
};
const actor = {
  actor: { nodeRid: 'node-b', actorId: 'actor-a', generation: 5n },
  targetNodeGeneration: 3n,
  authorityOwnerGeneration: 9n,
  ownerLeaseGeneration: 4n
};

test('stateful commands 21, 22, 24, and 25 use generated wire bytes', () => {
  const cases = [
    ['spotSend', encodeSpotHeader('spotSend', 'source', spot, undefined, operation, 2, application)],
    ['spotRequest', encodeSpotHeader('spotRequest', 'source', spot, 11n, operation, 2, application)],
    ['actorSend', encodeActorHeader('actorSend', actor, undefined, undefined, undefined, operation, 2, application)],
    ['actorRequest', encodeActorHeader('actorRequest', actor, 12n, undefined, undefined, operation, 2, application)]
  ] as const;
  for (const [command, head] of cases) {
    const decoded = decodeRouteMeshIngress([head, application.payload], command.endsWith('Request'));
    assert.equal(decoded.wire.command, command);
    assert.equal(decoded.payload, application.payload);
    const body = decoded.wire[command] as ServiceWireValue;
    assert.deepEqual(serviceApplicationPayload(body, decoded.payload!), application);
    assert.equal(Object.hasOwn(body, 'remainingDeadlineMs'), false);
    assert.deepEqual(encodeServiceRecord(command, body), head);
    const record = decodeStatefulHeader(decoded.wire);
    assert.ok('operation' in record && 'messageFollowHopCount' in record);
    assert.deepEqual(record.operation, operation);
    assert.equal(record.messageFollowHopCount, 2);
  }
});

test('Spot request rejects absent and surplus payload frames', () => {
  const head = encodeSpotHeader('spotRequest', 'source', spot, 13n, operation, 2, application);
  assert.throws(() => decodeRouteMeshIngress([head], true), ServiceWireValidationError);
  assert.throws(
    () => decodeRouteMeshIngress([head, application.payload, Buffer.alloc(0)], true),
    ServiceWireValidationError
  );
});
