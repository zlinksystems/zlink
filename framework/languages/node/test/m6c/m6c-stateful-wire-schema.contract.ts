import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeStatefulHeader,
  encodeActorHeader,
  encodeSpotHeader
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  encodeServiceRecord,
  encodeServiceWireFields,
  ServiceWireParseError,
  serviceApplicationPayload,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import { decodeRouteMeshRecord } from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';

import {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
} from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import {
  decodeMultipartParts,
  encodeMultipartPayload
} from '../../packages/framework/src/runtime/foundation/service-wire-m6a-codec';
import {
  decodeChannelHeaderRecord,
  ZLinkChannelMessageKind,
  closeMessages,
  encodeChannelEnvelopePartsAtDeadline
} from '../../packages/framework/src/runtime/channels/channel-envelope';

const application = {
  packetName: 'request',
  contentType: 'application/json',
  payload: Buffer.from('{}')
};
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
    [
      'spotSend',
      encodeSpotHeader('spotSend', 'source', spot, undefined, operation, 2, application)
    ],
    [
      'spotRequest',
      encodeSpotHeader('spotRequest', 'source', spot, 11n, operation, 2, application)
    ],
    [
      'actorSend',
      encodeActorHeader(
        'actorSend',
        actor,
        undefined,
        undefined,
        undefined,
        operation,
        2,
        application
      )
    ],
    [
      'actorRequest',
      encodeActorHeader('actorRequest', actor, 12n, undefined, undefined, operation, 2, application)
    ]
  ] as const;
  for (const [command, head] of cases) {
    const parts = encodeServiceWireFields([head, application.payload]);
    const { record: decoded } = decodeRouteMeshRecord(parts, command.endsWith('Request'));
    assert.equal(decoded.wire.command, command);
    assert.equal(decoded.payload!.buffer, parts[0].buffer);
    assert.equal(decoded.payload!.byteOffset, parts[0].byteOffset + 5 + head.length);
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

test('Spot request retains application metadata, operation and Follow hop through v2 framing', () => {
  const channel = encodeChannelEnvelopePartsAtDeadline(
    ZLinkChannelMessageKind.Request,
    'mesh',
    'Request',
    {},
    undefined,
    undefined,
    undefined,
    'request-id',
    false,
    new Map([['trace', 'java']])
  );
  let multipart: Buffer;
  try {
    multipart = encodeMultipartPayload(
      channel.map((part) =>
        typeof part === 'string' || part instanceof Uint8Array ? part : part.data()
      )
    );
  } finally {
    closeMessages(channel);
  }
  const descriptor = {
    packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
    contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
  };
  const head = encodeSpotHeader('spotRequest', 'source', spot, 13n, operation, 2, descriptor);
  const parts = encodeServiceWireFields([head, multipart]);
  const { record: ingress } = decodeRouteMeshRecord(parts, true);
  assert.equal(ingress.payload!.buffer, parts[0].buffer);
  assert.equal(ingress.payload!.byteOffset, parts[0].byteOffset + 5 + head.length);
  const body = ingress.wire.spotRequest as ServiceWireValue;
  const request = decodeStatefulHeader(ingress.wire);
  assert.equal(request.kind, 'spotRequest');
  if (request.kind !== 'spotRequest') return assert.fail('Expected Spot request.');
  assert.deepEqual(request.operation, operation);
  assert.equal(request.messageFollowHopCount, 2);
  assert.equal(Object.hasOwn(body, 'remainingDeadlineMs'), false);
  assert.deepEqual(encodeServiceRecord('spotRequest', body), head);
  const [channelHead, payload] = decodeMultipartParts(
    serviceApplicationPayload(body, ingress.payload!).payload,
    (part) => Buffer.from(part)
  );
  const metadata = decodeChannelHeaderRecord(channelHead!).metadata;
  assert.ok(Array.isArray(metadata));
  assert.deepEqual(
    metadata.map(({ key, value }) => ({ key, value })),
    [{ key: 'trace', value: 'java' }]
  );
  assert.deepEqual(payload, Buffer.from('{}'));
});

test('Spot request accepts an empty declared payload and rejects a surplus Core part', () => {
  const head = encodeSpotHeader('spotRequest', 'source', spot, 13n, operation, 2, application);
  const empty = decodeRouteMeshRecord(encodeServiceWireFields([head]), true);
  assert.equal(empty.record.payload!.byteLength, 0);
  assert.throws(
    () =>
      decodeRouteMeshRecord(
        [...encodeServiceWireFields([head, application.payload]), Buffer.alloc(0)],
        true
      ),
    ServiceWireParseError
  );
});
