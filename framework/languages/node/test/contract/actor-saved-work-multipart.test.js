const { readSavedWork: readFrozenRecord } = require('./helpers/relocation-stream');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const {
  decodeQueuedHandoffPacket,
  encodeHandoffQueuedMessages
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  encodeServiceWireFrozenActorApplicationRecord
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  encodeStreamHeader,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');

test('restores a C++ and Java multipart Actor request with its original reply fence', () => {
  const header = Buffer.from(
    encodeStreamHeader({
      kind: ZLinkStreamMessageKind.Request,
      codec: ZLinkStreamCodec.Json,
      flags: ZLinkStreamHeaderFlags.None,
      requestSeq: 3n,
      name: 'UserSpotProbeReq',
      metadata: new Map()
    })
  );
  const body = Buffer.from('{"marker":"entry-join-probe"}');
  const source = {
    nodeRid: 'caller',
    nodeGeneration: 41n,
    ownerId: 'caller-owner',
    leaseGeneration: 43n
  };
  const target = {
    actorId: 'actor-1',
    nodeRid: 'previous-actor-node',
    objectGeneration: 7n,
    nodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n
  };
  const operationId = { high: 19n, low: 23n };
  const record = encodeServiceWireFrozenActorApplicationRecord({
    source,
    target,
    operationId,
    replyRouteId: 29n,
    payload: {
      packetName: 'ZLinkFrameworkMultipart',
      contentType: 'application/x-zlink-multipart',
      bytes: encodeMultipartPayload([header, body])
    }
  });
  assert.ok(record.wire.body.case_10);

  const packet = decodeQueuedHandoffPacket(
    { sequence: 2n, payload: record },
    'previous-actor-owner'
  );
  assert.equal(packet.index, 1);
  assert.equal(packet.returnResponse, true);
  assert.deepEqual(Buffer.from(packet.header, 'base64'), header);
  assert.deepEqual(Buffer.from(packet.payload, 'base64'), body);
  assert.equal(packet.source.replyRouteId, '29');
  assert.deepEqual(packet.messageFollowOrigin.originalOperation, operationId);
  assert.equal(packet.messageFollowOrigin.originalReplyRouteId, 29n);
  assert.deepEqual(packet.messageFollowOrigin.requestSource, source);
  assert.equal(packet.messageFollowContext.targetOwner.ownerId, 'previous-actor-owner');
  assert.equal(packet.messageFollowContext.targetOwner.authorityOwnerGeneration, '13');

  const [legacy] = encodeHandoffQueuedMessages([packet]);
  const legacyRecord = encodeServiceWireFrozenActorApplicationRecord({
    source,
    target,
    operationId,
    replyRouteId: 29n,
    payload: {
      packetName: '__zlink.actor.handoff.accepted',
      contentType: 'application/json',
      bytes: legacy.payload
    }
  });
  for (const saved of [legacy, { ...legacy, payload: legacyRecord }]) {
    const restored = decodeQueuedHandoffPacket(saved);
    assert.deepEqual(restored.source, packet.source);
    assert.equal(restored.header, packet.header);
    assert.equal(restored.payload, packet.payload);
    assert.deepEqual(restored.messageFollowContext, packet.messageFollowContext);
  }
});

function readSavedWork(producer, sequence) {
  // The original producer's v1 bytes supply the preserved multipart frame.
  // libprotoc 3.21.12 encoded the same fences with the v0.1.8 wire schema.
  const fixture = (suffix) => Buffer.from(
    readFileSync(path.join(__dirname, 'fixtures', `actor-saved-work-${producer}${suffix}.hex`), 'utf8').trim(),
    'hex'
  );
  const v1 = fixture('.v1');
  const frozen = readFrozenRecord(fixture(''));
  assert.deepEqual(Buffer.from(frozen.rawPayload), v1.subarray(-frozen.rawPayload.length));
  return decodeQueuedHandoffPacket({ sequence, payload: frozen }, 'previous-actor-owner');
}

test('replays the stream frame and reply route from the .NET Actor journal migrated to v2', () => {
  const packet = readSavedWork('dotnet', 9n);
  assert.equal(packet.index, 8);
  assert.equal(packet.returnResponse, true);
  assert.deepEqual(
    Buffer.from(packet.header, 'base64'),
    Buffer.from(
      'f202010900000000000000470b67616d652e6c6f6f6b75700d636f7272656c6174696f6e2d31',
      'hex'
    )
  );
  assert.deepEqual(Buffer.from(packet.payload, 'base64'), Buffer.from([1, 2, 3, 4]));
  assert.deepEqual(packet.messageFollowOrigin.originalOperation, {
    high: 0x1122334455667788n,
    low: 0x99aabbccddeeff00n
  });
  assert.equal(packet.source.replyRouteId, '73');
  assert.equal(packet.messageFollowOrigin.originalReplyRouteId, 73n);
  assert.equal(packet.messageFollowContext.operationId, '112233445566778899aabbccddeeff00');
  assert.equal(
    packet.messageFollowContext.payloadChecksumSha256,
    'e8fd1e7fdfc1f1c0fca66df0a5908e3040e5b72ece6081cbc93f7f882c84d72d'
  );
});

test('restores the original routing fences and follow hop from the .NET Actor journal migrated to v2', () => {
  const packet = readSavedWork('dotnet', 9n);
  const origin = packet.messageFollowOrigin;
  const context = packet.messageFollowContext;
  assert.deepEqual(
    { requester: origin.requestSource, target: origin.target, hopCount: context.hopCount },
    {
      requester: {
        nodeRid: 'source-node',
        nodeGeneration: 37n,
        ownerId: 'source-owner',
        leaseGeneration: 41n
      },
      target: {
        actor: { actorId: 'actor-1', generation: 17n, nodeRid: 'target-node' },
        targetNodeGeneration: 23n,
        authorityOwnerGeneration: 29n,
        ownerLeaseGeneration: 31n
      },
      hopCount: 2
    }
  );
});

test('restores the migrated C++ Actor saved work with its original routing fences', () => {
  const packet = readSavedWork('cpp', 3n);
  assert.equal(packet.index, 2);
  assert.equal(packet.returnResponse, true);
  assert.deepEqual(
    Buffer.from(packet.header, 'base64'),
    Buffer.from('f2020101000000000000000303637070', 'hex')
  );
  assert.deepEqual(Buffer.from(packet.payload, 'base64'), Buffer.from('{}'));
  assert.deepEqual(packet.messageFollowOrigin.originalOperation, { high: 11n, low: 12n });
  assert.equal(packet.messageFollowOrigin.originalReplyRouteId, 45n);
  assert.deepEqual(packet.messageFollowOrigin.requestSource, {
    nodeRid: 'cpp',
    nodeGeneration: 9n,
    ownerId: 'cpp-source',
    leaseGeneration: 7n
  });
  assert.deepEqual(packet.messageFollowOrigin.target, {
    actor: { actorId: 'target-actor', generation: 4n, nodeRid: 'tgt' },
    targetNodeGeneration: 5n,
    authorityOwnerGeneration: 6n,
    ownerLeaseGeneration: 7n
  });
  assert.equal(packet.messageFollowContext.hopCount, 0);
});
