import { goldenPath } from '../../scripts/wire-paths';
import assert from 'node:assert/strict';
import { SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE } from '../../packages/framework/src/runtime/foundation/service-wire-constants.generated';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import {
  decodeCanonicalActorJoinRecoverySavedWork,
  encodeCanonicalActorJoinRecoverySavedWork,
  type CanonicalActorJoinRecoveryRequest
} from '../../packages/framework/src/runtime/foundation/actor-join-recovery-codec';
import {
  decodeFrozenSavedWork,
  encodeFrozenSavedWork,
  decodeStatefulHeader,
  encodeActorCreateHeader,
  encodeUserSpotCloseHeader,
  encodeUserSpotCreateHeader,
  type ServiceStatefulWireRecord
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  decodeServiceWireRecord,
  parseServiceWireMessage
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';

interface GoldenFixture {
  readonly canonical: readonly { name: string; framesHex: readonly string[] }[];
  readonly reject?: readonly { name: string; framesHex: readonly string[] }[];
}

function golden(name: string): GoldenFixture {
  return JSON.parse(readFileSync(goldenPath(`${name}-v2.json`), 'utf8'));
}

function handCommandRoundTrip(decoded: ServiceStatefulWireRecord): Buffer {
  switch (decoded.kind) {
    case 'userSpotCreate':
      return encodeUserSpotCreateHeader(decoded);
    case 'userSpotClose':
      return encodeUserSpotCloseHeader(decoded);
    case 'actorCreate':
      return encodeActorCreateHeader(decoded);
    default:
      throw new Error(`Unexpected stateful command kind '${decoded.kind}'.`);
  }
}

for (const name of ['user-spot-create', 'user-spot-close', 'actor-create']) {
  const fixture = golden(name);
  for (const entry of fixture.canonical) {
    test(`Creation wire: ${entry.name}`, () => {
      const parts = entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
      const { value } = decodeServiceWireRecord(parts);
      const projection = decodeStatefulHeader(value);
      assert.deepEqual(handCommandRoundTrip(projection), parts[0]);
      if (projection.kind === 'userSpotCreate' || projection.kind === 'actorCreate') {
        assert.equal(projection.reservation.pendingCapacityDelta, 9);
      } else {
        assert.equal(projection.kind, 'userSpotClose');
      }
    });
  }
  for (const entry of fixture.reject ?? []) {
    test(`Creation wire rejects ${entry.name}`, () => {
      assert.throws(() => decodeServiceWireRecord(entry.framesHex.map((hex) => Buffer.from(hex, 'hex'))));
    });
  }
}

function goldenRecoveryRequest(): CanonicalActorJoinRecoveryRequest {
  return {
    actorId: 'actor-a',
    actorType: 'sample.Actor',
    handoffId: '00112233445566778899aabbccddeeff',
    sourceSpotId: 'source-spot',
    sourceNodeRid: 'src',
    actorGeneration: 7n,
    actorAuthorityOwnerGeneration: 11n,
    actorNodeGeneration: 13n,
    expectedOwnerLeaseGeneration: 17n,
    relocationId: '00112233445566778899aabbccddeeff',
    relocationContentType: 'application/vnd.zlink.actor-relocation.snapshot',
    requestContentType: 'application/json',
    request: Buffer.from('{}'),
    targetSpotId: 'target-spot',
    targetNodeRid: 'dst',
    targetNodeGeneration: 19n,
    targetSpotGeneration: 23n,
    targetAuthorityOwnerGeneration: 12n,
    targetSpotAuthorityOwnerGeneration: 29n,
    coordinator: {
      ownerId: 'owner-a',
      leaseGeneration: 17n,
      nodeRid: 'src',
      nodeGeneration: 13n,
      expectedAuthorityStoreVersion: 'store-v1'
    },
    operationId: { high: 31n, low: 37n },
    completionRequested: true,
    replyContentType: 'application/json',
    reply: Buffer.from('[]')
  };
}

test('ZLJR keeps absent reply metadata with a deferred completion operation', () => {
  const { replyContentType: _replyContentType, ...input } = goldenRecoveryRequest();
  input.reply = Buffer.alloc(0);
  const recovery = decodeCanonicalActorJoinRecoverySavedWork(
    encodeCanonicalActorJoinRecoverySavedWork(input)
  );
  assert.ok(recovery);
  assert.equal(recovery.replyContentType, undefined);
  assert.deepEqual(recovery.operationId, input.operationId);
  assert.equal(recovery.completionRequested, true);
  assert.equal(recovery.reply.byteLength, 0);
});

test('ZLJR preserves the fixed outer profile for a typed Join reply', () => {
  const input = {
    ...goldenRecoveryRequest(),
    replyContentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
  };
  const recovery = decodeCanonicalActorJoinRecoverySavedWork(
    encodeCanonicalActorJoinRecoverySavedWork(input)
  );
  assert.ok(recovery);
  assert.equal(recovery.replyContentType, SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE);
  assert.deepEqual(recovery.reply, input.reply);
});

test('deferred Actor Join recovery matches the case-15 v2 golden', () => {
  const entry = golden('zljr').canonical[0]!;
  const payload = Buffer.from(entry.framesHex[1]!, 'hex');
  const header = parseServiceWireMessage('RelocationRecordHeader', Buffer.from(entry.framesHex[0]!, 'hex'));
  const { record } = header.savedWork as { record: Record<string, unknown> };
  const encoded = encodeCanonicalActorJoinRecoverySavedWork(goldenRecoveryRequest());
  assert.deepEqual(encoded, encodeFrozenSavedWork(record, payload));
  const recovery = decodeCanonicalActorJoinRecoverySavedWork(encoded);
  assert.ok(recovery);
  assert.equal(recovery.request.actorId, 'actor-a');
  assert.deepEqual(recovery.request.request, Buffer.from('{}'));
  assert.deepEqual(recovery.reply, Buffer.from('[]'));
  assert.throws(() => decodeCanonicalActorJoinRecoverySavedWork(encoded.subarray(0, -1)));
  const { record: frozen } = decodeFrozenSavedWork(encoded);
  const body = frozen.body as { joinRelocationSavedWork: Record<string, unknown> };
  const missingOperation = { ...body.joinRelocationSavedWork, operation: undefined };
  assert.throws(() => decodeCanonicalActorJoinRecoverySavedWork(encodeFrozenSavedWork({
    ...frozen, body: { joinRelocationSavedWork: missingOperation }
  }, payload)));
});

test('Actor Join recovery round-trips request and reply above 1 MiB', () => {
  const request = Buffer.alloc(1024 * 1024 + 1, 0x5a);
  const reply = Buffer.alloc(1024 * 1024 + 1, 0xa5);
  const restored = decodeCanonicalActorJoinRecoverySavedWork(encodeCanonicalActorJoinRecoverySavedWork({
    ...goldenRecoveryRequest(), request, reply
  }));
  assert.deepEqual(restored?.request.request, request);
  assert.deepEqual(restored?.reply, reply);
});

test('Case 15 rejects an all-zero or absent operation without completion', () => {
  const input = {
    ...goldenRecoveryRequest(), operationId: { high: 0n, low: 0n }, completionRequested: false
  };
  assert.throws(() => encodeCanonicalActorJoinRecoverySavedWork(input));
  const { operationId: _missing, ...missingOperation } = input;
  assert.throws(() => encodeCanonicalActorJoinRecoverySavedWork(
    missingOperation as CanonicalActorJoinRecoveryRequest
  ));
});

test('Case 15 encodes an operation with no completion in the v2 golden', () => {
  const entry = golden('zljr').canonical.find(({ name }) =>
    name === 'nodeFrozenActorJoinRecoveryWithoutCompletion'
  )!;
  const payload = Buffer.from(entry.framesHex[1]!, 'hex');
  const header = parseServiceWireMessage('RelocationRecordHeader', Buffer.from(entry.framesHex[0]!, 'hex'));
  const { record } = header.savedWork as { record: Record<string, unknown> };
  const input = { ...goldenRecoveryRequest(), completionRequested: false };
  const encoded = encodeCanonicalActorJoinRecoverySavedWork(input);
  assert.deepEqual(encoded, encodeFrozenSavedWork(record, payload));
  const recovery = decodeCanonicalActorJoinRecoverySavedWork(encoded);
  assert.deepEqual(recovery?.operationId, input.operationId);
  assert.equal(recovery?.completionRequested, false);
});
