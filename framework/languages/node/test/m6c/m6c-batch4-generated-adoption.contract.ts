import {
  encodeSavedWork,
  frameSavedWork,
  readRelocationStream,
  readSavedWork,
  savedWorkStream
} from './relocation-stream-fixture';
import { encodeServiceRelocationEnvelope } from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import type { ServiceWireFrozenRecord } from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import { goldenPath } from '../../scripts/wire-paths';
import assert from 'node:assert/strict';
import { SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { Reader, Writer } from 'protobufjs/minimal';
import {
  projectCanonicalActorJoinRecovery,
  captureCanonicalActorJoinRecoverySavedWork,
  type CanonicalActorJoinRecoveryRequest
} from '../../packages/framework/src/runtime/foundation/actor-join-recovery-codec';
import {
  decodeStatefulHeader,
  encodeActorCreateHeader,
  encodeUserSpotCloseHeader,
  encodeUserSpotCreateHeader,
  type ServiceStatefulWireRecord
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  decodeServiceWireRecord,
  encodeServiceWireFields,
  encodeServiceWireMessage,
  parseServiceWireMessage,
  ServiceWireParseError,
  ServiceWireValidationError
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';

interface GoldenFixture {
  readonly canonical: readonly { name: string; framesHex: readonly string[] }[];
  readonly reject?: readonly {
    name: string;
    framesHex: readonly string[];
    layer: 'parse' | 'validator';
    rule?: string;
  }[];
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

const rejectedCreationFields: Readonly<Record<string, string>> = {
  'user-spot-create:zeroCorrelation': 'userSpotCreate.correlation',
  'user-spot-create:missingTargetNodeRid': 'userSpotCreate.targetNodeRid',
  'user-spot-create:zeroTargetNodeGeneration': 'userSpotCreate.targetNodeGeneration',
  'user-spot-create:missingPayloadDescriptor': 'userSpotCreate.payloadDescriptor',
  'user-spot-close:zeroTargetNodeGeneration': 'userSpotClose.target.targetNodeGeneration',
  'actor-create:zeroOperationId': 'actorCreate.operation',
  'actor-create:missingTargetNodeRid': 'actorCreate.targetNodeRid',
  'actor-create:zeroTargetNodeGeneration': 'actorCreate.targetNodeGeneration',
  'actor-create:missingPayloadDescriptor': 'actorCreate.payloadDescriptor'
};

for (const name of ['user-spot-create', 'user-spot-close', 'actor-create']) {
  const fixture = golden(name);
  for (const entry of fixture.canonical) {
    test(`Creation wire: ${entry.name}`, () => {
      const parts = entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
      const { value } = decodeServiceWireRecord(encodeServiceWireFields(parts));
      const projection = decodeStatefulHeader(value);
      assert.deepEqual(handCommandRoundTrip(projection), parts[0]);
      if (projection.kind === 'userSpotCreate' || projection.kind === 'actorCreate') {
        assert.equal(projection.targetNodeGeneration > 0n, true);
      } else {
        assert.equal(projection.kind, 'userSpotClose');
      }
    });
  }
  for (const entry of fixture.reject ?? []) {
    test(`Creation wire rejects ${entry.name}`, () => {
      assert.throws(
        () =>
          decodeServiceWireRecord(
            encodeServiceWireFields(entry.framesHex.map((hex) => Buffer.from(hex, 'hex')))
          ),
        (error: unknown) => {
          if (entry.layer === 'parse') return error instanceof ServiceWireParseError;
          const field = rejectedCreationFields[`${name}:${entry.name}`];
          assert.ok(field);
          return (
            error instanceof ServiceWireValidationError &&
            error.rule === entry.rule &&
            error.field === field
          );
        }
      );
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

function writeRecovery(input: CanonicalActorJoinRecoveryRequest): Buffer {
  return encodeServiceRelocationEnvelope(
    {
      aggregateId: '00000000-0000-0000-0000-000000000001',
      aggregateGeneration: 1n,
      participants: [
        {
          key: 'actor:actor',
          objectKind: 'actor',
          stableType: 'actor',
          objectGeneration: 1n,
          authorityOwnerGeneration: 1n,
          applicationStatePresent: false,
          applicationState: Buffer.alloc(0),
          boundSessionState: Buffer.alloc(0),
          queuedMessages: [
            { sequence: 1n, payload: captureCanonicalActorJoinRecoverySavedWork(input) }
          ],
          timers: []
        }
      ],
      memberships: []
    },
    0n
  );
}

function roundTripRecovery(input: CanonicalActorJoinRecoveryRequest) {
  const queued = readRelocationStream(writeRecovery(input), 1n).participants[0]!.queuedMessages[0]!;
  return projectCanonicalActorJoinRecovery(queued.payload as ServiceWireFrozenRecord);
}

test('ZLJR keeps absent reply metadata with a deferred completion operation', () => {
  const { replyContentType: _replyContentType, ...input } = goldenRecoveryRequest();
  input.reply = Buffer.alloc(0);
  const recovery = roundTripRecovery(input);
  assert.ok(recovery);
  assert.equal(recovery.replyContentType, undefined);
  assert.deepEqual(recovery.operationId, input.operationId);
  assert.equal(recovery.completionRequested, true);
  assert.equal(recovery.reply.byteLength, 0);
});

for (const reply of [Buffer.from('[]'), Buffer.alloc(0)]) {
  test(`ZLJR preserves the fixed outer profile for a ${reply.byteLength}-byte Join reply`, () => {
    const recovery = roundTripRecovery({
      ...goldenRecoveryRequest(),
      replyContentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
      reply
    });
    assert.ok(recovery);
    assert.equal(recovery.replyContentType, SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE);
    assert.deepEqual(recovery.reply, reply);
  });
}

test('deferred Actor Join recovery matches the case-15 v2 golden', () => {
  const entry = golden('zljr').canonical[0]!;
  const head = Buffer.from(entry.framesHex[0]!, 'hex');
  const payload = Buffer.from(entry.framesHex[1]!, 'hex');
  const framed = frameSavedWork(head, payload);
  assert.deepEqual(writeRecovery(goldenRecoveryRequest()), savedWorkStream(framed));
  const incoming = readSavedWork(framed);
  const recovery = projectCanonicalActorJoinRecovery(incoming);
  assert.ok(recovery);
  assert.equal(recovery.request.actorId, 'actor-a');
  assert.deepEqual(recovery.request.request, Buffer.from('{}'));
  assert.deepEqual(recovery.reply, Buffer.from('[]'));
  assert.equal(recovery.request.request.buffer, incoming.rawPayload!.buffer);
  assert.equal(recovery.reply.buffer, incoming.rawPayload!.buffer);
  assert.throws(() => readSavedWork(framed.subarray(0, -1)), {
    name: 'ServiceWireValidationError'
  });
  const frozen = incoming.wire;
  const body = frozen.body as { joinRelocationSavedWork: Record<string, unknown> };
  const missingOperation = { ...body.joinRelocationSavedWork, operation: undefined };
  assert.throws(
    () =>
      readSavedWork(
        encodeSavedWork(
          {
            ...frozen,
            body: { joinRelocationSavedWork: missingOperation }
          },
          payload
        )
      ),
    { name: 'ServiceWireValidationError', field: /operation$/u }
  );

  const badSource = {
    ...frozen,
    source: {
      case_1: {
        ...(frozen.source as { case_1: object }).case_1,
        sourceOwnerLeaseGeneration: 18n
      }
    }
  };
  assert.throws(() => readSavedWork(encodeSavedWork(badSource, payload)), {
    name: 'ServiceWireValidationError',
    rule: 'join-relocation-attachment',
    field: 'source'
  });

  const attachment = parseServiceWireMessage('JoinRelocationSavedWorkPayload', payload);
  const noMetadata = encodeServiceWireMessage('JoinRelocationSavedWorkPayload', {
    ...attachment,
    metadata: undefined
  });
  assert.throws(() => readSavedWork(encodeSavedWork(frozen, noMetadata)), {
    name: 'ServiceWireValidationError',
    field: 'attachment.metadata'
  });
});

test('saved work keeps received FrozenRecord bytes when protobuf skips an unknown field', () => {
  const [headHex, payloadHex] = golden('zljr').canonical[0]!.framesHex;
  const head = Reader.create(Buffer.from(headHex!, 'hex'));
  assert.equal(head.uint32(), 8);
  const payloadLength = head.uint32();
  assert.equal(head.uint32(), 34);
  const entry = Reader.create(head.bytes());
  assert.equal(entry.uint32(), 8);
  const participantId = entry.uint32();
  assert.equal(entry.uint32(), 16);
  const order = entry.uint32();
  assert.equal(entry.uint32(), 26);
  const original = entry.bytes();
  const extended = Buffer.concat([
    original,
    Writer.create()
      .uint32(127 << 3)
      .uint32(1)
      .finish()
  ]);
  const extendedEntry = Writer.create()
    .uint32(8)
    .uint32(participantId)
    .uint32(16)
    .uint32(order)
    .uint32(26)
    .bytes(extended)
    .finish();
  const extendedHead = Writer.create()
    .uint32(8)
    .uint32(payloadLength)
    .uint32(34)
    .bytes(extendedEntry)
    .finish();
  const payload = Buffer.from(payloadHex!, 'hex');
  const ordinary = readSavedWork(frameSavedWork(head.buf, payload));
  const received = readSavedWork(frameSavedWork(extendedHead, payload));
  assert.deepEqual(received.wire, ordinary.wire);
  assert.deepEqual(Buffer.from(received.recordBytes!), extended);
  assert.deepEqual(Buffer.from(received.rawPayload!), payload);
});

test('Actor Join recovery round-trips request and reply above 1 MiB', () => {
  const request = Buffer.alloc(1024 * 1024 + 1, 0x5a);
  const reply = Buffer.alloc(1024 * 1024 + 1, 0xa5);
  const restored = roundTripRecovery({ ...goldenRecoveryRequest(), request, reply });
  assert.deepEqual(restored?.request.request, request);
  assert.deepEqual(restored?.reply, reply);
});

test('Case 15 rejects an all-zero or absent operation without completion', () => {
  const input = {
    ...goldenRecoveryRequest(),
    operationId: { high: 0n, low: 0n },
    completionRequested: false
  };
  assert.throws(() => writeRecovery(input), {
    name: 'ServiceWireValidationError',
    field: /operation$/u
  });
  const captured = captureCanonicalActorJoinRecoverySavedWork(input);
  assert.throws(() => readSavedWork(encodeSavedWork(captured.wire, captured.rawPayload!)), {
    name: 'ServiceWireValidationError',
    field: /operation$/u
  });
  const { operationId: _missing, ...missingOperation } = input;
  assert.throws(() => writeRecovery(missingOperation as CanonicalActorJoinRecoveryRequest), {
    name: 'ServiceWireValidationError',
    field: /operation$/u
  });
});

test('Case 15 encodes an operation with no completion in the v2 golden', () => {
  const entry = golden('zljr').canonical.find(
    ({ name }) => name === 'nodeFrozenActorJoinRecoveryWithoutCompletion'
  )!;
  const framed = frameSavedWork(
    Buffer.from(entry.framesHex[0]!, 'hex'),
    Buffer.from(entry.framesHex[1]!, 'hex')
  );
  const input = { ...goldenRecoveryRequest(), completionRequested: false };
  assert.deepEqual(writeRecovery(input), savedWorkStream(framed));
  const recovery = projectCanonicalActorJoinRecovery(readSavedWork(framed));
  assert.deepEqual(recovery?.operationId, input.operationId);
  assert.equal(recovery?.completionRequested, false);
});
