import { goldenPath } from '../../scripts/wire-paths';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import {
  computeBoundaryChecksum,
  crc32c
} from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import {
  decodeAuthorityRelocationState,
  encodeAuthorityRelocationState
} from '../../packages/framework/src/runtime/protocol/service_wire_codec.generated';
import {
  decodeMaintenanceRelocationControl,
  decodeSessionRelocationRoute,
  decodeSessionRelocationSeal,
  decodeSessionRelocationSealed,
  decodeStatefulReply,
  encodeMaintenanceRelocationControl,
  encodeSessionRelocationRoute,
  encodeSessionRelocationSeal,
  encodeSessionRelocationSealed,
  encodeStatefulReply,
  serviceSessionRelocationIdentityKey,
  type ServiceMaintenanceRelocationControl,
  type ServiceSessionRelocationRoute,
  type ServiceSessionRelocationSeal,
  type ServiceSessionRelocationSealed
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  decodeRelocationCutover34,
  decodeRelocationData31,
  decodeRelocationFailed53,
  decodeRelocationPrepare40,
  decodeRelocationReady30,
  decodeRelocationState52,
  decodeSessionRelocationRoute44,
  decodeSessionRelocationSeal42,
  decodeSessionRelocationSealed43,
  encodeRelocationCutover34,
  encodeRelocationData31,
  encodeRelocationFailed53,
  encodeRelocationPrepare40,
  encodeRelocationReady30,
  encodeRelocationState52,
  encodeSessionRelocationRoute44,
  encodeSessionRelocationSeal42,
  encodeSessionRelocationSealed43
} from '../../packages/framework/src/runtime/protocol/service_wire_pilot_codec.generated';
import {
  restoreRelocationAdapterState,
  type ZLinkRelocationStateAdapterLike
} from '../../packages/framework/src/runtime/host/relocation-state-adapter';
import { effectiveActorJoinChunkLimitBytes } from '../../packages/framework/src/runtime/host/relocation-direct-transfer';

const wireRegressions = JSON.parse(
  readFileSync(goldenPath('canonical-wire-regressions-v1.json'), 'utf8')
);

test('canonical wire regressions preserve target version and checksum input', () => {
  const target = wireRegressions.A;
  const bytes = Buffer.from(target.hex, 'hex');
  const decoded = decodeRelocationPrepare40(bytes);
  assert.equal(decoded.applicationVersion, 8n);
  assert.deepEqual(Buffer.from(encodeRelocationPrepare40(decoded)), bytes);

  const context = {
    effectiveCompleteMessageBytes: 4294967295,
    effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: 4294966774
  };
  for (const [index, record] of wireRegressions.B.records.entries()) {
    const payload = Buffer.from(record.payloadHex, 'hex');
    const state = decodeAuthorityRelocationState(payload, context);
    assert.equal(state.hasRelocation, 'true');
    if (state.hasRelocation === 'true') {
      assert.equal(state.phase, index === 0 ? 'preparing' : 'captured');
      assert.equal(
        state.relocationChecksumCrc32c,
        wireRegressions.B.expected.relocationChecksumCrc32c
      );
    }
    assert.deepEqual(Buffer.from(encodeAuthorityRelocationState(state, context)), payload);
  }

  const inventory = wireRegressions.E.expected;
  const rootInput = Buffer.from(inventory.rootDigestInputJcsHex, 'hex');
  assert.equal(createHash('sha256').update(rootInput).digest('hex'), inventory.digestSha256);
  assert.equal(inventory.sourceInventorySha256, inventory.digestSha256);

  const boundary = wireRegressions.H;
  const frozen = Buffer.concat(
    boundary.frozenRecordHex.map((hex: string) => Buffer.from(hex, 'hex'))
  );
  assert.equal(frozen.toString('hex'), boundary.checksumInputHex);
  assert.equal(boundary.frozenRecordHex.length, boundary.expected.boundaryRecordCount);
  assert.equal(crc32c(frozen), boundary.expected.boundaryChecksumCrc32c);
  assert.notEqual(
    crc32c(Buffer.from(boundary.rejected.reorderedChecksumInputHex, 'hex')),
    crc32c(frozen)
  );
  assert.notEqual(
    crc32c(Buffer.from(boundary.rejected.framedChecksumInputHex, 'hex')),
    crc32c(frozen)
  );
});

test('boundary checksum matches golden H frozen records in relay order', () => {
  const boundary = wireRegressions.H;
  const records = boundary.frozenRecordHex.map((hex: string) => ({
    frozenRecord: { canonicalBytes: Buffer.from(hex, 'hex') }
  }));

  assert.equal(records.length, boundary.expected.boundaryRecordCount);
  assert.equal(computeBoundaryChecksum(records), boundary.expected.boundaryChecksumCrc32c);
});

interface GoldenEntry {
  readonly name: string;
  readonly command: number;
  readonly hex: string;
}

interface MalformedEntry extends GoldenEntry {
  readonly error: string;
}

const coordinator = {
  ownerId: 'coordinator',
  leaseGeneration: 7n,
  nodeRid: 'node-a',
  nodeGeneration: 11n,
  expectedAuthorityStoreVersion: 'store-3'
} as const;

const target = {
  nodeRid: 'node-b',
  nodeGeneration: 12n,
  ownerId: 'target-owner',
  ownerLeaseGeneration: 8n
} as const;

const relocationObject = {
  kind: 'userSpot',
  spotId: 'spot-1',
  objectGeneration: 9n,
  expectedAuthorityOwnerGeneration: 10n
} as const;

function relocationGolden(): {
  readonly canonical: readonly GoldenEntry[];
  readonly malformed: readonly MalformedEntry[];
} {
  return JSON.parse(readFileSync(goldenPath('relocation-control-v1.json'), 'utf8')) as {
    readonly canonical: readonly GoldenEntry[];
    readonly malformed: readonly MalformedEntry[];
  };
}

function sessionGolden(): readonly GoldenEntry[] {
  return (
    JSON.parse(readFileSync(goldenPath('session-relocation-barrier-v1.json'), 'utf8')) as {
      readonly canonical: readonly GoldenEntry[];
    }
  ).canonical;
}

interface ActorJoinGoldenEntry {
  readonly name: string;
  readonly command: number;
  readonly correlation: string;
  readonly decoded: {
    readonly joinResult: 'accepted' | 'rejected';
    readonly spot?: { readonly spotId: string; readonly generation: string };
    readonly membershipEpoch?: string;
    readonly receiveChunkLimitBytes?: number;
  };
  readonly hex: string;
}

interface ActorJoinMalformedEntry {
  readonly name: string;
  readonly command: number;
  readonly correlation: string;
  readonly hex: string;
  readonly error: string;
}

function actorJoinReplyGolden(): {
  readonly canonical: readonly ActorJoinGoldenEntry[];
  readonly malformed: readonly ActorJoinMalformedEntry[];
} {
  return JSON.parse(readFileSync(goldenPath('actor-join-reply-v1.json'), 'utf8')) as {
    readonly canonical: readonly ActorJoinGoldenEntry[];
    readonly malformed: readonly ActorJoinMalformedEntry[];
  };
}

function assertGoldenRoundTrip<T>(
  entry: GoldenEntry,
  expected: T,
  encode: (value: T) => Buffer,
  decode: (encoded: Uint8Array) => T
): void {
  const encoded = Buffer.from(entry.hex, 'hex');
  const decoded = decode(encoded);
  assert.deepEqual(decoded, expected, entry.name);
  assert.equal(encode(decoded).toString('hex'), entry.hex, entry.name);
  assert.throws(() => decode(encoded.subarray(0, -1)));

  const forbiddenFlag = Buffer.from(encoded);
  forbiddenFlag[4] = 1;
  assert.throws(() => decode(forbiddenFlag));
}

function generatedRelocationRoundTrip(entry: GoldenEntry): Buffer {
  const encoded = Buffer.from(entry.hex, 'hex');
  switch (entry.command) {
    case 30:
      return Buffer.from(encodeRelocationReady30(decodeRelocationReady30(encoded)));
    case 31:
      return Buffer.from(encodeRelocationData31(decodeRelocationData31(encoded)));
    case 34:
      return Buffer.from(encodeRelocationCutover34(decodeRelocationCutover34(encoded)));
    case 40:
      return Buffer.from(encodeRelocationPrepare40(decodeRelocationPrepare40(encoded)));
    case 52:
      return Buffer.from(encodeRelocationState52(decodeRelocationState52(encoded)));
    case 53:
      return Buffer.from(encodeRelocationFailed53(decodeRelocationFailed53(encoded)));
    default:
      throw new Error(`Unexpected relocation command '${entry.command}'.`);
  }
}

function generatedRelocationDecode(entry: GoldenEntry): void {
  const encoded = Buffer.from(entry.hex, 'hex');
  switch (entry.command) {
    case 30:
      decodeRelocationReady30(encoded);
      return;
    case 31:
      decodeRelocationData31(encoded);
      return;
    case 34:
      decodeRelocationCutover34(encoded);
      return;
    case 40:
      decodeRelocationPrepare40(encoded);
      return;
    case 52:
      decodeRelocationState52(encoded);
      return;
    case 53:
      decodeRelocationFailed53(encoded);
      return;
    default:
      throw new Error(`Unexpected relocation command '${entry.command}'.`);
  }
}

test('batch-3 relocation hand/generated codecs are byte-equal on canonical goldens and reject the same malformed goldens', () => {
  const golden = relocationGolden();
  for (const entry of golden.canonical) {
    const encoded = Buffer.from(entry.hex, 'hex');
    const hand = encodeMaintenanceRelocationControl(decodeMaintenanceRelocationControl(encoded));
    assert.equal(hand.toString('hex'), entry.hex, `hand:${entry.name}`);
    assert.equal(
      generatedRelocationRoundTrip(entry).toString('hex'),
      entry.hex,
      `generated:${entry.name}`
    );
    assert.deepEqual(hand, generatedRelocationRoundTrip(entry), entry.name);
  }
  for (const entry of golden.malformed) {
    assert.throws(
      () => decodeMaintenanceRelocationControl(Buffer.from(entry.hex, 'hex')),
      Error,
      `hand:${entry.name}`
    );
    assert.throws(() => generatedRelocationDecode(entry), Error, `generated:${entry.name}`);
  }
});

test('commands 30, 31, 34, 40, 52, and 53 match the shared golden vectors', () => {
  const golden = relocationGolden();
  const entries = golden.canonical;
  const dataEntry = entries.find((entry) => entry.name === 'relocationDataPostCaptureIngress');
  assert.ok(dataEntry);
  const base = {
    relocation: { high: 4n, low: 5n },
    targetAttemptGeneration: 6n,
    coordinator
  } as const;
  const values: readonly ServiceMaintenanceRelocationControl[] = [
    { kind: 'ready', ...base, target, object: relocationObject, senderRole: 'target' },
    {
      kind: 'failed',
      ...base,
      target,
      object: relocationObject,
      senderRole: 'target',
      failureCode: 35
    },
    decodeMaintenanceRelocationControl(Buffer.from(dataEntry.hex, 'hex')),
    {
      kind: 'cutover',
      ...base,
      senderRole: 'source',
      object: relocationObject,
      boundaryRecordCount: 3n,
      boundaryChecksumCrc32c: 0xe3069283
    },
    {
      kind: 'prepare',
      deadlineUnixMs: 1700000000000n,
      ...base,
      target,
      initiatorRole: 'source',
      object: relocationObject,
      sourceNodeRid: 'node-a',
      sourceNodeGeneration: 11n,
      payloadTotalLength: 24n,
      payloadChunkCount: 2,
      payloadChecksumCrc32c: 0x29bc8795,
      applicationVersion: 1n
    },
    {
      kind: 'state',
      ...base,
      senderRole: 'source',
      object: relocationObject,
      chunkOrdinal: 0,
      chunkData: Buffer.from('000102030405060708090a0b0c0d0e0f', 'hex')
    },
    {
      kind: 'state',
      ...base,
      senderRole: 'source',
      object: relocationObject,
      chunkOrdinal: 1,
      chunkData: Buffer.from('1011121314151617', 'hex')
    }
  ];

  assert.deepEqual(
    entries.map((entry) => entry.command),
    [30, 53, 31, 34, 40, 52, 52]
  );
  assert.deepEqual(
    entries.map((entry) => entry.name),
    [
      'relocationReady',
      'relocationFailed',
      'relocationDataPostCaptureIngress',
      'relocationCutover',
      'relocationPrepareRestore',
      'relocationStateChunk',
      'relocationStateFinalChunk'
    ]
  );
  for (const [index, entry] of entries.entries()) {
    const encoded = Buffer.from(entry.hex, 'hex');
    const decoded = decodeMaintenanceRelocationControl(encoded);
    assert.deepEqual(decoded, values[index], entry.name);
    assert.equal(encodeMaintenanceRelocationControl(decoded).toString('hex'), entry.hex);
    assert.throws(() => decodeMaintenanceRelocationControl(encoded.subarray(0, -1)));

    const forbiddenFlag = Buffer.from(encoded);
    forbiddenFlag[4] = 1;
    assert.throws(() => decodeMaintenanceRelocationControl(forbiddenFlag));
  }

  const data = values[2];
  assert.equal(data?.kind, 'data');
  if (data?.kind === 'data') {
    assert.equal(data.senderRole, 'source');
    assert.deepEqual(data.object, relocationObject);
    assert.equal(data.frozenRecord.recordKind, 6);
  }

  for (const entry of golden.malformed) {
    assert.throws(
      () => decodeMaintenanceRelocationControl(Buffer.from(entry.hex, 'hex')),
      Error,
      entry.name
    );
  }

  for (const command of [32, 35, 41]) {
    const reserved = Buffer.from(entries[0]!.hex, 'hex');
    reserved[3] = command;
    assert.throws(() => decodeMaintenanceRelocationControl(reserved));
  }
});

test('commands 42, 43, and 44 match the shared Session golden vectors', () => {
  const actor = { nodeRid: '', actorId: 'actor-1', generation: 5n } as const;
  const session = {
    sessionOwnerNodeRid: 'source',
    sessionOwnerNodeGeneration: 2n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 8n,
    sessionRid: 'session',
    bindingGeneration: 6n
  } as const;
  const sessionCoordinator = {
    ownerId: 'coordinator',
    leaseGeneration: 3n,
    nodeRid: 'source',
    nodeGeneration: 2n,
    expectedAuthorityStoreVersion: 'store-v17'
  } as const;
  const sessionBase = {
    relocation: { high: 7n, low: 9n },
    coordinator: sessionCoordinator
  } as const;
  const seal: ServiceSessionRelocationSeal = {
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    ...sessionBase,
    senderRole: 'source',
    actor: {
      actor: { ...actor, nodeRid: 'source' },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 11n,
      ownerLeaseGeneration: 13n
    },
    session
  };
  const sealed: ServiceSessionRelocationSealed = {
    sealResult: 'sealed',
    ...sessionBase,
    actor: seal.actor,
    session
  };
  const commit: ServiceSessionRelocationRoute = {
    ...sessionBase,
    senderRole: 'target',
    actor,
    session,
    route: {
      action: 'commit',
      previousAuthorityOwnerGeneration: 11n,
      targetAuthorityOwnerGeneration: 12n,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n,
      targetOwnerLeaseGeneration: 5n
    }
  };
  const abort: ServiceSessionRelocationRoute = {
    ...sessionBase,
    senderRole: 'source',
    actor,
    session,
    route: { action: 'abort', currentAuthorityOwnerGeneration: 11n }
  };
  const entries = sessionGolden();

  assert.deepEqual(
    entries.map((entry) => entry.command),
    [42, 43, 43, 44, 44]
  );
  assertGoldenRoundTrip(
    entries[0]!,
    seal,
    encodeSessionRelocationSeal,
    decodeSessionRelocationSeal
  );
  assertGoldenRoundTrip(
    entries[1]!,
    sealed,
    encodeSessionRelocationSealed,
    decodeSessionRelocationSealed
  );
  assertGoldenRoundTrip(
    entries[2]!,
    { ...sealed, sealResult: 'bindingAbsent' },
    encodeSessionRelocationSealed,
    decodeSessionRelocationSealed
  );
  assertGoldenRoundTrip(
    entries[3]!,
    commit,
    encodeSessionRelocationRoute,
    decodeSessionRelocationRoute
  );
  assertGoldenRoundTrip(
    entries[4]!,
    abort,
    encodeSessionRelocationRoute,
    decodeSessionRelocationRoute
  );

  const reserved = Buffer.from(entries[3]!.hex, 'hex');
  reserved[3] = 45;
  assert.throws(() => decodeSessionRelocationRoute(reserved));
  assert.throws(
    () =>
      encodeSessionRelocationSeal({
        ...seal,
        senderRole: 'target'
      } as never),
    /sender role/
  );
});

test('batch-3 Session barrier hand/generated codecs are byte-equal and reject the same malformed bytes', () => {
  for (const entry of sessionGolden()) {
    const encoded = Buffer.from(entry.hex, 'hex');
    const hand =
      entry.command === 42
        ? encodeSessionRelocationSeal(decodeSessionRelocationSeal(encoded))
        : entry.command === 43
          ? encodeSessionRelocationSealed(decodeSessionRelocationSealed(encoded))
          : encodeSessionRelocationRoute(decodeSessionRelocationRoute(encoded));
    const generated =
      entry.command === 42
        ? encodeSessionRelocationSeal42(decodeSessionRelocationSeal42(encoded))
        : entry.command === 43
          ? encodeSessionRelocationSealed43(decodeSessionRelocationSealed43(encoded))
          : encodeSessionRelocationRoute44(decodeSessionRelocationRoute44(encoded));
    assert.equal(hand.toString('hex'), entry.hex, `hand:${entry.name}`);
    assert.equal(Buffer.from(generated).toString('hex'), entry.hex, `generated:${entry.name}`);

    const truncated = encoded.subarray(0, -1);
    assert.throws(
      () =>
        entry.command === 42
          ? decodeSessionRelocationSeal(truncated)
          : entry.command === 43
            ? decodeSessionRelocationSealed(truncated)
            : decodeSessionRelocationRoute(truncated),
      Error,
      `hand:${entry.name}:truncated`
    );
    assert.throws(
      () =>
        entry.command === 42
          ? decodeSessionRelocationSeal42(truncated)
          : entry.command === 43
            ? decodeSessionRelocationSealed43(truncated)
            : decodeSessionRelocationRoute44(truncated),
      Error,
      `generated:${entry.name}:truncated`
    );
  }
});

test('Session relocation result key contains only relocation identity and ActorId', () => {
  const base: ServiceSessionRelocationSeal = {
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    relocation: { high: 7n, low: 9n },
    coordinator: {
      ownerId: 'coordinator',
      leaseGeneration: 3n,
      nodeRid: 'source',
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'store-v17'
    },
    senderRole: 'source',
    actor: {
      actor: { nodeRid: 'source', actorId: 'actor-1', generation: 5n },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 11n,
      ownerLeaseGeneration: 13n
    },
    session: {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-owner-id',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: 'session',
      bindingGeneration: 6n
    }
  };
  const key = serviceSessionRelocationIdentityKey(base);
  const changedIdentity = [
    { ...base, relocation: { ...base.relocation, high: 8n } },
    { ...base, relocation: { ...base.relocation, low: 10n } },
    { ...base, actor: { ...base.actor, actor: { ...base.actor.actor, actorId: 'actor-2' } } }
  ];
  const changedRequestFields = [
    { ...base, actor: { ...base.actor, actor: { ...base.actor.actor, generation: 6n } } },
    { ...base, session: { ...base.session, sessionRid: 'other-session' } },
    { ...base, session: { ...base.session, bindingGeneration: 7n } }
  ];
  const changedCoordinator = [
    { ...base.coordinator, ownerId: 'other-owner' },
    { ...base.coordinator, leaseGeneration: 4n },
    { ...base.coordinator, nodeRid: 'other-source' },
    { ...base.coordinator, nodeGeneration: 3n },
    { ...base.coordinator, expectedAuthorityStoreVersion: 'store-v18' }
  ];

  for (const identity of changedIdentity) {
    assert.notEqual(serviceSessionRelocationIdentityKey(identity), key);
  }
  // §8.3: field changes select the same result record. The Session owner
  // compares the original bytes and rejects these changes as protocol errors.
  for (const request of [
    ...changedRequestFields,
    ...changedCoordinator.map((coordinator) => ({ ...base, coordinator }))
  ]) {
    assert.equal(serviceSessionRelocationIdentityKey(request), key);
    assert.notDeepEqual(encodeSessionRelocationSeal(request), encodeSessionRelocationSeal(base));
  }
});

test('actorJoin reply tail (command 20, actor-join-reply-tail) matches the shared golden vectors', () => {
  const golden = actorJoinReplyGolden();

  assert.deepEqual(
    golden.canonical.map((entry) => entry.name),
    [
      'actorJoinAcceptedTypical',
      'actorJoinAcceptedAtRelocationChunkLimitBound',
      'actorJoinAcceptedNotAdvertised',
      'actorJoinRejectedWithSpot',
      'actorJoinRejectedWithoutSpot'
    ]
  );

  for (const entry of golden.canonical) {
    assert.equal(entry.command, 20, entry.name);
    const correlation = BigInt(entry.correlation);
    const encoded = Buffer.from(entry.hex, 'hex');
    const decoded = decodeStatefulReply(encoded, correlation, 'actorJoin');
    assert.equal(decoded.correlation, correlation, entry.name);
    assert.equal(decoded.terminalResult, 0, entry.name);
    assert.equal(decoded.failureCode, 0, entry.name);
    assert.ok(decoded.tail && decoded.tail.kind === 'actorJoin', entry.name);
    const tail = decoded.tail as {
      readonly kind: 'actorJoin';
      readonly joinResult: number;
      readonly spot?: { readonly spotId: string; readonly generation: bigint };
      readonly membershipEpoch?: bigint;
      readonly receiveChunkLimitBytes?: number;
    };
    const expectedJoinResult = entry.decoded.joinResult === 'accepted' ? 0 : 1;
    assert.equal(tail.joinResult, expectedJoinResult, entry.name);
    if (entry.decoded.spot === undefined) {
      assert.equal(tail.spot, undefined, entry.name);
    } else {
      assert.deepEqual(
        tail.spot,
        {
          spotId: entry.decoded.spot.spotId,
          generation: BigInt(entry.decoded.spot.generation)
        },
        entry.name
      );
    }
    if (entry.decoded.membershipEpoch !== undefined) {
      assert.equal(tail.membershipEpoch, BigInt(entry.decoded.membershipEpoch), entry.name);
    }
    if (entry.decoded.receiveChunkLimitBytes !== undefined) {
      assert.equal(tail.receiveChunkLimitBytes, entry.decoded.receiveChunkLimitBytes, entry.name);
    }

    // Round-trip: re-encoding the decoded value must reproduce the exact golden bytes.
    const reencoded = encodeStatefulReply(
      decoded.correlation,
      decoded.terminalResult,
      decoded.failureCode,
      decoded.tail
    );
    assert.equal(reencoded.toString('hex'), entry.hex, entry.name);

    // Truncating the frame by one byte must fail to decode.
    assert.throws(
      () => decodeStatefulReply(encoded.subarray(0, -1), correlation, 'actorJoin'),
      Error,
      entry.name
    );

    // Setting a forbidden flag must fail to decode.
    const forbiddenFlag = Buffer.from(encoded);
    forbiddenFlag[4] = 1;
    assert.throws(
      () => decodeStatefulReply(forbiddenFlag, correlation, 'actorJoin'),
      Error,
      entry.name
    );
  }

  for (const entry of golden.malformed) {
    assert.equal(entry.command, 20, entry.name);
    const correlation = BigInt(entry.correlation);
    assert.throws(
      () => decodeStatefulReply(Buffer.from(entry.hex, 'hex'), correlation, 'actorJoin'),
      Error,
      entry.name
    );
  }
});

test(
  'actorJoin accepted reply tail round-trips receiveChunkLimitBytes and ' +
    'decodes old-format frames as not-advertised',
  () => {
    const correlation = 42n;
    const spot = { spotId: 'spot-1', generation: 3n } as const;
    const encoded = encodeStatefulReply(correlation, 0, 0, {
      kind: 'actorJoin',
      joinResult: 0,
      spot,
      membershipEpoch: 5n,
      receiveChunkLimitBytes: 32768
    });
    const decoded = decodeStatefulReply(encoded, correlation, 'actorJoin');
    assert.deepEqual(decoded.tail, {
      kind: 'actorJoin',
      joinResult: 0,
      spot,
      membershipEpoch: 5n,
      receiveChunkLimitBytes: 32768
    });

    // 0 means "not advertised" and is the default when the field is omitted.
    const encodedDefault = encodeStatefulReply(correlation, 0, 0, {
      kind: 'actorJoin',
      joinResult: 0,
      spot,
      membershipEpoch: 5n
    });
    const decodedDefault = decodeStatefulReply(encodedDefault, correlation, 'actorJoin');
    assert.equal(
      (decodedDefault.tail as { readonly receiveChunkLimitBytes?: number }).receiveChunkLimitBytes,
      0
    );

    // An old-format frame that stops right after membershipEpoch (no trailing
    // u32) still decodes — tolerant of an unpatched encoder.
    const oldFormatBody = Buffer.concat([
      Buffer.from([0x5a, 0x4d, 1, 20, 0]),
      (() => {
        const buffer = Buffer.alloc(8);
        buffer.writeBigUInt64BE(correlation);
        return buffer;
      })(),
      Buffer.alloc(4), // terminalResult = 0
      Buffer.alloc(4), // failureCode = 0
      Buffer.from([0, 0, 0, 0]), // joinResult = 0 (u32)
      (() => {
        // joinBodyLength covers spotRef + membershipEpoch only, no cap field.
        const spotIdBytes = Buffer.from(spot.spotId, 'utf8');
        const spotRef = Buffer.concat([
          Buffer.from([spotIdBytes.byteLength]),
          spotIdBytes,
          (() => {
            const value = Buffer.alloc(8);
            value.writeBigUInt64BE(spot.generation);
            return value;
          })()
        ]);
        const epoch = Buffer.alloc(8);
        epoch.writeBigUInt64BE(5n);
        const body = Buffer.concat([spotRef, epoch]);
        const length = Buffer.alloc(2);
        length.writeUInt16BE(body.byteLength);
        return Buffer.concat([length, body]);
      })()
    ]);
    const oldFormatDecoded = decodeStatefulReply(oldFormatBody, correlation, 'actorJoin');
    assert.deepEqual(oldFormatDecoded.tail, {
      kind: 'actorJoin',
      joinResult: 0,
      spot,
      membershipEpoch: 5n,
      receiveChunkLimitBytes: 0
    });

    assert.throws(() =>
      encodeStatefulReply(correlation, 0, 0, {
        kind: 'actorJoin',
        joinResult: 0,
        spot,
        membershipEpoch: 5n,
        receiveChunkLimitBytes: 67_108_865
      })
    );
  }
);

test('effectiveActorJoinChunkLimitBytes takes the minimum of configured, advertised and the conservative floor', () => {
  // 0 from the target means "not advertised" and must not participate in the min.
  assert.equal(effectiveActorJoinChunkLimitBytes(1024 * 1024, 0), 32 * 1024);
  assert.equal(effectiveActorJoinChunkLimitBytes(1024 * 1024, undefined), 32 * 1024);
  assert.equal(effectiveActorJoinChunkLimitBytes(1024 * 1024, 4096), 4096);
  assert.equal(effectiveActorJoinChunkLimitBytes(1024, 4096), 1024);
});

test('restoreRelocationAdapterState restores through the adapter and returns the same instance', async () => {
  const events: string[] = [];
  const adapter: ZLinkRelocationStateAdapterLike<{ readonly id: number }> = {
    async capture() {
      return Buffer.alloc(0);
    },
    async restore(instance, payload) {
      events.push(`restore:${instance.id}:${Buffer.from(payload).toString()}`);
    }
  };
  const instance = { id: 7 };
  const resolved = await restoreRelocationAdapterState(
    adapter,
    instance,
    Buffer.from('payload-bytes'),
    new AbortController().signal
  );
  assert.equal(resolved, instance);
  assert.deepEqual(events, ['restore:7:payload-bytes']);
});

test('command 43 rejects the shared malformed sealResult bytes', () => {
  const fixture = JSON.parse(
    readFileSync(goldenPath('session-relocation-barrier-v1.json'), 'utf8')
  ) as {
    readonly malformed: readonly { readonly name: string; readonly hex: string }[];
  };
  for (const entry of fixture.malformed) {
    const bytes = Buffer.from(entry.hex, 'hex');
    assert.throws(() => decodeSessionRelocationSealed43(bytes), Error, entry.name);
    assert.throws(() => decodeSessionRelocationSealed(bytes), Error, entry.name);
  }
});

test('command 40 preserves a mandatory nonzero-u64 source deadline', () => {
  const prepare = {
    kind: 'prepare',
    relocation: { high: 1n, low: 2n },
    targetAttemptGeneration: 1n,
    coordinator,
    target,
    initiatorRole: 'source',
    object: relocationObject,
    sourceNodeRid: 'node-a',
    sourceNodeGeneration: 11n,
    payloadTotalLength: 24n,
    payloadChunkCount: 2,
    payloadChecksumCrc32c: 0x29bc8795,
    applicationVersion: 1n,
    deadlineUnixMs: 0xffffffffffffffffn
  } as const;
  const encoded = encodeMaintenanceRelocationControl(prepare);
  assert.equal(encoded.readBigUInt64BE(encoded.length - 8), prepare.deadlineUnixMs);
  assert.deepEqual(decodeMaintenanceRelocationControl(encoded), prepare);
  assert.deepEqual(
    Buffer.from(encodeRelocationPrepare40(decodeRelocationPrepare40(encoded))),
    encoded
  );
  assert.throws(() => encodeMaintenanceRelocationControl({ ...prepare, deadlineUnixMs: 0n }));
  assert.throws(() => decodeMaintenanceRelocationControl(encoded.subarray(0, encoded.length - 8)));
  const zero = Buffer.from(encoded);
  zero.fill(0, zero.length - 8);
  assert.throws(() => decodeMaintenanceRelocationControl(zero));
});

test('command 42 requires the relocation target independently of its source Actor fence', () => {
  const seal: ServiceSessionRelocationSeal = {
    relocation: { high: 7n, low: 9n },
    coordinator,
    senderRole: 'source',
    actor: {
      actor: { nodeRid: 'source', actorId: 'actor', generation: 5n },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 11n,
      ownerLeaseGeneration: 13n
    },
    session: {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: 'session',
      bindingGeneration: 6n
    },
    targetNodeRid: 'target',
    targetNodeGeneration: 0xffffffffffffffffn
  };
  const encoded = encodeSessionRelocationSeal(seal);
  assert.deepEqual(decodeSessionRelocationSeal(encoded), seal);
  assert.equal(encoded.readBigUInt64BE(encoded.length - 8), seal.targetNodeGeneration);
  assert.throws(() => encodeSessionRelocationSeal({ ...seal, targetNodeGeneration: 0n }));
  assert.throws(() => decodeSessionRelocationSeal(encoded.subarray(0, encoded.length - 15)));
  const zero = Buffer.from(encoded);
  zero.fill(0, zero.length - 8);
  assert.throws(() => decodeSessionRelocationSeal(zero));
});
