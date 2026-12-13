import { goldenPath } from '../../scripts/wire-paths';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import {
  computeBoundaryChecksum,
  crc32c
} from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import {
  decodeMaintenanceRelocationControl,
  projectSessionRelocationRoute,
  projectSessionRelocationSeal,
  projectSessionRelocationSealed,
  decodeStatefulReply,
  encodeMaintenanceRelocationFrames,
  encodeSessionRelocationRoute,
  encodeSessionRelocationSeal,
  encodeSessionRelocationSealed,
  encodeStatefulReply,
  serviceSessionRelocationIdentityKey,
  type ServiceSessionRelocationSeal
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  decodeServiceWireRecord,
  encodeServiceRecord,
  parseServiceWireMessage,
  ServiceWireParseError,
  ServiceWireValidationError,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import {
  restoreRelocationAdapterState,
  type ZLinkRelocationStateAdapterLike
} from '../../packages/framework/src/runtime/host/relocation-state-adapter';
import { effectiveActorJoinChunkLimitBytes } from '../../packages/framework/src/runtime/host/relocation-direct-transfer';

type FramesFixture = {
  name: string;
  framesHex: readonly string[];
  layer?: string;
  rule?: string;
};

function fixture(name: string): { canonical: FramesFixture[]; reject: FramesFixture[] } {
  return JSON.parse(readFileSync(goldenPath(`${name}-v2.json`), 'utf8'));
}

function frames(entry: FramesFixture): Buffer[] {
  return entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
}

function rejectedByFixture(entry: FramesFixture) {
  return (error: Error) =>
    entry.layer === 'parse'
      ? error instanceof ServiceWireParseError
      : error instanceof ServiceWireValidationError && error.rule === entry.rule;
}

const relocation = fixture('relocation-control');
for (const entry of relocation.canonical) {
  test(`Relocation wire: ${entry.name}`, () => {
    const parts = frames(entry);
    const control = decodeMaintenanceRelocationControl(parts);
    const encoded = encodeMaintenanceRelocationFrames(control);
    assert.deepEqual(encoded, parts);
    if (control.kind === 'data') {
      assert.equal(control.frozenRecord.applicationPayload?.bytes, parts[1]);
    }
  });
}
for (const entry of relocation.reject) {
  test(`Relocation wire rejects ${entry.name}`, () => {
    assert.throws(
      () => decodeMaintenanceRelocationControl(frames(entry)),
      rejectedByFixture(entry)
    );
  });
}

test('command 40 carries target version and a nonzero deadline', () => {
  const entry = fixture('canonical-wire-regressions').canonical[0]!;
  const parts = frames(entry);
  const control = decodeMaintenanceRelocationControl(parts);
  assert.equal(control.kind, 'prepare');
  if (control.kind !== 'prepare') return assert.fail('Expected Prepare.');
  assert.equal(control.applicationVersion, 8n);
  assert.equal(control.deadlineUnixMs, 1_700_000_000_000n);
  assert.deepEqual(encodeMaintenanceRelocationFrames(control), parts);
  const invalidDeadline = (error: Error) =>
    error instanceof ServiceWireValidationError &&
    error.rule === 'nonzero-u64' &&
    error.field === 'relocationPrepare.deadlineUnixMs';
  assert.throws(
    () => encodeMaintenanceRelocationFrames({ ...control, deadlineUnixMs: 0n }),
    invalidDeadline
  );
  const body = parseServiceWireMessage('ServiceRecord', parts[0]!)
    .relocationPrepare as ServiceWireValue;
  const malformed = encodeServiceRecord('relocationPrepare', { ...body, deadlineUnixMs: 0n });
  assert.throws(() => decodeMaintenanceRelocationControl([malformed]), invalidDeadline);
});

test('boundary checksum uses protobuf records in relay order without command or payload frames', () => {
  const relayEntries = relocation.canonical.filter(
    ({ name }) =>
      name === 'relocationDataPostCaptureIngress' || name === 'relocationDataSecondBoundaryRecord'
  );
  const parts = relayEntries.map(frames);
  const records = parts.map((recordParts) => {
    const control = decodeMaintenanceRelocationControl(recordParts);
    if (control.kind !== 'data') return assert.fail('Expected Data.');
    assert.ok(control.frozenRecord.recordBytes);
    return control.frozenRecord.recordBytes;
  });
  const cutover = decodeMaintenanceRelocationControl(
    frames(relocation.canonical.find(({ name }) => name === 'relocationCutover')!)
  );
  if (cutover.kind !== 'cutover') return assert.fail('Expected Cutover.');
  assert.equal(computeBoundaryChecksum(records), cutover.boundaryChecksumCrc32c);
  assert.notEqual(computeBoundaryChecksum([...records].reverse()), cutover.boundaryChecksumCrc32c);
  assert.notEqual(crc32c(Buffer.concat(parts.flat())), cutover.boundaryChecksumCrc32c);
});

const session = fixture('session-relocation-barrier');
for (const entry of session.canonical) {
  test(`Session relocation wire: ${entry.name}`, () => {
    const [head] = frames(entry);
    const { value } = decodeServiceWireRecord([head!]);
    if (value.command === 'sessionRelocationSeal') {
      const seal = projectSessionRelocationSeal(value);
      assert.notEqual(seal.targetNodeRid, seal.actor.actor.nodeRid);
      assert.deepEqual(encodeSessionRelocationSeal(seal), head);
    } else if (value.command === 'sessionRelocationSealed') {
      assert.deepEqual(encodeSessionRelocationSealed(projectSessionRelocationSealed(value)), head);
    } else {
      assert.deepEqual(encodeSessionRelocationRoute(projectSessionRelocationRoute(value)), head);
    }
  });
}
for (const entry of session.reject) {
  test(`Session relocation rejects ${entry.name}`, () => {
    assert.throws(() => decodeServiceWireRecord(frames(entry)), rejectedByFixture(entry));
  });
}

test('command 42 decode rejects a zero target node generation', () => {
  const entry = session.canonical.find(({ name }) => name === 'sessionRelocationSeal')!;
  const body = parseServiceWireMessage('ServiceRecord', frames(entry)[0]!)
    .sessionRelocationSeal as ServiceWireValue;
  const malformed = encodeServiceRecord('sessionRelocationSeal', {
    ...body,
    targetNodeGeneration: 0n
  });
  assert.throws(
    () => projectSessionRelocationSeal(decodeServiceWireRecord([malformed]).value),
    (error: Error) =>
      error instanceof ServiceWireValidationError &&
      error.rule === 'nonzero-u64' &&
      error.field === 'sessionRelocationSeal.targetNodeGeneration'
  );
});

const actorJoin = fixture('actor-join-reply');
const maxGeneration = (1n << 63n) - 1n;
const joinReplies = {
  actorJoinAcceptedTypical: {
    correlation: 42n,
    tail: {
      kind: 'actorJoin',
      joinResult: 0,
      spot: { spotId: 'spot-1', generation: 3n },
      membershipEpoch: 5n,
      receiveChunkLimitBytes: 32_768
    }
  },
  actorJoinAcceptedAtRelocationChunkLimitBound: {
    correlation: maxGeneration,
    tail: {
      kind: 'actorJoin',
      joinResult: 0,
      spot: { spotId: 'spot-max', generation: maxGeneration },
      membershipEpoch: maxGeneration,
      receiveChunkLimitBytes: 67_108_864
    }
  },
  actorJoinRejectedWithSpot: {
    correlation: 8n,
    tail: { kind: 'actorJoin', joinResult: 1, spot: { spotId: 'spot-2', generation: 7n } }
  },
  actorJoinRejectedWithoutSpot: {
    correlation: 9n,
    tail: { kind: 'actorJoin', joinResult: 1 }
  }
};
for (const entry of actorJoin.canonical) {
  test(`Actor Join reply: ${entry.name}`, () => {
    const parts = frames(entry);
    const { correlation, tail } = joinReplies[entry.name as keyof typeof joinReplies];
    const reply = decodeStatefulReply(parts, correlation, 'actorJoin');
    assert.deepEqual(reply, { correlation, terminalResult: 0, failureCode: 0, tail });
    assert.deepEqual(
      encodeStatefulReply(correlation, reply.terminalResult, reply.failureCode, reply.tail),
      parts[0]
    );
    assert.throws(
      () => decodeStatefulReply(parts, correlation + 1n, 'actorJoin'),
      /correlation mismatch/
    );
  });
}
for (const entry of actorJoin.reject) {
  test(`Actor Join reply rejects ${entry.name}`, () => {
    assert.throws(() => {
      const parts = frames(entry);
      const record = parseServiceWireMessage('ServiceRecord', parts[0]!);
      decodeStatefulReply(
        parts,
        (record.reply as { correlation: bigint }).correlation,
        'actorJoin'
      );
    }, rejectedByFixture(entry));
  });
}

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
