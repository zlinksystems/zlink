const { goldenPath } = require('../../scripts/wire-paths');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const test = require('node:test');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');

const {
  decodeCanonicalAuthorityPayload,
  decodeActorAuthorityPayload,
  encodeActorAuthorityPayload,
  encodeCanonicalAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  decodeActorAuthorityIdentity,
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  crc32c
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');

test('authority-payload-v1 golden fixture decodes and re-encodes byte-exactly', () => {
  const fixture = JSON.parse(readFileSync(goldenPath('durable-authority-v1.json'), 'utf8'));
  assert(fixture.consumers.includes('node'));
  const encoded = Buffer.from(fixture.encodedHex, 'hex');
  const decoded = decodeCanonicalAuthorityPayload(encoded);
  assert.notEqual(decoded, undefined);
  assert.equal(
    encodeCanonicalAuthorityPayload(decoded).toString('hex'),
    fixture.encodedHex
  );
});

test('Actor authority identity uses direct canonical ZLAU and record generation', () => {
  const encoded = encodeActorAuthorityIdentity({
    actorType: 'Player',
    actor: {
      actorId: 'actor-a',
      objectGeneration: 17n,
      meshName: 'game',
      nodeRid: 'node-a'
    },
    meshName: 'game',
    ownerNodeGeneration: 23n,
    owner: { ownerId: 'owner-a', leaseGeneration: 29n },
    spotId: 'room-a',
    spotGeneration: 31n,
    spotKind: 'user'
  });
  assert.equal(encoded.subarray(0, 4).toString('ascii'), 'ZLAU');
  assert.equal(encoded.includes(Buffer.from('actorGeneration')), false);
  assert.deepEqual(decodeActorAuthorityIdentity(encoded, 17n), {
    actorType: 'Player',
    actor: {
      actorId: 'actor-a',
      objectGeneration: 17n,
      meshName: 'game',
      nodeRid: 'node-a'
    },
    meshName: 'game',
    ownerNodeGeneration: 23n,
    owner: { ownerId: 'owner-a', leaseGeneration: 29n },
    state: 'ready',
    spotId: 'room-a',
    spotGeneration: 31n,
    spotKind: 'user'
  });
  assert.throws(
    () => decodeActorAuthorityIdentity(Buffer.from('{"version":1,"actorId":"actor-a"}'), 17n),
    { kind: ZLinkFrameworkErrorKind.DataLost }
  );
});

test('Actor authority payload matches the .NET byte layout and decodes byte-exact fields', () => {
  const value = {
    state: 'ready',
    stableType: 'A',
    actorId: 'B',
    currentSpotId: 'C',
    currentSpotGeneration: 2n,
    currentSpotKind: 'entry',
    ownerId: 'D',
    ownerLeaseGeneration: 3n,
    meshName: 'E',
    nodeRid: 'F',
    nodeGeneration: 4n
  };
  const expectedHex = '5a4c4155010000000000340001001001410142010143'
    + '0000000000000002010144000000000000000301450146'
    + '000000000000000400000000000000000000b2374797';
  const encoded = encodeActorAuthorityPayload(value);
  assert.equal(encoded.toString('hex'), expectedHex);
  assert.deepEqual(decodeActorAuthorityPayload(encoded), value);
  assert.throws(() => decodeActorAuthorityIdentity(encoded, 0n), {
    kind: ZLinkFrameworkErrorKind.DataLost
  });
  const corrupt = Buffer.from(expectedHex, 'hex');
  corrupt[corrupt.length - 1] ^= 1;
  assert.throws(() => decodeActorAuthorityIdentity(corrupt, 17n), {
    kind: ZLinkFrameworkErrorKind.DataLost
  });
});

test('direct Actor authority preserves stored bytes for each state and Spot kind', () => {
  // Fixed ZLAU vectors assembled from the durable layout with independent CRC-32C.
  for (const [state, currentSpotKind, hex] of [
    ['creating', 'entry', '5a4c4155010000000000340101001001410142000143000000000000000201014400000000000000030145014600000000000000040000000000000000000076089702'],
    ['creating', 'user', '5a4c415501000000000034010100100141014200014300000000000000020201440000000000000003014501460000000000000004000000000000000000009843ea73'],
    ['ready', 'entry', '5a4c41550100000000003400010010014101420101430000000000000002010144000000000000000301450146000000000000000400000000000000000000b2374797'],
    ['ready', 'user', '5a4c415501000000000034000100100141014201014300000000000000020201440000000000000003014501460000000000000004000000000000000000005c7c3ae6'],
    ['closing', 'entry', '5a4c41550100000000003403010010014101420201430000000000000002010144000000000000000301450146000000000000000400000000000000000000fb9b40d9'],
    ['closing', 'user', '5a4c4155010000000000340301001001410142020143000000000000000202014400000000000000030145014600000000000000040000000000000000000015d03da8'],
  ]) {
    const value = {
      state, currentSpotKind, stableType: 'A', actorId: 'B', currentSpotId: 'C',
      currentSpotGeneration: 2n, ownerId: 'D', ownerLeaseGeneration: 3n,
      meshName: 'E', nodeRid: 'F', nodeGeneration: 4n
    };
    const stored = Buffer.from(hex, 'hex');
    assert.deepEqual(encodeActorAuthorityPayload(value), stored);
    assert.deepEqual(decodeActorAuthorityPayload(stored), value);
  }
});

test('retired ZLAP actor authority wrappers reject a valid nested ZLAU', () => {
  const authority = encodeActorAuthorityIdentity(actorIdentity());
  for (const { version, bound } of [{ version: 5, bound: false }, { version: 6, bound: true }]) {
    for (const phase of [1, 2, 3, 4]) {
      const legacy = encodeZlap({ version, phase, authority, bound });
      assert.throws(() => decodeActorAuthorityIdentity(legacy, 17n), {
        kind: ZLinkFrameworkErrorKind.DataLost
      });
    }
  }
});

function actorIdentity() {
  return {
    actorType: 'Player',
    actor: {
      actorId: 'actor-a',
      objectGeneration: 17n,
      meshName: 'game',
      nodeRid: 'node-a'
    },
    meshName: 'game',
    ownerNodeGeneration: 23n,
    owner: { ownerId: 'owner-a', leaseGeneration: 29n },
    state: 'ready',
    spotId: 'room-a',
    spotGeneration: 31n,
    spotKind: 'user'
  };
}

function encodeZlap({
  version,
  phase,
  authority,
  bound
}) {
  const parts = [
    Buffer.from('ZLAP'),
    u16le(version),
    Buffer.from('00112233445566778899aabbccddeeff', 'hex'),
    Buffer.of(phase, bound ? 1 : 0)
  ];
  if (bound) {
    parts.push(
      bytes8('node-b'),
      bytes8('session-a'),
      text16('binding-a'),
      u64le(1n),
      u64le(2n),
      u64le(3n),
      text16('game'),
      u64le(4n),
      u64le(5n),
      u64le(6n),
      u64le(0n)
    );
    if (version === 6) parts.push(text16('session-owner-a'), u64le(7n));
  }
  parts.push(i32le(authority.byteLength), authority);
  const envelope = Buffer.concat(parts);
  return Buffer.concat([envelope, u32le(crc32c(envelope))]);
}

function bytes8(value) {
  const bytes = Buffer.from(value, 'utf8');
  return Buffer.concat([Buffer.of(bytes.byteLength), bytes]);
}

function text16(value) {
  const bytes = Buffer.from(value, 'utf8');
  return Buffer.concat([u16le(bytes.byteLength), bytes]);
}

function u16le(value) {
  const result = Buffer.alloc(2);
  result.writeUInt16LE(value);
  return result;
}

function u32le(value) {
  const result = Buffer.alloc(4);
  result.writeUInt32LE(value);
  return result;
}

function i32le(value) {
  const result = Buffer.alloc(4);
  result.writeInt32LE(value);
  return result;
}

function u64le(value) {
  const result = Buffer.alloc(8);
  result.writeBigUInt64LE(value);
  return result;
}
