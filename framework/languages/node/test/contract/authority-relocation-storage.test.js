const { goldenPath } = require('../../scripts/wire-paths');
const assert = require('node:assert/strict');
const test = require('node:test');
const internal = require('../../packages/framework/dist/internal');
const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');
const { decodeRoutingId } = require('../../packages/framework/dist/runtime/routing-id');
const {
  ServiceRelocationAuthorityPayloadCodec,
  serviceRelocationAuthorityApplicationPayload
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');
const {
  cases: aggregateGolden
} = require(goldenPath('authority-aggregate-relocation-v2.json'));
const {
  storeKey
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  opaqueRecordPreimage
} = require('../../packages/framework/dist/runtime/locations/opaque-record-key');

const source = {
  nodeRid: '736f757263652d6e6f6465',
  nodeGeneration: '9007199254740993',
  ownerId: 'source-owner',
  ownerLeaseGeneration: '1'
};
const canonical = {
  relocationId: '00000000-0000-0001-0000-000000000002',
  phase: 'captured',
  source,
  target: null,
  coordinator: { ...source, expectedStoreVersion: 'opaque:baseline/v1' },
  sourceInventorySha256: 'ab'.repeat(32),
  applicationVersion: '9007199254740995'
};

const sourcePayload = actorAuthorityPayload('relocation-record', {
  owner: { ownerId: source.ownerId, leaseGeneration: BigInt(source.ownerLeaseGeneration) },
  meshName: 'mesh',
  nodeRid: decodeRoutingId('', source.nodeRid),
  nodeLifecycleGeneration: BigInt(source.nodeGeneration)
}, 'ready');

async function fixture(relocation, payload = sourcePayload) {
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(100));
  const store = new internal.ZLinkLocationStoreRepository(provider, () => new Date(100));
  await store.claimOwnerLease('source-owner', 60000);
  const key = storeKey(opaqueRecordPreimage('authority', 'actor', 'relocation-record'));
  const envelope = {
    recordVersion: 1,
    payload: payload.toString('base64'),
    objectGeneration: '1',
    authorityOwnerGeneration: '1',
    ownerId: 'source-owner',
    ownerLeaseGeneration: '1',
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'mesh', routingIdHex: Buffer.from('source-node').toString('hex') },
      descriptorLifecycleGeneration: '9007199254740993',
      capacity: { actors: 1, spots: 0, spotType: null }
    },
    pendingCreation: null,
    ...(relocation === undefined ? {} : { aggregate: { relocation } })
  };
  await provider.write({
    conditions: [{ kind: 'missing', key }],
    mutations: [{ kind: 'put', key, bytes: Buffer.from(JSON.stringify(envelope)) }]
  });
  return {
    provider,
    store,
    key,
    envelope,
    authorityKey: encodeAuthorityKey('actor', 'relocation-record')
  };
}

test('repository reads a cross-language relocation-only authority without treating it as a marker', async () => {
  const { store, authorityKey } = await fixture(canonical);
  const current = await store.readAuthority(authorityKey);
  assert.equal(current.relocation.phase, 'captured');
  assert.equal(current.relocation.source.nodeGeneration, 9007199254740993n);
  assert.equal(current.relocation.coordinator.expectedStoreVersion, 'opaque:baseline/v1');
  assert.deepEqual(Buffer.from(current.payload), sourcePayload);
});

test('repository reports DataLost for an authority with a legacy relocation completion field', async () => {
  const vector = aggregateGolden.find((item) => item.name === 'relocation-with-completion-field');
  const { store, authorityKey } = await fixture(vector.aggregate.relocation);
  await assert.rejects(() => store.readAuthority(authorityKey), {
    name: ZLinkFrameworkException.name,
    kind: ZLinkFrameworkErrorKind.DataLost
  });
});

test('a corrupt ZLAU stays in the Store while authority scans return other IDs', async () => {
  const corruptPayload = Buffer.from(sourcePayload);
  corruptPayload[corruptPayload.length - 1] ^= 1;
  const { store, provider, key, authorityKey, envelope } = await fixture(undefined, corruptPayload);
  const healthyId = 'surviving-record';
  const healthyKey = storeKey(opaqueRecordPreimage('authority', 'actor', healthyId));
  const healthyPayload = actorAuthorityPayload(healthyId, {
    owner: { ownerId: source.ownerId, leaseGeneration: BigInt(source.ownerLeaseGeneration) },
    meshName: 'mesh',
    nodeRid: decodeRoutingId('', source.nodeRid),
    nodeLifecycleGeneration: BigInt(source.nodeGeneration)
  }, 'ready');
  const seeded = await provider.write({
    conditions: [{ kind: 'missing', key: healthyKey }],
    mutations: [{
      kind: 'put',
      key: healthyKey,
      bytes: Buffer.from(JSON.stringify({ ...envelope, payload: healthyPayload.toString('base64') }))
    }]
  });
  assert.equal(seeded.kind, 'applied');
  const before = await provider.read(key);
  await assert.rejects(() => store.readAuthority(authorityKey), {
    kind: ZLinkFrameworkErrorKind.DataLost,
    message: /relocation-record.*unreadable/
  });
  const page = await store.listAuthorities('zla1:a:', undefined, 10);
  assert.equal(page.kind, 'page');
  assert.deepEqual(page.items.map((item) => item.key), [encodeAuthorityKey('actor', healthyId)]);
  const after = await provider.read(key);
  assert.equal(after.kind, 'found');
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.bytes, before.value.bytes);
});

test('repository preserves a valid inline creation reference from the shared fixture', async () => {
  const { provider, store, key, authorityKey, envelope } = await fixture();
  const [vector] = require('../fixtures/creation-content-reference-v1.json').accepted;
  const pendingCreation = {
    reservationId: 'reservation',
    requestContentReference: vector.reference,
    requestSha256: vector.requestSha256,
    requestEncodedSize: Number(vector.requestEncodedSize)
  };
  const bytes = Buffer.from(JSON.stringify({ ...envelope, pendingCreation }));
  const written = await provider.write({ conditions: [], mutations: [{ kind: 'put', key, bytes }] });
  assert.equal(written.kind, 'applied');
  const snapshot = await store.readAuthority(authorityKey);
  assert.equal(snapshot.pendingCreation.requestContentReference, vector.reference);
});

for (const [field, patch] of [
  ['visibleStoreVersion type', { visibleStoreVersion: 1 }],
  ['requestContentReference type', { pendingCreation: {
    reservationId: 'reservation',
    requestContentReference: 1,
    requestSha256: 'ab'.repeat(32),
    requestEncodedSize: 0
  } }],
  ['requestContentReference format', { pendingCreation: {
    reservationId: 'reservation',
    requestContentReference: 'inline-v1:Zg==',
    requestSha256: 'ab'.repeat(32),
    requestEncodedSize: 1
  } }]
]) {
  test(`repository reports DataLost for an invalid authority ${field}`, async () => {
    const { provider, store, key, authorityKey, envelope } = await fixture();
    const bytes = Buffer.from(JSON.stringify({ ...envelope, ...patch }));
    const written = await provider.write({ conditions: [], mutations: [{ kind: 'put', key, bytes }] });
    assert.equal(written.kind, 'applied');
    await assert.rejects(store.readAuthority(authorityKey), { kind: ZLinkFrameworkErrorKind.DataLost });
    const after = await provider.read(key);
    assert.equal(after.kind, 'found');
    assert.deepEqual(after.value.bytes, bytes);
  });
}

test('phase CAS uses aggregate.relocation once, preserves opaque payload and removes the empty aggregate', async () => {
  const { store, provider, authorityKey, key, envelope } = await fixture();
  let current = await store.readAuthority(authorityKey);
  for (const phase of [
    'preparing',
    'captured',
    'prepared',
    'committed',
    'activating',
    'activated',
    'cleaning',
    'completed',
    'aborted'
  ]) {
    const fence = { ...source, nodeGeneration: 9007199254740993n, ownerLeaseGeneration: 1n };
    const relocation = {
      ...canonical,
      phase,
      source: fence,
      coordinator: { ...fence, expectedStoreVersion: 'opaque:baseline/v1' },
      target: ['preparing', 'captured'].includes(phase)
        ? null
        : { ...fence, attemptGeneration: 9007199254740997n },
      applicationVersion: 9007199254740995n
    };
    const result = await store.compareExchangeAuthority(authorityKey, current.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: current.payload,
      relocation
    });
    assert.equal(result.kind, 'stored');
    current = await store.readAuthority(authorityKey);
    const raw = JSON.parse(Buffer.from((await provider.read(key)).value.bytes));
    assert.equal(raw.aggregate.relocation.phase, phase);
    assert.equal(
      raw.aggregate.relocation.target === null,
      ['preparing', 'captured'].includes(phase)
    );
    assert.equal(raw.aggregate.relocation.coordinator.expectedStoreVersion, 'opaque:baseline/v1');
    assert.equal(raw.payload, envelope.payload);
    assert.equal(raw.visibleStoreVersion, undefined);
    assert.deepEqual(current.relocation, relocation);
  }
  const cleaned = await store.compareExchangeAuthority(authorityKey, current.storeVersion, {
    kind: 'put',
    generationTransition: 'preserve',
    payload: current.payload,
    relocation: null
  });
  assert.equal(cleaned.kind, 'stored');
  assert.equal(
    JSON.parse(Buffer.from((await provider.read(key)).value.bytes)).aggregate,
    undefined
  );
});

test('legacy authority without aggregate remains readable without backfilling relocation', async () => {
  const { store, provider, key, authorityKey } = await fixture();
  const before = (await provider.read(key)).value.bytes;
  const current = await store.readAuthority(authorityKey);
  assert.equal(current.kind, 'snapshot');
  assert.equal(current.relocation, undefined);
  assert.deepEqual((await provider.read(key)).value.bytes, before);
});

const legacyAuthority = require('./fixtures/legacy-relocation-authority.json');

test('canonical ZLAU slot reads and clears the relocation publication', async () => {
  const codec = new ServiceRelocationAuthorityPayloadCodec();
  const [vector] = legacyAuthority;
  const payload = Buffer.from(vector.payload, 'base64');
  const application = Buffer.from(vector.application, 'base64');
  assert.equal(codec.read(payload).aggregateId, '11111111-1111-4111-8111-111111111111');
  assert.equal(codec.read(payload).aggregateGeneration, 2n);
  assert.deepEqual(serviceRelocationAuthorityApplicationPayload(payload), application);
  assert.deepEqual(codec.clear(payload, codec.read(payload).reference), application);

  const { store, provider, key, authorityKey } = await fixture(undefined, payload);
  const read = await store.readAuthority(authorityKey);
  assert.deepEqual(Buffer.from(read.payload), payload);
  assert.equal(read.relocation, undefined);
  assert.equal(
    JSON.parse(Buffer.from((await provider.read(key)).value.bytes)).aggregate,
    undefined
  );
});

test('retired ZLAR authority wrapper rejects even a valid nested ZLAU', async () => {
  const codec = new ServiceRelocationAuthorityPayloadCodec();
  const [canonicalSlot, previousWrapper] = legacyAuthority;
  const previousBytes = Buffer.from(previousWrapper.payload, 'base64');
  const previousApplication = Buffer.from(previousWrapper.application, 'base64');
  const lengthOffset = previousBytes.length - previousApplication.length - 4;
  assert.equal(previousBytes.readUInt32LE(lengthOffset), previousApplication.length);
  const header = Buffer.from(previousBytes.subarray(0, lengthOffset + 4));
  const authority = Buffer.from(canonicalSlot.application, 'base64');
  header.writeUInt32LE(authority.length, lengthOffset);
  const legacyPayload = Buffer.concat([header, authority]);
  assert.equal(codec.read(legacyPayload), undefined);
  assert.throws(() => codec.clear(legacyPayload, 'legacy-root'), /reference changed/);

  const { store: nestedStore, authorityKey: nestedKey } = await fixture(undefined, legacyPayload);
  await assert.rejects(() => nestedStore.readAuthority(nestedKey), {
    name: ZLinkFrameworkException.name,
    kind: ZLinkFrameworkErrorKind.DataLost
  });

  const { store, authorityKey } = await fixture(undefined, previousBytes);
  await assert.rejects(() => store.readAuthority(authorityKey), {
    name: ZLinkFrameworkException.name,
    kind: ZLinkFrameworkErrorKind.DataLost
  });
});

const {
  decodeAuthorityAggregate
} = require('../../packages/framework/dist/runtime/locations/authority-relocation-record');
for (const vector of aggregateGolden.filter(
  (item) => item.expect === 'accept' && item.aggregate.aggregateId === undefined
)) {
  test(`provider writes and rewrites common golden ${vector.name}`, async () => {
    const { store, provider, authorityKey, key, envelope } = await fixture();
    let current = await store.readAuthority(authorityKey);
    const state = decodeAuthorityAggregate(vector.aggregate).relocation;
    const written = await store.compareExchangeAuthority(authorityKey, current.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: current.payload,
      relocation: state
    });
    assert.equal(written.kind, 'stored');
    let raw = JSON.parse(Buffer.from((await provider.read(key)).value.bytes));
    assert.deepEqual(raw.aggregate, vector.aggregate);
    current = await store.readAuthority(authorityKey);
    assert.deepEqual(current.relocation, state);
    const rewritten = await store.compareExchangeAuthority(authorityKey, current.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: current.payload
    });
    assert.equal(rewritten.kind, 'stored');
    raw = JSON.parse(Buffer.from((await provider.read(key)).value.bytes));
    assert.deepEqual(raw.aggregate, vector.aggregate);
    assert.equal(raw.payload, envelope.payload);
  });
}

const storageGolden = require(goldenPath('aggregate-storage-v1.json'));
assert.ok(
  storageGolden.authorityReadCases.length > 0,
  'golden fixture must contain authority read cases'
);
for (const vector of storageGolden.authorityReadCases) {
  test(`authority read projects common golden ${vector.name}`, async () => {
    const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(100));
    const store = new internal.ZLinkLocationStoreRepository(provider, () => new Date(100));
    const key = storeKey(vector.participantRow.originalKey);
    const aggregateKey = storeKey(vector.aggregateRow.key);
    const payloadKey = storeKey(vector.participantPayloadRow.key);
    const { record } = vector.participantRow;
    assert.equal(Buffer.from(record.payload, 'base64').toString('hex'), 'deadbeefcafef00d');
    const { preparedSourceReadyHex } = require('../fixtures/actor-authority-storage-java.json');
    const participant = { ...record, payload: Buffer.from(preparedSourceReadyHex, 'hex').toString('base64') };
    await provider.write({
      conditions: [key, aggregateKey, payloadKey].map((item) => ({
        kind: 'missing',
        key: item
      })),
      mutations: [
        { kind: 'put', key, bytes: Buffer.from(JSON.stringify(participant)) },
        { kind: 'put', key: aggregateKey, bytes: Buffer.from(vector.aggregateRow.jcsHex, 'hex') },
        {
          kind: 'put',
          key: payloadKey,
          bytes: Buffer.from(vector.participantPayloadRow.hex, 'hex')
        }
      ]
    });
    const result = await store.readAuthority({ value: vector.authorityKey });
    const expected = vector.expected;
    assert.equal(result.ownerId, expected.ownerId);
    assert.equal(result.ownerLeaseGeneration, BigInt(expected.ownerLeaseGeneration));
    assert.equal(result.authorityOwnerGeneration, BigInt(expected.authorityOwnerGeneration));
    assert.equal(result.allocation.descriptor.meshName, expected.descriptor.meshName);
    assert.equal(result.allocation.descriptor.rid.toHex(), expected.descriptor.routingIdHex);
    assert.equal(
      result.allocation.descriptorLifecycleGeneration,
      BigInt(expected.descriptorLifecycleGeneration)
    );
    assert.equal(result.objectGeneration, BigInt(expected.objectGeneration));
    assert.equal(Buffer.from(result.payload).toString('hex'), expected.payload);
    const trustedRow = await provider.read(key);
    assert.equal(trustedRow.kind, 'found');
    const corrupt = await provider.write({
      conditions: [{ kind: 'version', key, expected: trustedRow.value.version }],
      mutations: [{ kind: 'put', key, bytes: Buffer.from(JSON.stringify(record)) }]
    });
    assert.equal(corrupt.kind, 'applied');
    await assert.rejects(
      () => store.readAuthority({ value: vector.authorityKey }),
      { kind: ZLinkFrameworkErrorKind.DataLost }
    );
    const corruptRow = await provider.read(key);
    assert.equal(corruptRow.kind, 'found');
    assert.deepEqual(JSON.parse(Buffer.from(corruptRow.value.bytes)), record);
  });
}
