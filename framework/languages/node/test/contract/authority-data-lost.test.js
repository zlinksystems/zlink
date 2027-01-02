'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');
const {
  createReadyActor,
  registerAggregateActorNode
} = require('./helpers/location-aggregate-actor-fixture');
const { RoutingId } = require('@zlink-systems/zlink');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const { ZLinkLocationStoreRepository } = require('../../packages/framework/dist/internal');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkAuthoritySpotRouteResolver
} = require('../../packages/framework/dist/runtime/locations/resolvers');

const {
  messageFlowDelivery
} = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');

async function assertHealthyAuthorityPages(repository) {
  const first = await repository.listAuthorities('zla1:a:', undefined, 2);
  assert.equal(first.kind, 'page');
  assert.deepEqual(
    first.items.map(({ key }) => key.value),
    ['zla1:a:9:b-healthy']
  );
  assert.ok(first.nextCursor);
  const second = await repository.listAuthorities('zla1:a:', first.nextCursor, 2);
  assert.equal(second.kind, 'page');
  assert.deepEqual(
    second.items.map(({ key }) => key.value),
    ['zla1:a:9:c-healthy']
  );
  assert.equal(second.nextCursor, undefined);
}

async function assertStoreRowPreserved(provider, key, before) {
  const after = await provider.read(key);
  assert.equal(after.kind, 'found');
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.bytes, before.value.bytes);
}

test('a corrupt Spot authority payload surfaces DataLost and leaves the Store row intact', async (t) => {
  const spotId = RoutingId.from('damaged-room');
  const nodeRid = RoutingId.from('node');
  const storeKey = { value: 'authority\0spot\0damaged-room' };
  const payload = encodeServiceUserSpotAuthorityPayload({
    state: 'ready',
    stableType: 'game',
    spotId: String(spotId),
    ownerId: 'owner',
    ownerLeaseGeneration: 1n,
    ownerMeshName: 'play',
    ownerNodeRid: String(nodeRid),
    ownerNodeGeneration: 1n
  });
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const repository = new ZLinkLocationStoreRepository(provider);
  const row = {
    recordVersion: 1,
    payload: payload.toString('base64'),
    objectGeneration: '1',
    authorityOwnerGeneration: '1',
    ownerId: 'owner',
    ownerLeaseGeneration: '1',
    allocation: {
      state: 'active',
      objectKind: 'userSpot',
      stableType: 'game',
      descriptor: { meshName: 'play', routingIdHex: nodeRid.toHex() },
      descriptorLifecycleGeneration: '1',
      capacity: { actors: 0, spots: 1, spotType: null }
    },
    pendingCreation: null
  };
  async function put(bytes) {
    assert.equal(
      (await provider.write({
        conditions: [],
        mutations: [{ kind: 'put', key: storeKey, bytes }]
      })).kind,
      'applied'
    );
  }
  const resolver = new ZLinkAuthoritySpotRouteResolver(repository, (name) => name);
  await put(Buffer.from(JSON.stringify(row)));
  const writes = t.mock.method(provider, 'write');
  assert.equal((await resolver.resolve(spotId)).authorityState, 'ready');
  assert.equal(writes.mock.callCount(), 0);

  payload[payload.length - 1] ^= 1;
  row.payload = payload.toString('base64');
  const corrupt = Buffer.from(JSON.stringify(row));
  await put(corrupt);

  const uncached = new ZLinkAuthoritySpotRouteResolver(repository, (name) => name);
  const isDataLost = (error) => {
    assert.equal(error.kind, ZLinkFrameworkErrorKind.DataLost, error.message);
    return true;
  };
  async function observeIsolation(key, read) {
    const original = await provider.read(key);
    assert.equal(original.kind, 'found');
    writes.mock.resetCalls();
    await assert.rejects(read(), isDataLost);
    await assertStoreRowPreserved(provider, key, original);
    assert.equal(
      writes.mock.callCount(),
      2,
      'one atomic isolation and one conditional timestamp write'
    );
    const {
      arguments: [batch],
      result
    } = writes.mock.calls[0];
    const applied = await result;
    assert.equal(applied.kind, 'applied');
    const marker = batch.mutations.find((m) => m.key.value.startsWith('authority-isolation\0'));
    const markerVersion = applied.putVersions.find((m) => m.key.value === marker.key.value).version;
    const record = JSON.parse(Buffer.from(marker.bytes));
    assert.equal(record.isolatedAtStoreMs, null);
    const stamp = writes.mock.calls[1].arguments[0];
    assert.deepEqual(stamp.conditions, [
      { kind: 'version', key: marker.key, expected: markerVersion }
    ]);
    assert.equal(stamp.mutations.length, 1);
    assert.equal(stamp.mutations[0].key.value, marker.key.value);
    assert.deepEqual(JSON.parse(Buffer.from(stamp.mutations[0].bytes)), {
      ...record,
      isolatedAtStoreMs: applied.storeNow.getTime()
    });
    assert.ok(
      batch.conditions.some(
        (condition) =>
          condition.kind === 'version' &&
          condition.key.value === key.value &&
          condition.expected.value === original.value.version.value
      )
    );
    assert.equal(batch.mutations.length, 2);
    for (const mutation of batch.mutations) {
      assert.notEqual(mutation.key.value, key.value);
      assert.equal((await provider.read(mutation.key)).kind, 'found');
    }
    return batch;
  }

  const first = await observeIsolation(storeKey, () => uncached.resolve(spotId));
  const authority = encodeAuthorityKey('user_spot', String(spotId));
  const before = await provider.read(storeKey);
  const isolated = new Map();
  for (const { key } of first.mutations) isolated.set(key.value, await provider.read(key));
  await assert.rejects(repository.readAuthority(authority), isDataLost);
  await assert.rejects(
    repository.compareExchangeAuthority(authority, before.value.version, { kind: 'delete' }),
    isDataLost
  );
  for (const { key } of first.mutations) {
    await assertStoreRowPreserved(provider, key, isolated.get(key.value));
  }
  const after = await provider.read(storeKey);
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.bytes, corrupt);

  // Only the domain revision is shared by two isolated IDs (Location runtime §3.5).
  const other = { value: 'authority\0actor\0damaged-player' };
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: other, bytes: Buffer.from('{') }]
  });
  const second = await observeIsolation(other, () =>
    repository.readAuthority(encodeAuthorityKey('actor', 'damaged-player'))
  );
  const shared = second.mutations.filter(({ key }) => isolated.has(key.value));
  assert.equal(shared.length, 1);
  const revision = shared[0].key;
  assert.notDeepEqual(
    (await provider.read(revision)).value.version,
    isolated.get(revision.value).value.version
  );
  for (const batch of [first, second]) {
    const marker = batch.mutations.find(({ key }) => key.value !== revision.value);
    assert.equal(marker.kind, 'put');
    assert.ok(
      batch.conditions.some(
        (condition) => condition.kind === 'missing' && condition.key.value === marker.key.value
      )
    );
  }

  payload[payload.length - 1] ^= 1;
  row.payload = payload.toString('base64');
  delete row.allocation.descriptor.routingIdHex;
  await put(Buffer.from(JSON.stringify(row)));
  await assert.rejects(repository.readAuthority(authority), isDataLost);
});


test('authority scan skips a damaged aggregate participant and returns healthy IDs across pages', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const repository = new ZLinkLocationStoreRepository(provider);
  const aggregateId = '11020304-0506-0708-090a-0b0c0d0e0f10';
  const damagedId = 'a-damaged';
  const participantKey = { value: 'authority\0actor\0' + damagedId };
  const makeRow = (id) => ({
    recordVersion: 1,
    payload: actorAuthorityPayload(id, {
      owner: { ownerId: 'source', leaseGeneration: 1n },
      meshName: 'mesh',
      nodeRid: 'source',
      nodeLifecycleGeneration: 1n
    }, 'ready', 'Player').toString('base64'),
    objectGeneration: '1',
    authorityOwnerGeneration: '1',
    ownerId: 'source',
    ownerLeaseGeneration: '1',
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh', routingIdHex: '736f75726365' },
      descriptorLifecycleGeneration: '1',
      capacity: { actors: 1, spots: 0, spotType: null }
    },
    pendingCreation: null
  });
  const participant = {
    ...makeRow(damagedId),
    aggregate: {
      aggregateId,
      aggregateGeneration: '1',
      index: 0,
      expectedStoreVersion: 'source-version',
      ownerTransition: 'newOwner',
      targetAuthorityOwnerGeneration: '2',
      authorityPayloadSha256: 'ab'.repeat(32),
      membershipMutationSha256: 'cd'.repeat(32)
    }
  };
  const result = await provider.write({
    conditions: [],
    mutations: [
      [participantKey.value, participant],
      ['authority\0actor\0b-healthy', makeRow('b-healthy')],
      ['authority\0actor\0c-healthy', makeRow('c-healthy')],
      [`zlink:v11:aggregate:${aggregateId}:1`, {
        aggregateGeneration: '1',
        aggregateId,
        capacity: { actors: 0, spotType: null, spots: 0 },
        inventoryDigestSha256: 'ef'.repeat(32),
        participantCount: 1,
        state: 'prepared',
        targetDescriptor: { meshName: 'mesh', routingIdHex: '746172676574' },
        targetDescriptorLifecycleGeneration: '1',
        targetOwner: { ownerId: 'target', ownerLeaseGeneration: '1' }
      }]
    ].map(([value, row]) => ({
      kind: 'put',
      key: { value },
      bytes: Buffer.from(JSON.stringify(row))
    }))
  });
  assert.equal(result.kind, 'applied');

  const before = await provider.read(participantKey);
  await assertHealthyAuthorityPages(repository);
  await assert.rejects(repository.readAuthority(encodeAuthorityKey('actor', damagedId)), {
    kind: ZLinkFrameworkErrorKind.DataLost,
    message: /a-damaged.*unreadable/
  });
  await assertStoreRowPreserved(provider, participantKey, before);
});

for (const operation of ['list', 'owner cleanup']) {
  test(`Q01 authority ${operation} isolates an empty identity in the Store key`, async (t) => {
    const provider = createEmptyInMemoryLocationStoreForTesting();
    const repository = new ZLinkLocationStoreRepository(provider);
    const { allocation } = await registerAggregateActorNode(
      repository,
      { meshName: 'mesh', nodeRid: 'source', nodeLifecycleGeneration: 1n },
      'source',
      'Player'
    );
    const ids = ['b-healthy', 'c-healthy'];
    for (const id of ids) await createReadyActor(repository, id, 'Player', allocation);
    const healthy = await provider.read({ value: 'authority\0actor\0b-healthy' });
    assert.equal(healthy.kind, 'found');
    const malformed = { value: 'authority\0actor\0' };
    assert.equal((await provider.write({
      conditions: [],
      mutations: [{ kind: 'put', key: malformed, bytes: healthy.value.bytes }]
    })).kind, 'applied');
    const before = await provider.read(malformed);
    assert.equal(before.kind, 'found');
    const diagnostics = t.mock.method(messageFlowDelivery(), 'submit', () => {});

    if (operation === 'list') {
      await assertHealthyAuthorityPages(repository);
    } else {
      assert.equal(await repository.removeAllByOwner(allocation.owner), 2n);
      for (const id of ids) {
        assert.equal((await repository.readAuthority(encodeAuthorityKey('actor', id))).kind, 'missing');
      }
    }

    const dataLost = diagnostics.mock.calls
      .map(({ arguments: [, record] }) => record)
      .filter(({ marker }) => marker === 'authority_data_lost');
    assert.equal(dataLost.length, 1);
    assert.equal(dataLost[0].level, 'error');
    assert.deepEqual(dataLost[0].detail, {
      objectKind: 'actor',
      objectId: '',
      storeKey: malformed.value
    });
    await assertStoreRowPreserved(provider, malformed, before);
  });
}

test('an obsolete .NET authority marker reports DataLost and retains the row', async () => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const repository = new ZLinkLocationStoreRepository(store);
  const authority = 'authority\0actor\0dotnet';
  const sourceTarget = {
    meshName: 'mesh',
    nodeRid: 'source',
    nodeLifecycleGeneration: 1n,
    owner: { ownerId: 'source', leaseGeneration: 1n }
  };
  const record = {
    recordVersion: 1,
    payload: actorAuthorityPayload('dotnet', sourceTarget, 'ready', 'Player').toString('base64'),
    objectGeneration: '3',
    authorityOwnerGeneration: '4',
    ownerId: sourceTarget.owner.ownerId,
    ownerLeaseGeneration: String(sourceTarget.owner.leaseGeneration),
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: {
        meshName: sourceTarget.meshName,
        routingIdHex: Buffer.from(sourceTarget.nodeRid).toString('hex')
      },
      descriptorLifecycleGeneration: String(sourceTarget.nodeLifecycleGeneration),
      capacity: { actors: 1, spots: 0, spotType: null }
    },
    pendingCreation: null,
    aggregateFence: {
      aggregateId: '11020304-0506-0708-090a-0b0c0d0e0f10',
      aggregateGeneration: '1'
    },
    aggregateParticipantIndex: 0
  };
  assert.equal(
    (await store.write({
      conditions: [],
      mutations: [{ kind: 'put', key: { value: authority }, bytes: Buffer.from(JSON.stringify(record)) }]
    })).kind,
    'applied'
  );
  const snapshot = async () => {
    const page = await store.scan({ prefix: '', limit: 1000 });
    return Object.fromEntries(
      page.value.items.map(({ key, value }) => [key.value, Buffer.from(value.bytes)])
    );
  };
  const before = await snapshot();
  const original = await store.read({ value: authority });
  await assert.rejects(repository.readAuthority(encodeAuthorityKey('actor', 'dotnet')), {
    kind: ZLinkFrameworkErrorKind.DataLost,
    message: /dotnet.*unreadable/
  });
  const {
    ['authority-isolation\0actor\0dotnet']: isolation,
    ['authority-isolation-revision']: revision,
    ...preserved
  } = await snapshot();
  assert.deepEqual(preserved, before);
  await assertStoreRowPreserved(store, { value: authority }, original);
  const marker = JSON.parse(isolation);
  assert.equal(marker.brokenRawVersion, original.value.version.value);
  assert.equal(marker.kind, 'actor');
  assert.equal(marker.id, 'dotnet');
  assert.deepEqual(JSON.parse(revision), { recordVersion: 1, revision: '1' });
});
