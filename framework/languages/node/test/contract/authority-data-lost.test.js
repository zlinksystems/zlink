'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');
const { RoutingId } = require('@zlink-systems/zlink');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const {
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/internal');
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

test('a corrupt Spot authority payload surfaces DataLost and leaves the Store row intact', async () => {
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
  const provider = new ZLinkInMemoryProviderLocationStore();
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
  assert.equal((await resolver.resolve(spotId)).authorityState, 'ready');

  payload[payload.length - 1] ^= 1;
  row.payload = payload.toString('base64');
  const corrupt = Buffer.from(JSON.stringify(row));
  await put(corrupt);

  const uncached = new ZLinkAuthoritySpotRouteResolver(repository, (name) => name);
  const isDataLost = (error) => {
    assert.equal(error.kind, ZLinkFrameworkErrorKind.DataLost, error.message);
    return true;
  };
  await assert.rejects(uncached.resolve(spotId), isDataLost);
  const authority = encodeAuthorityKey('user_spot', String(spotId));
  const before = await provider.read(storeKey);
  await assert.rejects(
    repository.compareExchangeAuthority(authority, before.value.version, { kind: 'delete' }),
    isDataLost
  );
  const after = await provider.read(storeKey);
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.bytes, corrupt);

  payload[payload.length - 1] ^= 1;
  row.payload = payload.toString('base64');
  delete row.allocation.descriptor.routingIdHex;
  await put(Buffer.from(JSON.stringify(row)));
  await assert.rejects(repository.readAuthority(authority), isDataLost);
});


function readyActorRow(id) {
  return {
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
  };
}

test('authority scan skips a damaged aggregate participant and returns healthy IDs across pages', async () => {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const repository = new ZLinkLocationStoreRepository(provider);
  const aggregateId = '11020304-0506-0708-090a-0b0c0d0e0f10';
  const damagedId = 'a-damaged';
  const participantKey = { value: 'authority\0actor\0' + damagedId };
  const participant = {
    ...readyActorRow(damagedId),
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
      ['authority\0actor\0b-healthy', readyActorRow('b-healthy')],
      ['authority\0actor\0c-healthy', readyActorRow('c-healthy')],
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
  const first = await repository.listAuthorities('zla1:a:', undefined, 2);
  assert.equal(first.kind, 'page');
  assert.deepEqual(first.items.map(({ key }) => key.value), ['zla1:a:9:b-healthy']);
  assert.ok(first.nextCursor);
  const second = await repository.listAuthorities('zla1:a:', first.nextCursor, 2);
  assert.equal(second.kind, 'page');
  assert.deepEqual(second.items.map(({ key }) => key.value), ['zla1:a:9:c-healthy']);
  assert.equal(second.nextCursor, undefined);
  await assert.rejects(repository.readAuthority(encodeAuthorityKey('actor', damagedId)), {
    kind: ZLinkFrameworkErrorKind.DataLost,
    message: /a-damaged.*unreadable/
  });
  const after = await provider.read(participantKey);
  assert.equal(after.kind, 'found');
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.bytes, before.value.bytes);
});

for (const operation of ['list', 'owner cleanup']) {
  test(`Q01 authority ${operation} isolates an empty identity in the Store key`, async (t) => {
    const provider = new ZLinkInMemoryProviderLocationStore();
    const repository = new ZLinkLocationStoreRepository(provider);
    const lease = await repository.claimOwnerLease('source', 60_000);
    assert.equal(lease.kind, 'claimed');
    const malformed = { value: 'authority\0actor\0' };
    const rows = [
      [malformed.value, 'b-healthy'],
      ['authority\0actor\0b-healthy', 'b-healthy'],
      ['authority\0actor\0c-healthy', 'c-healthy']
    ];
    assert.equal((await provider.write({
      conditions: [],
      mutations: rows.map(([value, id]) => ({
        kind: 'put',
        key: { value },
        bytes: Buffer.from(JSON.stringify(readyActorRow(id)))
      }))
    })).kind, 'applied');
    const before = await provider.read(malformed);
    assert.equal(before.kind, 'found');
    const diagnostics = t.mock.method(messageFlowDelivery(), 'submit', () => {});

    if (operation === 'list') {
      const first = await repository.listAuthorities('zla1:a:', undefined, 2);
      assert.equal(first.kind, 'page');
      assert.deepEqual(first.items.map(({ key }) => key.value), ['zla1:a:9:b-healthy']);
      assert.ok(first.nextCursor);
      const second = await repository.listAuthorities('zla1:a:', first.nextCursor, 2);
      assert.equal(second.kind, 'page');
      assert.deepEqual(second.items.map(({ key }) => key.value), ['zla1:a:9:c-healthy']);
      assert.equal(second.nextCursor, undefined);
    } else {
      assert.equal(await repository.removeAllByOwner(lease.token), 2n);
      for (const [value] of rows.slice(1)) {
        assert.equal((await provider.read({ value })).kind, 'missing');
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
    const after = await provider.read(malformed);
    assert.equal(after.kind, 'found');
    assert.deepEqual(after.value.version, before.value.version);
    assert.deepEqual(after.value.bytes, before.value.bytes);
  });
}
