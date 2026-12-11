'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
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
