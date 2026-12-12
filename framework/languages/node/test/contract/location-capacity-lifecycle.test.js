const assert = require('node:assert/strict');
const { test } = require('node:test');
const {
  ZLinkInMemoryLocationStore,
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationStoreRepository,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  SHA256_DIGEST_BYTES
} = require('../../packages/framework/dist/runtime/foundation/actor-join-recovery-codec');
const {
  aggregateDescriptor,
  actorAuthorityPayload,
  userSpotReserveRequest
} = require('./helpers/location-aggregate-fixture');

for (const [backend, createStore] of [
  ['provider', () => new ZLinkLocationStoreRepository(new ZLinkInMemoryProviderLocationStore())],
  ['in-memory', () => new ZLinkInMemoryLocationStore()]
]) {
  for (const limitedBy of ['actors', 'spots', 'spot type']) {
    test(`${backend}: old lifecycle reservations count against the ${limitedBy} limit`, async () => {
      const store = createStore();
      const lease = await store.claimOwnerLease('capacity-owner', 60_000);
      assert.equal(lease.kind, 'claimed');
      const previous = {
        meshName: 'play',
        nodeRid: 'room-node',
        nodeLifecycleGeneration: 1n,
        owner: lease.token
      };
      const current = { ...previous, nodeLifecycleGeneration: 2n };
      async function publish(target) {
        const descriptor = aggregateDescriptor(target, 1);
        if (limitedBy === 'actors') {
          descriptor.populationCapacity.actors.limit = 1;
        } else if (limitedBy === 'spots') {
          descriptor.populationCapacity.spotTypes[0].limit = 2;
          descriptor.objectCapabilities[0].limit = 2;
        } else {
          descriptor.populationCapacity.spots.limit = 2;
        }
        const result = await store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
        assert.equal(result.status, ZLinkLocationWriteStatus.Stored);
      }
      const request = (globalId, target) => limitedBy === 'actors'
        ? {
            key: { kind: 'actor', globalId },
            intent: {
              stableType: 'worker',
              requestContentReference: 'inline-v1:' + Buffer.from(globalId).toString('base64url'),
              requestSha256: Buffer.alloc(SHA256_DIGEST_BYTES),
              requestEncodedSize: 1n
            },
            target,
            creatingPayload: actorAuthorityPayload(globalId, target, 'creating', 'worker'),
            capacity: { actors: 1, spots: 0 }
          }
        : userSpotReserveRequest(globalId, target);
      await publish(previous);
      const first = request('first-room', previous);
      const reserved = await store.reserve(first);
      assert.equal(reserved.kind, 'reserved');
      await store.removeMeshNode(
        { meshName: previous.meshName, rid: previous.nodeRid },
        previous.owner
      );
      await publish(current);

      const second = request('second-room', current);
      const blocked = await store.reserve(second);
      assert.equal(blocked.kind, 'placementCapacityExhausted');

      const key = encodeAuthorityKey(first.key.kind, first.key.globalId);
      assert.equal(
        await store.releaseEndedReservation(key, reserved.creating.storeVersion.value),
        true
      );
      assert.equal((await store.readAuthority(key)).kind, 'missing');
      assert.equal((await store.reserve(second)).kind, 'reserved');
      const { populationCapacity } = (await store.listMeshNodes(current.meshName)).items[0];
      if (limitedBy === 'actors') {
        assert.equal(populationCapacity.actors.reserved, 1);
      } else {
        assert.equal(populationCapacity.spots.reserved, 1);
        assert.equal(populationCapacity.spotTypes[0].reserved, 1);
      }
    });
  }
}
