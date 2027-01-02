const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { ZLinkHostServiceRelocationRuntime, ZLinkLocationStoreRepository } = require('../../packages/framework/dist/internal');
const {
  ZLinkInMemoryLocationRepository
} = require('../../packages/framework/dist/runtime/locations/in-memory-location-store');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const deferred = require('./helpers/deferred.cjs');
const {
  createReadyUserSpot,
  userSpotAuthorityPayload
} = require('./helpers/location-aggregate-fixture');
const { registerAggregateActorNode } = require('./helpers/location-aggregate-actor-fixture');

const spotId = 'room-abort';
const key = encodeAuthorityKey('user_spot', spotId);

for (const [backend, createStore] of [
  ['InMemory', () => new ZLinkInMemoryLocationRepository()],
  [
    'provider repository',
    () => new ZLinkLocationStoreRepository(createEmptyInMemoryLocationStoreForTesting())
  ]
]) {
  for (const scenario of [
    'payload changed',
    'next relocation',
    'progress removed',
    'owner generation changed',
    'authority removed'
  ]) {
    test(`${backend}: abort cleanup after source restoration with ${scenario}`, async (t) => {
      const store = createStore();
      const { allocation: source } = await registerAggregateActorNode(
        store,
        { meshName: 'mesh', nodeRid: 'source', nodeLifecycleGeneration: 1n },
        'source',
        'player'
      );
      const ready = await createReadyUserSpot(store, spotId, source);
      const relocationId = randomUUID();
      const fence = {
        nodeRid: Buffer.from(source.nodeRid).toString('hex'),
        nodeGeneration: source.nodeLifecycleGeneration,
        ownerId: ready.ownerId,
        ownerLeaseGeneration: ready.ownerLeaseGeneration
      };
      const progress = {
        relocationId,
        phase: 'preparing',
        source: fence,
        target: null,
        coordinator: { ...fence, expectedStoreVersion: ready.storeVersion.value },
        sourceInventorySha256: '0'.repeat(64),
        applicationVersion: 1n
      };
      const publish = await store.compareExchangeAuthority(key, ready.storeVersion, {
        kind: 'put',
        generationTransition: 'preserve',
        payload: ready.payload,
        relocation: progress
      });
      assert.equal(publish.kind, 'stored');
      const cleanup = t.mock.method(store, 'deleteAggregateInventoryIfUnclaimed');
      const runtime = new ZLinkHostServiceRelocationRuntime({ locationStore: () => store });
      const restoreEntered = deferred();
      const restoreGate = deferred();
      const abort = runtime.releaseSourceAuthority(
        {
          aggregateId: relocationId,
          aggregateGeneration: 1n,
          participants: [{ key: key.value, objectKind: 'user_spot' }],
          memberships: []
        },
        ready,
        () => {
          restoreEntered.resolve();
          return restoreGate.promise;
        }
      );
      let changed;
      try {
        await Promise.race([restoreEntered.promise, abort]);
        const aborted = await store.readAuthority(key);
        assert.equal(aborted.relocation.phase, 'aborted');
        const mutation = {
          kind: 'put',
          generationTransition:
            scenario === 'owner generation changed' ? 'reincarnate' : 'preserve',
          payload: userSpotAuthorityPayload(spotId, source, 'closing')
        };
        if (scenario === 'next relocation')
          mutation.relocation = { ...progress, relocationId: randomUUID() };
        if (scenario === 'progress removed') mutation.relocation = null;
        const written = await store.compareExchangeAuthority(
          key,
          aborted.storeVersion,
          scenario === 'authority removed' ? { kind: 'delete' } : mutation
        );
        assert.equal(written.kind, scenario === 'authority removed' ? 'deleted' : 'stored');
        changed = await store.readAuthority(key);
      } finally {
        restoreGate.resolve();
        await abort;
      }
      const { storeNow: _observedAt, ...observed } = await store.readAuthority(key);
      const { storeNow: _changedAt, ...expected } = changed;
      if (scenario === 'payload changed') {
        assert.notDeepEqual(observed.storeVersion, expected.storeVersion);
        assert.equal(observed.relocation, undefined);
        assert.deepEqual(
          { ...observed, relocation: undefined },
          { ...expected, storeVersion: observed.storeVersion, relocation: undefined }
        );
        assert.equal(cleanup.mock.callCount(), 1);
        assert.deepEqual(cleanup.mock.calls[0].arguments[0], {
          aggregateId: { value: relocationId },
          aggregateGeneration: 1n
        });
      } else {
        assert.deepEqual(observed, expected);
        assert.equal(cleanup.mock.callCount(), 1);
        assert.deepEqual(cleanup.mock.calls[0].arguments[0], {
          aggregateId: { value: relocationId },
          aggregateGeneration: 1n
        });
      }
    });
  }
}
