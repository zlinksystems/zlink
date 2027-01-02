'use strict';
// Location runtime §7.1: nothing is submitted after the deadline of the operation. The creation of
// an Actor and of a User Spot uses the same Store call.
const { EmptyLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkInMemoryLocationRepository, ZLinkLocationStoreRepository, ZLinkLocationWriteIntent, ZLinkLocationWriteStatus } = require('../../packages/framework/dist/internal');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  actorAuthorityPayload,
  aggregateDescriptor,
  userSpotReserveRequest
} = require('./helpers/location-aggregate-fixture');
const deferred = require('./helpers/deferred.cjs');

const DEADLINE_MS = 5000;
const ACTOR_TYPE = 'player';

const requests = {
  actor: (target) => ({
    key: { kind: 'actor', globalId: 'late' },
    intent: { stableType: ACTOR_TYPE, requestBytes: Buffer.alloc(1, 1) },
    target,
    capacity: { actors: 1, spots: 0 },
    creatingPayload: actorAuthorityPayload('late', target, 'creating', ACTOR_TYPE)
  }),
  user_spot: (target) => userSpotReserveRequest('late', target)
};

/** Holds the reads of the target node from `hold` on and counts the writes after it. */
class HeldStore extends EmptyLocationStoreForTesting {
  writes = 0;
  reading = deferred();
  answer = undefined;

  hold() {
    this.writes = 0;
    this.answer = deferred();
  }

  async read(key, signal) {
    if (key.value.startsWith('mesh-node\0') && this.answer !== undefined) {
      this.reading.resolve();
      await this.answer.promise;
    }
    return super.read(key, signal);
  }

  async write(request, signal) {
    this.writes++;
    return super.write(request, signal);
  }
}

async function targetOf(store) {
  const lease = await store.claimOwnerLease('owner', 60_000);
  assert.equal(lease.kind, 'claimed');
  const target = {
    meshName: 'mesh',
    nodeRid: 'node',
    nodeLifecycleGeneration: 1n,
    owner: lease.token
  };
  const descriptor = aggregateDescriptor(target, 1);
  descriptor.populationCapacity.actors.limit = 1;
  descriptor.objectCapabilities.push({
    objectKind: 'actor',
    stableType: ACTOR_TYPE,
    policy: 'disabled',
    hasSnapshotAdapter: false,
    limit: 0
  });
  const stored = await store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
  assert.equal(stored.status, ZLinkLocationWriteStatus.Stored);
  return target;
}

for (const kind of ['actor', 'user_spot'])
  for (const provider of [true, false])
    test(`${provider ? 'provider' : 'in-memory'}: a ${kind} creation leaves nothing after its deadline`, async (t) => {
      t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
      const rows = new HeldStore();
      const store = provider
        ? new ZLinkLocationStoreRepository(rows)
        : new ZLinkInMemoryLocationRepository();
      const request = requests[kind](await targetOf(store));
      let submitted = 0;
      const reserve = (deadline) =>
        store.reserve({ ...request, onReserving: () => void submitted++ }, undefined, deadline);
      const deadline = BigInt(Date.now() + DEADLINE_MS);
      rows.hold();
      // The in-memory Store never waits, so its call can only start late.
      const waiting = provider ? reserve(deadline) : undefined;
      if (provider) await rows.reading.promise;
      t.mock.timers.setTime(Number(deadline) + 1);
      rows.answer.resolve();
      await assert.rejects(waiting ?? reserve(deadline), {
        kind: ZLinkFrameworkErrorKind.DeadlineExceeded
      });
      assert.equal(submitted, 0);
      assert.equal(rows.writes, 0);
      const key = encodeAuthorityKey(request.key.kind, request.key.globalId);
      assert.equal((await store.readAuthority(key)).kind, 'missing');

      // The place that the late creation asked for is still free.
      const next = await reserve(BigInt(Date.now() + DEADLINE_MS));
      assert.equal(next.kind, 'reserved');
      assert.equal(next.creating.objectGeneration, 1n);
      assert.equal(submitted, 1);
    });
