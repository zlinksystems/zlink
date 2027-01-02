'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind, ZLinkInMemoryLocationRepository, ZLinkInternalMeshNodeWriteIntent, ZLinkLocationStoreRepository, ZLinkLocationWriteIntent, ZLinkLocationWriteStatus } = require('../../packages/framework/dist/internal');
const {
  aggregateDescriptor,
  createReadyUserSpot,
  userSpotReserveRequest
} = require('./helpers/location-aggregate-fixture');

const FENCING_MARGIN_MS = 5_000;
/** Isolation timeout (TTL + 30 s) + fencing margin - TTL. */
const RELEASE_WAIT_MS = 35_000;
const waiting = { kind: ZLinkFrameworkErrorKind.Unavailable };

/** A Store whose time and a process whose monotonic clock move apart. */
function fixture(storage) {
  let storeMs = Date.UTC(2026, 6, 3);
  let monotonicMs = 0;
  const now = () => new Date(storeMs);
  const provider = storage === 'provider' ? createEmptyInMemoryLocationStoreForTesting(now) : undefined;
  const store =
    provider === undefined
      ? new ZLinkInMemoryLocationRepository(now, () => monotonicMs, FENCING_MARGIN_MS)
      : new ZLinkLocationStoreRepository(
          provider,
          now,
          undefined,
          () => monotonicMs,
          FENCING_MARGIN_MS
        );
  async function host(name, { leaseTtlMs = 600_000, nodeRid = name, lifecycle } = {}) {
    const lease = await store.claimOwnerLease(name, leaseTtlMs, undefined, lifecycle);
    assert.equal(lease.kind, 'claimed');
    const target = {
      meshName: 'play',
      nodeRid,
      nodeLifecycleGeneration: lease.token.leaseGeneration,
      owner: lease.token
    };
    const publish = (intent = ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim) =>
      store.updateMeshNode(aggregateDescriptor(target, 4), intent);
    return { target, publish };
  }
  return {
    provider,
    store,
    host,
    pass(storeElapsed, monotonicElapsed) {
      storeMs += storeElapsed;
      monotonicMs += monotonicElapsed;
    }
  };
}

async function publish(host) {
  assert.equal(
    (await host.publish(ZLinkLocationWriteIntent.NewClaim)).status,
    ZLinkLocationWriteStatus.Stored
  );
}

for (const storage of ['provider', 'in-memory']) {
  for (const [first, storeStep, monotonicStep] of [
    ['Store time', RELEASE_WAIT_MS, RELEASE_WAIT_MS - 1],
    ['the monotonic clock', RELEASE_WAIT_MS - 1, RELEASE_WAIT_MS]
  ])
    test(`${storage}: a release waits for both clocks when ${first} runs ahead`, async () => {
      const f = fixture(storage);
      const old = await f.host('old', { leaseTtlMs: 100 });
      await publish(old);
      await createReadyUserSpot(f.store, 'room', old.target);
      f.pass(101, 0);
      const next = await f.host('next');
      await publish(next);
      const create = () => f.store.reserve(userSpotReserveRequest('room', next.target));
      await assert.rejects(create(), waiting);
      f.pass(storeStep, monotonicStep);
      await assert.rejects(create(), waiting);
      f.pass(RELEASE_WAIT_MS - storeStep, RELEASE_WAIT_MS - monotonicStep);
      assert.equal((await create()).kind, 'reserved');
    });

  test(`${storage}: records of one ended token share its wait, another token starts its own`, async () => {
    const f = fixture(storage);
    const first = await f.host('first', { leaseTtlMs: 100 });
    const second = await f.host('second', { leaseTtlMs: 100 });
    for (const [host, spots] of [
      [first, ['a', 'b']],
      [second, ['c']]
    ]) {
      await publish(host);
      for (const spotId of spots) await createReadyUserSpot(f.store, spotId, host.target);
    }
    f.pass(101, 101);
    const next = await f.host('next');
    await publish(next);
    const create = (spotId) => f.store.reserve(userSpotReserveRequest(spotId, next.target));
    await assert.rejects(create('a'), waiting);
    f.pass(RELEASE_WAIT_MS, RELEASE_WAIT_MS);
    assert.equal((await create('b')).kind, 'reserved');
    await assert.rejects(create('c'), waiting);
  });

  test(`${storage}: a later lease of the same owner starts its own wait`, async () => {
    const f = fixture(storage);
    for (const spotId of ['before', 'after']) {
      const host = await f.host('again', { leaseTtlMs: 100 });
      await publish(host);
      await createReadyUserSpot(f.store, spotId, host.target);
      f.pass(101, 101);
    }
    const next = await f.host('next');
    await publish(next);
    const create = (spotId) => f.store.reserve(userSpotReserveRequest(spotId, next.target));
    await assert.rejects(create('before'), waiting);
    f.pass(RELEASE_WAIT_MS, RELEASE_WAIT_MS);
    await assert.rejects(create('after'), waiting);
    assert.equal((await create('before')).kind, 'reserved');
  });

  test(`${storage}: a fixed RID waits only when an earlier descriptor is there`, async () => {
    const f = fixture(storage);
    const old = await f.host('old', { leaseTtlMs: 100, nodeRid: 'fixed' });
    assert.equal((await old.publish()).status, ZLinkLocationWriteStatus.Stored);
    f.pass(101, 101);
    const next = await f.host('next', { nodeRid: 'fixed' });
    await assert.rejects(next.publish(), waiting);
    f.pass(RELEASE_WAIT_MS, RELEASE_WAIT_MS);
    assert.equal((await next.publish()).status, ZLinkLocationWriteStatus.Stored);
  });
}

test('the wait follows the isolation timeout of the host', async () => {
  const f = fixture('provider');
  const old = await f.host('old', { leaseTtlMs: 100, nodeRid: 'fixed' });
  await publish(old);
  f.pass(101, 101);
  const lifecycle = { releaseWaitMs: 60_000, async close() {} };
  const next = await f.host('next', { nodeRid: 'fixed', lifecycle });
  await assert.rejects(next.publish(), waiting);
  f.pass(59_999, 59_999);
  await assert.rejects(next.publish(), waiting);
  f.pass(1, 1);
  assert.equal((await next.publish()).status, ZLinkLocationWriteStatus.Stored);
});

test('a wait that started in one Store does not count in the next', async () => {
  const f = fixture('provider');
  const old = await f.host('old', { leaseTtlMs: 100, nodeRid: 'fixed' });
  await publish(old);
  f.pass(101, 101);
  const next = await f.host('next', { nodeRid: 'fixed' });
  await assert.rejects(next.publish(), waiting);
  f.pass(RELEASE_WAIT_MS, RELEASE_WAIT_MS);
  f.store.forgetStore();
  await assert.rejects(next.publish(), waiting);
});
