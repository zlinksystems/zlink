'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind, ZLinkLocationStoreRepository } = require('../../packages/framework/dist/internal');

const STORE_ID = { value: 'store-id' };
const FORMAT = { value: 'zlink:v12:format' };
const LEASE_TTL_MS = 30_000;

const leaseKey = (ownerId) => ({ value: `owner-lease\0${ownerId}` });
const touches = (request, key) =>
  [...request.conditions, ...request.mutations].some((part) => part.key?.value === key.value);

async function put(store, key, bytes) {
  const result = await store.write({ conditions: [], mutations: [{ kind: 'put', key, bytes }] });
  assert.equal(result.kind, 'applied');
}

/** Removes every record, as an operator does, and lets another host create the Store again. */
async function buildAgain(store, storeId) {
  const page = await store.scan({ prefix: '', limit: 1000 });
  await store.write({
    conditions: [],
    mutations: page.value.items.map(({ key }) => ({ kind: 'delete', key }))
  });
  if (storeId !== undefined) await put(store, STORE_ID, storeId);
}

test('hosts that start together share one Store ID', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const read = store.read.bind(store);
  let readers = 0;
  let release;
  const bothRead = new Promise((resolve) => {
    release = resolve;
  });
  t.mock.method(store, 'read', async (key, signal) => {
    const result = await read(key, signal);
    if (key.value === STORE_ID.value && readers < 2) {
      assert.equal(result.kind, 'missing');
      if (++readers === 2) release();
      await bothRead;
    }
    return result;
  });
  const created = [];
  const write = store.write.bind(store);
  t.mock.method(store, 'write', async (request, signal) => {
    const result = await write(request, signal);
    if (request.mutations.some(({ key }) => key.value === STORE_ID.value))
      created.push(result.kind);
    return result;
  });

  const claims = await Promise.all(
    ['first', 'second'].map((ownerId) =>
      new ZLinkLocationStoreRepository(store).claimOwnerLease(ownerId, LEASE_TTL_MS)
    )
  );

  assert.deepEqual(
    claims.map(({ kind }) => kind),
    ['claimed', 'claimed']
  );
  assert.deepEqual(created.sort(), ['applied', 'conflict']);
  assert.equal((await store.read(STORE_ID)).value.bytes.byteLength, 16);
});

test('a lost reply to the creation leaves the created Store ID in use', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const write = store.write.bind(store);
  t.mock.method(
    store,
    'write',
    async (request, signal) => {
      await write(request, signal);
      throw new Error('reply lost');
    },
    { times: 1 }
  );
  const repository = new ZLinkLocationStoreRepository(store);
  assert.equal((await repository.claimOwnerLease('owner', LEASE_TTL_MS)).kind, 'claimed');
  assert.equal((await store.read(STORE_ID)).value.bytes.byteLength, 16);
});

for (const length of [0, 15, 17])
  test(`a Store ID of ${length} bytes is DataLost and stays as it is`, async () => {
    const store = createEmptyInMemoryLocationStoreForTesting();
    const damaged = Buffer.alloc(length, 7);
    await put(store, STORE_ID, damaged);
    await assert.rejects(
      new ZLinkLocationStoreRepository(store).claimOwnerLease('owner', LEASE_TTL_MS),
      (error) =>
        error.kind === ZLinkFrameworkErrorKind.DataLost && error.message.includes(STORE_ID.value)
    );
    assert.deepEqual(Buffer.from((await store.read(STORE_ID)).value.bytes), damaged);
    assert.equal((await store.read(leaseKey('owner'))).kind, 'missing');
  });

for (const [name, storeId] of [
  ['emptied', undefined],
  ['built again', Buffer.alloc(16, 9)]
])
  test(`a host that remembers its Store ID does not claim in a Store that was ${name}`, async () => {
    const store = createEmptyInMemoryLocationStoreForTesting();
    const repository = new ZLinkLocationStoreRepository(store);
    const claimed = await repository.claimOwnerLease('owner', LEASE_TTL_MS);
    assert.equal(claimed.kind, 'claimed');
    await buildAgain(store, storeId);

    assert.deepEqual(await repository.renewOwnerLease(claimed.token, LEASE_TTL_MS), {
      kind: 'storeChanged'
    });
    assert.deepEqual(await repository.claimOwnerLease('owner', LEASE_TTL_MS), {
      kind: 'storeChanged'
    });
    assert.equal((await store.read(leaseKey('owner'))).kind, 'missing');
    const current = await store.read(STORE_ID);
    if (storeId === undefined) assert.equal(current.kind, 'missing');
    else assert.deepEqual(Buffer.from(current.value.bytes), storeId);

    // Joining the new Store starts by forgetting the old one.
    repository.forgetStore();
    assert.equal((await repository.claimOwnerLease('new-owner', LEASE_TTL_MS)).kind, 'claimed');
    assert.equal((await store.read(STORE_ID)).value.bytes.byteLength, 16);
  });

test('a format conversion does not write to a Store that changed under it', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const replacement = Buffer.alloc(16, 9);
  const write = store.write.bind(store);
  let conversions = 0;
  t.mock.method(store, 'write', async (request, signal) => {
    if (!request.mutations.some(({ key }) => key.value === STORE_ID.value) && conversions++ === 0)
      await write({
        conditions: [],
        mutations: [{ kind: 'put', key: STORE_ID, bytes: replacement }]
      });
    return write(request, signal);
  });
  const repository = new ZLinkLocationStoreRepository(store);
  assert.equal(await repository.ensureStoreFormat(), 'storeChanged');
  assert.equal(conversions, 1);
  assert.equal((await store.read(FORMAT)).kind, 'missing');

  repository.forgetStore();
  assert.equal(await repository.ensureStoreFormat(), 'ready');
  assert.equal(Buffer.from((await store.read(FORMAT)).value.bytes).toString(), 'single-store');
});

test('only claims and format batches name the Store ID', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const repository = new ZLinkLocationStoreRepository(store);
  assert.equal(await repository.ensureStoreFormat(), 'ready');
  const writes = t.mock.method(store, 'write');
  const named = async (operation) => {
    const from = writes.mock.callCount();
    const result = await operation();
    const requests = writes.mock.calls.slice(from).map((call) => call.arguments[0]);
    assert.ok(requests.length > 0);
    return { result, named: requests.map((request) => touches(request, STORE_ID)) };
  };
  const claim = await named(() => repository.claimOwnerLease('owner', LEASE_TTL_MS));
  assert.deepEqual(claim.named, [true]);
  const { token } = claim.result;
  assert.deepEqual((await named(() => repository.renewOwnerLease(token, LEASE_TTL_MS))).named, [
    false
  ]);
  assert.deepEqual((await named(() => repository.releaseOwnerLease(token))).named, [false]);
});
