const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { test } = require('node:test');
const golden = require('../../scripts/wire-paths').goldenPath;
const vectors = require(golden('aggregate-storage-v1.json'));
const { fixtureInventory } = require('./helpers/aggregate-inventory-golden');
const {
  ZLinkAggregateInventoryStore
} = require('../../packages/framework/dist/runtime/locations/aggregate-inventory-store');
const { storeKey } = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');

const READ_CONCURRENCY_LIMIT = 16;
const MAX_RESTARTS = 8;
const INVENTORY_SCAN_PAGE_ITEMS = 64;

function cleanupFixture() {
  const vector = vectors.cases.find(({ name }) => name === 'two-level-1025');
  const fixture = fixtureInventory(vector);
  assert(fixture.participants.length > READ_CONCURRENCY_LIMIT);
  return fixture;
}

async function populate(provider, records) {
  for (const [key, bytes] of records) {
    await provider.write({
      conditions: [],
      mutations: [{ kind: 'put', key: storeKey(key), bytes }]
    });
  }
}

function trackedProvider(provider, { mutateReadKey, alwaysChange = false } = {}) {
  let activeReads = 0;
  let maximumActiveReads = 0;
  let readCount = 0;
  let scanCount = 0;
  let maximumScanLimit = 0;
  let scanPageCount = 0;
  let changed = false;
  const read = provider.read.bind(provider);
  return {
    provider: {
      ...provider,
      async scan(request, signal) {
        maximumScanLimit = Math.max(maximumScanLimit, request.limit);
        const result = await provider.scan(request, signal);
        if (result.kind === 'page') scanPageCount++;
        if (result.kind === 'page' && result.value.nextCursor === undefined) scanCount++;
        return result;
      },
      async read(key, signal) {
        if (key.value === mutateReadKey && (alwaysChange || !changed)) {
          changed = true;
          const current = await read(key, signal);
          if (current.kind === 'found') {
            await provider.write({
              conditions: [],
              mutations: [{ kind: 'put', key, bytes: current.value.bytes }]
            }, signal);
          }
        }
        activeReads++;
        readCount++;
        maximumActiveReads = Math.max(maximumActiveReads, activeReads);
        try {
          await new Promise((resolve) => setImmediate(resolve));
          return await read(key, signal);
        } finally {
          activeReads--;
        }
      },
      write: provider.write.bind(provider)
    },
    counts: () => ({ maximumActiveReads, readCount, scanCount, scanPageCount, maximumScanLimit })
  };
}

function mutateBeforeFirstDelete(provider, changedKey, changedBytes) {
  let mutated = false;
  let readCount = 0;
  const readVersions = [];
  let versionAfterMutation;
  const read = provider.read.bind(provider);
  const write = provider.write.bind(provider);
  return {
    provider: {
      ...provider,
      async read(key, signal) {
        const result = await read(key, signal);
        if (key.value === changedKey && result.kind === 'found') {
          readCount++;
          readVersions.push(result.value.version.value);
        }
        return result;
      },
      async write(request, signal) {
        if (!mutated && request.mutations.some(({ kind }) => kind === 'delete')) {
          mutated = true;
          await write({ conditions: [], mutations: [{ kind: 'put', key: storeKey(changedKey), bytes: changedBytes }] }, signal);
          const current = await read(storeKey(changedKey), signal);
          versionAfterMutation = current.kind === 'found' ? current.value.version.value : undefined;
        }
        return write(request, signal);
      },
      scan: provider.scan.bind(provider)
    },
    counts: () => ({ mutated, readCount, readVersions, versionAfterMutation })
  };
}

for (const differentBytes of [false, true]) {
  test(`X01 cleanup restarts after delete conflict (${differentBytes ? 'changed' : 'same'} bytes)`, async () => {
    const provider = createEmptyInMemoryLocationStoreForTesting();
    const { fence, records } = cleanupFixture();
    await populate(provider, records);
    const changedKey = [...records.keys()].find((key) => key.endsWith(':0:authorityPayload'));
    const originalBytes = records.get(changedKey);
    const replacementBytes = differentBytes ? Buffer.from(originalBytes).map((value, index) => index === 0 ? value ^ 1 : value) : originalBytes;
    const tracked = mutateBeforeFirstDelete(provider, changedKey, replacementBytes);
    const inventory = new ZLinkAggregateInventoryStore(tracked.provider, () => 'committed');
    const initialValues = new Map();
    for (const key of records.keys()) initialValues.set(key, await provider.read(storeKey(key)));

    if (differentBytes) {
      await assert.rejects(
        inventory.deleteIfAggregateMissing(fence),
        (error) => error.kind === ZLinkFrameworkErrorKind.DataLost
      );
      for (const key of records.keys()) {
        const after = await provider.read(storeKey(key));
        assert(after.kind === 'found', `record preserved: ${key}`);
        if (key === changedKey) {
          assert.deepEqual(Buffer.from(after.value.bytes), Buffer.from(replacementBytes));
          assert.equal(after.value.version.value, tracked.counts().versionAfterMutation);
        } else {
          const before = initialValues.get(key);
          assert(before.kind === 'found');
          assert.deepEqual(Buffer.from(after.value.bytes), Buffer.from(before.value.bytes));
          assert.equal(after.value.version.value, before.value.version.value);
        }
      }
    } else {
      await inventory.deleteIfAggregateMissing(fence);
      assert(tracked.counts().readCount >= 2, 'changed key is reread during restarted validation');
      assert.equal(tracked.counts().readVersions[1], tracked.counts().versionAfterMutation);
      for (const key of records.keys()) assert.equal((await provider.read(storeKey(key))).kind, 'missing');
    }
    assert(tracked.counts().mutated);
  });
}

test('X01 cleanup bounds simultaneous inventory reads for two-level-1025', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const { fence, records } = cleanupFixture();
  await populate(provider, records);
  const tracked = trackedProvider(provider);
  const inventory = new ZLinkAggregateInventoryStore(tracked.provider, () => 'committed');

  await inventory.deleteIfAggregateMissing(fence);

  const counts = tracked.counts();
  assert(counts.readCount > 0, 'cleanup verifies inventory values through provider.read');
  assert(counts.maximumActiveReads <= READ_CONCURRENCY_LIMIT);
  assert.equal(counts.scanCount, 1);
});

test('X01 cleanup scans multiple pages within the inventory page item limit', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const { fence, records } = cleanupFixture();
  await populate(provider, records);
  const tracked = trackedProvider(provider);
  const inventory = new ZLinkAggregateInventoryStore(tracked.provider, () => 'committed');

  await inventory.deleteIfAggregateMissing(fence);

  assert(tracked.counts().scanPageCount > 1, 'cleanup traverses multiple scan pages');
  assert(tracked.counts().maximumScanLimit <= INVENTORY_SCAN_PAGE_ITEMS);
  for (const key of records.keys()) assert.equal((await provider.read(storeKey(key))).kind, 'missing');
});

test('X01 cleanup rescans when a verified record version changes', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const { fence, records } = cleanupFixture();
  await populate(provider, records);
  const changedKey = [...records.keys()].find((key) => key.endsWith(':0:authorityPayload'));
  const tracked = trackedProvider(provider, { mutateReadKey: changedKey });
  const inventory = new ZLinkAggregateInventoryStore(tracked.provider, () => 'committed');

  await inventory.deleteIfAggregateMissing(fence);

  assert(tracked.counts().scanCount >= 2);
  for (const key of records.keys()) assert.equal((await provider.read(storeKey(key))).kind, 'missing');
});

test('X01 cleanup fails after the bounded version-change restarts', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const { fence, records } = cleanupFixture();
  await populate(provider, records);
  const changedKey = [...records.keys()].find((key) => key.endsWith(':0:authorityPayload'));
  const tracked = trackedProvider(provider, { mutateReadKey: changedKey, alwaysChange: true });
  const inventory = new ZLinkAggregateInventoryStore(tracked.provider, () => 'committed');

  await assert.rejects(
    inventory.deleteIfAggregateMissing(fence),
    (error) => {
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.match(error.message, /restart|changed|version/i);
      assert(error.cause);
      return true;
    }
  );

  assert(tracked.counts().scanCount > MAX_RESTARTS);
  assert.equal((await provider.read(storeKey(changedKey))).kind, 'found');
});
