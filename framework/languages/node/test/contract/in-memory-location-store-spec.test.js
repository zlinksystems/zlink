'use strict';

const { createInMemoryLocationStoreForTesting, getInMemoryLocationStoreStatsForTesting } = require('./fixtures/in-memory-location-store');
const test = require('node:test');
const assert = require('node:assert/strict');
const framework = require('../../packages/framework/dist');
const { storeKey } = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');

const OWNER_COUNTER_KEY = 'zlink:v11:owner-counter';
const GENERATION_FLOOR_KEY = 'zlink:v12:generation-floor';

test('public constructor seeds only the two counter keys', async () => {
  const store = new framework.ZLinkInMemoryLocationStore();

  const scan = await store.scan({ prefix: '', limit: 100 });
  assert.equal(scan.kind, 'page');
  assert.equal(scan.value.nextCursor, undefined);
  assert.equal(scan.value.items.length, 2);
  assert.equal(scan.value.items[0].key.value, OWNER_COUNTER_KEY);
  assert.ok(BigInt(Buffer.from(scan.value.items[0].value.bytes).toString('utf8')) >= 1n);
  assert.equal(scan.value.items[0].value.expiresAt, undefined);
  assert.equal(scan.value.items[1].key.value, GENERATION_FLOOR_KEY);
  assert.ok(BigInt(Buffer.from(scan.value.items[1].value.bytes).toString('utf8')) >= 1n);
  assert.equal(scan.value.items[1].value.expiresAt, undefined);
});

test('separate instances issue different versions and do not share records', async () => {
  const first = new framework.ZLinkInMemoryLocationStore();
  const second = new framework.ZLinkInMemoryLocationStore();
  const key = storeKey('spec.isolation/key');

  const firstWrite = await first.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Buffer.from('one', 'utf8') }]
  });
  const secondWrite = await second.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Buffer.from('two', 'utf8') }]
  });

  assert.equal(firstWrite.kind, 'applied');
  assert.equal(secondWrite.kind, 'applied');
  assert.notEqual(firstWrite.putVersions[0].version.value, secondWrite.putVersions[0].version.value);

  const onlyInFirst = storeKey('spec.isolation/only-first');
  const writeOnly = await first.write({
    conditions: [],
    mutations: [{ kind: 'put', key: onlyInFirst, bytes: Buffer.from([1]) }]
  });
  assert.equal(writeOnly.kind, 'applied');
  const missingInSecond = await second.read(onlyInFirst);
  assert.equal(missingInSecond.kind, 'missing');
});

test('storeNow follows monotonic elapsed time across system clock jumps', async () => {
  let wallMs = 1_700_000_000_000;
  let monotonicNs = 1_000_000_000n;
  const store = createInMemoryLocationStoreForTesting({
    wallClock: () => wallMs,
    monotonicNs: () => monotonicNs
  });
  const key = storeKey('spec.clock/key');

  const write = await store.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Buffer.from('payload', 'utf8'), retentionMs: 10_000 }]
  });
  assert.equal(write.kind, 'applied');
  const originNowMs = write.storeNow.getTime();

  wallMs += 2 * 3_600_000;
  const afterForward = await store.read(key);
  assert.equal(afterForward.kind, 'found');
  assert.equal(afterForward.value.storeNow.getTime(), originNowMs);

  wallMs -= 5 * 3_600_000;
  const afterBackward = await store.read(key);
  assert.equal(afterBackward.kind, 'found');
  assert.equal(afterBackward.value.storeNow.getTime(), originNowMs);

  monotonicNs += 4_000_000_000n;
  const afterMonotonic = await store.read(key);
  assert.equal(afterMonotonic.kind, 'found');
  assert.equal(afterMonotonic.value.storeNow.getTime(), originNowMs + 4_000);

  monotonicNs += 6_000_000_000n;
  const expired = await store.read(key);
  assert.equal(expired.kind, 'missing');
  assert.equal(expired.storeNow.getTime(), originNowMs + 10_000);
});

test('fresh instance seeds counter keys from origin wall clock and clamps pre-epoch to 1', async () => {
  const originMs = 1_700_000_000_123;
  const store = createInMemoryLocationStoreForTesting({
    wallClock: () => originMs,
    monotonicNs: () => 0n
  });

  const scan = await store.scan({ prefix: '', limit: 100 });
  assert.equal(scan.kind, 'page');
  assert.equal(scan.value.items.length, 2);
  assert.equal(scan.value.items[0].key.value, OWNER_COUNTER_KEY);
  assert.equal(Buffer.from(scan.value.items[0].value.bytes).toString('utf8'), String(originMs));
  assert.equal(scan.value.items[1].key.value, GENERATION_FLOOR_KEY);
  assert.equal(Buffer.from(scan.value.items[1].value.bytes).toString('utf8'), String(originMs));

  const preEpochStore = createInMemoryLocationStoreForTesting({
    wallClock: () => -1_000,
    monotonicNs: () => 0n
  });
  const preEpochScan = await preEpochStore.scan({ prefix: '', limit: 100 });
  assert.equal(preEpochScan.kind, 'page');
  assert.equal(preEpochScan.value.items.length, 2);
  assert.equal(Buffer.from(preEpochScan.value.items[0].value.bytes).toString('utf8'), '1');
  assert.equal(Buffer.from(preEpochScan.value.items[1].value.bytes).toString('utf8'), '1');
});

test('expiry index does not accumulate on repeated renewals and reclaims unread expired entries', async () => {
  let monotonicNs = 0n;
  const store = createInMemoryLocationStoreForTesting({
    wallClock: () => 1_700_000_000_000,
    monotonicNs: () => monotonicNs
  });
  const renewed = storeKey('spec.expiry/renewed');
  const unread = storeKey('spec.expiry/unread');
  const probe = storeKey('spec.expiry/probe');

  for (let i = 0; i < 100; i += 1) {
    monotonicNs += 100_000_000n;
    const res = await store.write({
      conditions: [],
      mutations: [{ kind: 'put', key: renewed, bytes: Buffer.from('lease', 'utf8'), retentionMs: 5_000 }]
    });
    assert.equal(res.kind, 'applied');
  }
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).expiryIndexCount, 1);

  const deleted = await store.write({
    conditions: [],
    mutations: [{ kind: 'delete', key: renewed }]
  });
  assert.equal(deleted.kind, 'applied');
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).expiryIndexCount, 0);

  const baselineEntries = getInMemoryLocationStoreStatsForTesting(store).entryCount;
  const putUnread = await store.write({
    conditions: [],
    mutations: [{ kind: 'put', key: unread, bytes: Buffer.from('temp', 'utf8'), retentionMs: 2_000 }]
  });
  assert.equal(putUnread.kind, 'applied');
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).entryCount, baselineEntries + 1);

  monotonicNs += 3_000_000_000n;
  const readProbe = await store.read(probe);
  assert.equal(readProbe.kind, 'missing');
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).entryCount, baselineEntries);
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).expiryIndexCount, 0);
});

test('the first page retains its snapshot for one minute after copying the page', async () => {
  let elapsed = 0n;
  let buildingPage = false;
  const store = createInMemoryLocationStoreForTesting({
    wallClock: () => 1000,
    monotonicNs: () => {
      const sample = elapsed;
      if (buildingPage) elapsed = 5_000_000_000n;
      return sample;
    }
  });
  const prefix = 'page-time/';
  await store.write({
    conditions: [],
    mutations: ['a', 'b'].map((id) => ({
      kind: 'put',
      key: storeKey(prefix + id),
      bytes: Buffer.from(id)
    }))
  });

  buildingPage = true;
  const first = await store.scan({ prefix, limit: 1 });
  buildingPage = false;
  assert.equal(first.kind, 'page');
  assert.equal(first.value.storeNow.getTime(), 1000);
  assert.ok(first.value.nextCursor);
  elapsed += 59_999_000_000n;
  const last = await store.scan({ prefix, limit: 1, cursor: first.value.nextCursor });
  assert.equal(last.kind, 'page');
  assert.equal(last.value.storeNow.getTime(), 1000);
  assert.equal(last.value.items[0].key.value, prefix + 'b');
});

test('scan snapshots are retained only when paginated and evicted after one minute', async () => {
  let monotonicNs = 0n;
  const store = createInMemoryLocationStoreForTesting({
    wallClock: () => 1_700_000_000_000,
    monotonicNs: () => monotonicNs
  });
  const prefix = 'spec.scan/';
  await store.write({
    conditions: [],
    mutations: [
      { kind: 'put', key: storeKey(`${prefix}a`), bytes: Buffer.from([1]) },
      { kind: 'put', key: storeKey(`${prefix}b`), bytes: Buffer.from([2]) }
    ]
  });

  const singlePage = await store.scan({ prefix, limit: 10 });
  assert.equal(singlePage.kind, 'page');
  assert.equal(singlePage.value.nextCursor, undefined);
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).activeSnapshotCount, 0);

  const firstPage = await store.scan({ prefix, limit: 1 });
  assert.equal(firstPage.kind, 'page');
  assert.notEqual(firstPage.value.nextCursor, undefined);
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).activeSnapshotCount, 1);

  monotonicNs += 60_000_000_000n;
  const secondPage = await store.scan({ prefix, cursor: firstPage.value.nextCursor, limit: 1 });
  assert.equal(secondPage.kind, 'page');
  assert.equal(secondPage.value.nextCursor, undefined);
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).activeSnapshotCount, 0);

  const abandoned = await store.scan({ prefix, limit: 1 });
  assert.equal(abandoned.kind, 'page');
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).activeSnapshotCount, 1);

  monotonicNs += 60_001_000_000n;
  await store.read(storeKey('spec.scan/probe'));
  assert.equal(getInMemoryLocationStoreStatsForTesting(store).activeSnapshotCount, 0);
  const expired = await store.scan({ prefix, cursor: abandoned.value.nextCursor, limit: 1 });
  assert.equal(expired.kind, 'expired');
});

test('failed write with overflowing retention does not partially apply', async () => {
  const store = new framework.ZLinkInMemoryLocationStore();
  const firstKey = storeKey('spec.atomic/first');
  const secondKey = storeKey('spec.atomic/second');

  await assert.rejects(
    () =>
      store.write({
        conditions: [],
        mutations: [
          { kind: 'put', key: firstKey, bytes: Buffer.from('first', 'utf8') },
          {
            kind: 'put',
            key: secondKey,
            bytes: Buffer.from('second', 'utf8'),
            retentionMs: Number.MAX_SAFE_INTEGER
          }
        ]
      }),
    RangeError
  );

  assert.equal((await store.read(firstKey)).kind, 'missing');
  assert.equal((await store.read(secondKey)).kind, 'missing');
});

test('scan rejects unissuable cursor offsets without invalidating snapshot', async () => {
  const store = new framework.ZLinkInMemoryLocationStore();
  const prefix = 'spec.cursor/';
  await store.write({
    conditions: [],
    mutations: [
      { kind: 'put', key: storeKey(`${prefix}a`), bytes: Buffer.from([1]) },
      { kind: 'put', key: storeKey(`${prefix}b`), bytes: Buffer.from([2]) }
    ]
  });

  const firstPage = await store.scan({ prefix, limit: 1 });
  assert.equal(firstPage.kind, 'page');
  assert.notEqual(firstPage.value.nextCursor, undefined);
  const cursorValue = firstPage.value.nextCursor.value;
  const snapshotId = cursorValue.slice(0, cursorValue.lastIndexOf(':'));

  const zeroOffset = await store.scan({
    prefix,
    cursor: { value: `${snapshotId}:0` },
    limit: 1
  });
  assert.equal(zeroOffset.kind, 'expired');

  const endOffset = await store.scan({
    prefix,
    cursor: { value: `${snapshotId}:2` },
    limit: 1
  });
  assert.equal(endOffset.kind, 'expired');

  const secondPage = await store.scan({ prefix, cursor: firstPage.value.nextCursor, limit: 1 });
  assert.equal(secondPage.kind, 'page');
  assert.equal(secondPage.value.nextCursor, undefined);
  assert.equal(secondPage.value.items.length, 1);
  assert.equal(secondPage.value.items[0].key.value, `${prefix}b`);
});

test('new instance at later wall clock issues higher owner lease generation', async () => {
  const firstStore = createInMemoryLocationStoreForTesting({
    wallClock: () => 1_700_000_000_000,
    monotonicNs: () => 0n
  });
  const firstRepo = new ZLinkLocationStoreRepository(firstStore);
  const firstLease = await firstRepo.claimOwnerLease('owner-1', 30_000);
  assert.equal(firstLease.kind, 'claimed');

  const secondStore = createInMemoryLocationStoreForTesting({
    wallClock: () => Number(firstLease.token.leaseGeneration) + 100,
    monotonicNs: () => 0n
  });
  const secondRepo = new ZLinkLocationStoreRepository(secondStore);
  const secondLease = await secondRepo.claimOwnerLease('owner-1', 30_000);
  assert.equal(secondLease.kind, 'claimed');
  assert.ok(secondLease.token.leaseGeneration > firstLease.token.leaseGeneration);
});

test('stored bytes are isolated from input buffers and returned pages', async () => {
  const store = new framework.ZLinkInMemoryLocationStore();
  const key = storeKey('copy/key');
  const bytes = Buffer.from('original');
  await store.write({ conditions: [], mutations: [{ kind: 'put', key, bytes }] });
  bytes.fill(0);
  const page = await store.scan({ prefix: 'copy/', limit: 1 });
  assert.equal(Buffer.from(page.value.items[0].value.bytes).toString(), 'original');
  page.value.items[0].value.bytes.fill(0);
  const read = await store.read(key);
  assert.equal(Buffer.from(read.value.bytes).toString(), 'original');
});
