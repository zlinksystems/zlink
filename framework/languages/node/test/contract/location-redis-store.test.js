const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const { spawnSync } = require('node:child_process');
const { goldenPath } = require('../../scripts/wire-paths');
const path = require('node:path');
const test = require('node:test');
const { testRedisUrl, connectTestRedis } = require('./helpers/test-redis');
const {
  aggregateDescriptor,
  actorAuthorityPayload,
  userSpotAuthorityPayload,
  aggregateRequest,
  createReadyUserSpot,
  userSpotCapacity
} = require('./helpers/location-aggregate-fixture');
const framework = require('../../packages/framework/dist');
const redisLocations = require('../../packages/framework-locations-redis/dist');
const frameworkInternal = require('../../packages/framework/dist/internal');
const {
  decodeAuthorityKey,
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeServiceReadySpotAuthority
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

// Mirrors location-store-repository.ts's authorityKey(): the public opaque
// record preimage is `authority\0{actor|spot}\0{Id}`
// (21-location-runtime.md#2.4) -- Entry/User/Instance spot kinds share the
// "spot" segment, so this test probes the row under the same logical key
// the repository writes to.
function authorityPreimage(authorityKey) {
  const decoded = decodeAuthorityKey(authorityKey);
  const segment = decoded.kind === 'actor' ? 'actor' : 'spot';
  return `authority\0${segment}\0${decoded.globalId}`;
}

test('redis provider exports only the two opaque Store implementations', () => {
  assert.deepEqual(
    Object.keys(redisLocations).sort(),
    ['ZLinkRedisLocationStore', 'ZLinkRedisRelocationStore']
  );
  const locationMethods = Object.getOwnPropertyNames(
    redisLocations.ZLinkRedisLocationStore.prototype
  ).sort();
  for (const method of ['dispose', 'read', 'scan', 'write']) {
    assert.equal(locationMethods.includes(method), true);
  }
  for (const removed of ['claimOwnerLease', 'resolveSpot', 'reserve', 'prepareAggregate']) {
    assert.equal(locationMethods.includes(removed), false);
  }
  const relocationMethods = Object.getOwnPropertyNames(
    redisLocations.ZLinkRedisRelocationStore.prototype
  ).sort();
  for (const method of ['delete', 'dispose', 'put', 'read', 'renew']) {
    assert.equal(relocationMethods.includes(method), true);
  }
  for (const removed of ['putRelocation', 'getRelocation', 'renewRelocation']) {
    assert.equal(relocationMethods.includes(removed), false);
  }
});

async function verifyValueCondition(store, advanceClock) {
  const subject = key('value-condition/subject');
  const marker = key('value-condition/marker');
  const bytes = Buffer.from([0, 255, 17]);
  const condition = { kind: 'value', key: subject, expected: bytes };
  const batch = () => store.write({
    conditions: [condition, { kind: 'missing', key: marker }],
    mutations: [{ kind: 'put', key: marker, bytes: Buffer.from('applied') }]
  });
  const put = (value, retentionMs) => store.write({
    conditions: [], mutations: [{ kind: 'put', key: subject, bytes: value, retentionMs }]
  });
  const absentMarker = async () => assert.equal((await store.read(marker)).kind, 'missing');

  const first = await put(bytes, 60_000);
  const renewed = await put(bytes, 120_000);
  assert.equal(first.kind, 'applied');
  assert.equal(renewed.kind, 'applied');
  assert.notEqual(first.putVersions[0].version.value, renewed.putVersions[0].version.value);
  assert.equal((await batch()).kind, 'applied');
  await store.write({ conditions: [], mutations: [{ kind: 'delete', key: marker }] });

  await put(Buffer.from([0, 255, 18]));
  assert.equal((await batch()).kind, 'conflict');
  await absentMarker();
  await store.write({ conditions: [], mutations: [{ kind: 'delete', key: subject }] });
  assert.equal((await batch()).kind, 'conflict');
  await absentMarker();

  await put(bytes, advanceClock === undefined ? 1 : 10);
  if (advanceClock === undefined) {
    let expired = false;
    for (let attempt = 0; attempt < 1_000; attempt += 1) {
      if ((await store.read(subject)).kind === 'missing') {
        expired = true;
        break;
      }
    }
    assert.equal(expired, true);
  } else {
    advanceClock(11);
  }
  assert.equal((await batch()).kind, 'conflict');
  await absentMarker();
}

test('in-memory provider checks Value against live bytes at commit', async () => {
  let now = 0;
  const store = new frameworkInternal.ZLinkInMemoryProviderLocationStore(() => new Date(now));
  await verifyValueCondition(store, milliseconds => { now += milliseconds; });
});

test('redis provider checks Value against live bytes in its write script', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('value-condition');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  try {
    await verifyValueCondition(store);
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('descriptor publication accepts a lease renewal between read and commit', async () => {
  const inner = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  let repository;
  let owner;
  let armed = false;
  let attempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const publishes = request.mutations.some(mutation =>
        mutation.kind === 'put' && mutation.key.value.startsWith('mesh-node\0')
      );
      if (publishes) attempts += 1;
      if (publishes && armed) {
        armed = false;
        assert.equal((await repository.renewOwnerLease(owner.token, 60_000, signal)).kind, 'renewed');
      }
      return inner.write(request, signal);
    }
  };
  repository = testLocationRepository(provider);
  owner = await repository.claimOwnerLease('descriptor-renew-owner', 60_000);
  assert.equal(owner.kind, 'claimed');
  const target = {
    meshName: 'descriptor-renew-mesh', nodeRid: 'descriptor-renew-node',
    nodeLifecycleGeneration: 1n, owner: owner.token
  };
  armed = true;
  const result = await repository.updateMeshNode(
    aggregateDescriptor(target, 4), frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(result.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  assert.equal(attempts, 1);
});

test('redis opaque Location Store applies conditional batches atomically', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('location-batch');
  const store = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });
  const alpha = key('object/alpha');
  const beta = key('object/beta');

  try {
    const missing = await store.read(alpha);
    assert.equal(missing.kind, 'missing');
    assert.ok(missing.storeNow instanceof Date);

    const first = await store.write({
      conditions: [{ kind: 'missing', key: alpha }, { kind: 'missing', key: beta }],
      mutations: [
        { kind: 'put', key: alpha, bytes: Uint8Array.from([0, 1, 255]) },
        { kind: 'put', key: beta, bytes: Buffer.from('before') }
      ]
    });
    assert.equal(first.kind, 'applied');
    assert.equal(first.putVersions.length, 2);
    const alphaVersion = first.putVersions.find(item => item.key.value === alpha.value).version;

    const conflict = await store.write({
      conditions: [
        { kind: 'version', key: alpha, expected: version('stale') },
        { kind: 'version', key: beta, expected: first.putVersions[1].version }
      ],
      mutations: [
        { kind: 'put', key: alpha, bytes: Buffer.from('changed') },
        { kind: 'delete', key: beta }
      ]
    });
    assert.equal(conflict.kind, 'conflict');
    assert.deepEqual([...((await store.read(alpha)).value.bytes)], [0, 1, 255]);
    assert.equal(Buffer.from((await store.read(beta)).value.bytes).toString(), 'before');

    const updated = await store.write({
      conditions: [{ kind: 'version', key: alpha, expected: alphaVersion }],
      mutations: [{ kind: 'put', key: alpha, bytes: Buffer.from('after') }]
    });
    assert.equal(updated.kind, 'applied');
    const read = await store.read(alpha);
    assert.equal(read.kind, 'found');
    assert.equal(Buffer.from(read.value.bytes).toString(), 'after');
    assert.notEqual(read.value.version.value, alphaVersion.value);
    assert.equal(read.value.storeNow.getTime() >= updated.storeNow.getTime(), true);
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis Store serializes concurrent first-use connection', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('concurrent-first-use');
  const store = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });

  try {
    const reads = await Promise.all(
      Array.from({ length: 16 }, (_, index) => store.read(key(`missing/${index}`)))
    );
    assert.equal(reads.length, 16);
    assert.equal(reads.every(result => result.kind === 'missing'), true);
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis Location Store reuses a Lua script and recovers after SCRIPT FLUSH', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('script-cache');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  const subject = key('script-cache/subject');
  const put = bytes => store.write({
    conditions: [], mutations: [{ kind: 'put', key: subject, bytes }]
  });
  const scriptCalls = async () => {
    const stats = await fixture.client.info('commandstats');
    return {
      eval: Number(/^cmdstat_eval:calls=(\d+)/m.exec(stats)?.[1] ?? 0),
      evalsha: Number(/^cmdstat_evalsha:calls=(\d+)/m.exec(stats)?.[1] ?? 0)
    };
  };
  const assertCalls = async (phase, before, expected) => {
    const after = await scriptCalls();
    const calls = { eval: after.eval - before.eval, evalsha: after.evalsha - before.evalsha };
    t.diagnostic(`${phase}: EVAL=${calls.eval}, EVALSHA=${calls.evalsha}`);
    assert.deepEqual(calls, expected, phase);
  };

  try {
    assert.equal((await put(Buffer.from('initial'))).kind, 'applied');
    const warm = await scriptCalls();
    for (let index = 0; index < 3; index += 1) {
      assert.equal((await put(Buffer.from(`warm-${index}`))).kind, 'applied');
    }
    await assertCalls('warm cache', warm, { eval: 0, evalsha: 3 });

    await fixture.client.scriptFlush('SYNC');
    const cold = await scriptCalls();
    const payload = Buffer.from([0, 255, 17]);
    assert.equal((await put(payload)).kind, 'applied');
    await assertCalls('after SCRIPT FLUSH', cold, { eval: 1, evalsha: 1 });
    assert.equal(await fixture.client.get(`${prefix}:{zlink-location-v3}:opaque:sequence`), '5');
    assert.deepEqual(Buffer.from((await store.read(subject)).value.bytes), payload);

    const rewarmed = await scriptCalls();
    assert.equal((await put(payload)).kind, 'applied');
    await assertCalls('repopulated cache', rewarmed, { eval: 0, evalsha: 1 });
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis prefix scan excludes unrelated index records from its page work', async t => {
  const fixture = await redisFixture(t);
  if (!fixture) return;
  const prefix = testPrefix('prefix-work');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  try {
    for (let index = 0; index < 130; index++) {
      await store.write({ conditions: [], mutations: [
        { kind: 'put', key: key(`authority/${index}`), bytes: Buffer.from('outside') },
        { kind: 'put', key: key(`terminal/${index}`), bytes: Buffer.from('outside') }
      ] });
    }
    const expected = ['descriptor/', 'descriptor/a', 'descriptor/한글'];
    for (const value of expected) {
      await store.write({ conditions: [], mutations: [{ kind: 'put', key: key(value), bytes: Buffer.from(value) }] });
    }
    const page = await store.scan({ prefix: 'descriptor/', limit: 3 });
    assert.equal(page.kind, 'page');
    assert.deepEqual(page.value.items.map(item => item.key.value), expected);
    assert.equal(page.value.nextCursor, undefined);
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis history pruning follows the oldest active snapshot before backlog admission', async t => {
  const fixture = await redisFixture(t);
  if (!fixture) return;
  const prefix = testPrefix('history-boundary');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  const put = value => store.write({ conditions: [], mutations: [{ kind: 'put', key: key('history/a'), bytes: Buffer.from(value) }] });
  try {
    await put('original');
    await store.write({ conditions: [], mutations: [{ kind: 'put', key: key('history/0'), bytes: Buffer.from('last') }] });
    const oldest = await store.scan({ prefix: 'history/', limit: 1 });
    assert.ok(oldest.value.nextCursor);
    for (let index = 1; index < 128; index++) await put(`version-${index}`);
    await assert.rejects(() => put('blocked'), /backlog/u);
    assert.equal(Buffer.from((await store.read(key('history/a'))).value.bytes).toString(), 'version-127');
    const newer = await store.scan({ prefix: 'history/', limit: 1 });
    assert.ok(newer.value.nextCursor);
    assert.equal(newer.value.items[0].key.value, 'history/0');
    const oldTail = await store.scan({ prefix: 'history/', limit: 10, cursor: oldest.value.nextCursor });
    assert.equal(Buffer.from(oldTail.value.items[0].value.bytes).toString(), 'original');
    assert.equal((await put('after-oldest')).kind, 'applied');
    const newTail = await store.scan({ prefix: 'history/', limit: 10, cursor: newer.value.nextCursor });
    assert.equal(Buffer.from(newTail.value.items[0].value.bytes).toString(), 'version-127');
    assert.equal((await put('after-all')).kind, 'applied');
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis opaque Location Store enforces TTL and fixed scan snapshots', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('location-scan');
  const store = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });

  try {
    const expiring = key('ttl/item');
    await store.write({
      conditions: [{ kind: 'missing', key: expiring }],
      mutations: [{ kind: 'put', key: expiring, bytes: Buffer.from('ttl'), retentionMs: 20 }]
    });
    await new Promise(resolve => setTimeout(resolve, 40));
    assert.equal((await store.read(expiring)).kind, 'missing');

    await store.write({
      conditions: [],
      mutations: [
        { kind: 'put', key: key('scan/a'), bytes: Buffer.from('A') },
        { kind: 'put', key: key('scan/b'), bytes: Buffer.from('B') }
      ]
    });
    const first = await store.scan({ prefix: 'scan/', limit: 1 });
    assert.equal(first.kind, 'page');
    assert.equal(first.value.items.length, 1);
    assert.ok(first.value.nextCursor);

    await store.write({
      conditions: [],
      mutations: [
        { kind: 'delete', key: key('scan/b') },
        { kind: 'put', key: key('scan/c'), bytes: Buffer.from('C') }
      ]
    });
    const second = await store.scan({
      prefix: 'scan/',
      cursor: first.value.nextCursor,
      limit: 10
    });
    assert.equal(second.kind, 'page');
    assert.deepEqual(
      [...first.value.items, ...second.value.items].map(item => item.key.value),
      ['scan/a', 'scan/b']
    );

    const expired = await store.scan({
      prefix: 'scan/',
      cursor: cursor('00000000-0000-0000-0000-000000000000:'),
      limit: 10
    });
    assert.deepEqual(expired, { kind: 'expired' });
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis Location Store persists and validates a 10,100-participant inventory as bounded pages', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('aggregate-inventory');
  const store = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });
  const inventory = new frameworkInternal.ZLinkAggregateInventoryStore(store);
  const aggregateId = '33333333-3333-4333-8333-333333333333';
  const participants = Array.from({ length: 10_100 }, (_, index) => ({
    authorityKey: encodeAuthorityKey('actor', index.toString().padStart(5, '0')),
    expectedStoreVersion: version(`version-${index}`),
    ownerTransition: 'newOwner',
    authorityPayload: Buffer.from(`authority-${index}`),
    membershipMutation: Buffer.from(`membership-${index}`)
  }));
  const request = {
    aggregateId: { value: aggregateId },
    aggregateGeneration: 1n,
    participants,
    targetDescriptor: { meshName: 'play', rid: 'node-b' },
    targetDescriptorLifecycleGeneration: 2n,
    capacity: {
      actors: 10_099,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'lobby', count: 1 }
    },
    targetOwner: { ownerId: 'owner-b', leaseGeneration: 2n }
  };

  try {
    const digest = Buffer.from(await inventory.store(request), 'hex');
    const restored = await inventory.read(
      {
        aggregateId: request.aggregateId,
        aggregateGeneration: request.aggregateGeneration
      },
      digest
    );
    assert.equal(restored.length, 10_100);
    assert.equal(restored[0].authorityKey, 'zla1:a:5:00000');
    assert.equal(restored[10_099].authorityKey, 'zla1:a:5:10099');

    const logicalPrefix =
      `zlink:v11:aggregate-inventory:${aggregateId}:1:`;
    const values = [];
    let cursor;
    do {
      const page = await store.scan({
        prefix: logicalPrefix,
        ...(cursor === undefined ? {} : { cursor }),
        limit: 1_000
      });
      assert.equal(page.kind, 'page');
      values.push(...page.value.items);
      cursor = page.value.nextCursor;
    } while (cursor !== undefined);

    assert.equal(values.filter(item => item.key.value.endsWith('root')).length, 1);
    const pages = values.filter(item => item.key.value.includes(':page:'));
    assert.ok(pages.length > 1);
    for (const item of pages) {
      assert.ok(item.value.bytes.byteLength <= 1024 * 1024);
      const decoded = JSON.parse(Buffer.from(item.value.bytes).toString('utf8'));
      assert.ok(decoded.entries.length <= 1_024);
      assert.ok(decoded.children.length <= 1_024);
    }

    const damaged = pages[0];
    await store.write({
      conditions: [{
        kind: 'version',
        key: damaged.key,
        expected: damaged.value.version
      }],
      mutations: [{
        kind: 'put',
        key: damaged.key,
        bytes: Buffer.from('damaged')
      }]
    });
    await assert.rejects(
      inventory.read(
        {
          aggregateId: request.aggregateId,
          aggregateGeneration: request.aggregateGeneration
        },
        digest
      ),
      /checksum|Invalid inventory page/
    );
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis-backed descriptor NewClaim reports an active owner conflict', async (t) => {
  let monotonicMs = 0;
  t.mock.method(performance, 'now', () => monotonicMs);
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('descriptor-claim-conflict');
  const provider = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });
  const repository = testLocationRepository(provider, () => monotonicMs, 1);

  try {
    const first = await repository.claimOwnerLease('first-owner', 15_000);
    const second = await repository.claimOwnerLease('second-owner', 15_000);
    assert.equal(first.kind, 'claimed');
    assert.equal(second.kind, 'claimed');
    const descriptor = aggregateDescriptor({
      meshName: 'game',
      nodeRid: 'game-server-1',
      nodeLifecycleGeneration: 1n,
      owner: first.token
    }, 1);
    await assert.rejects(
      repository.updateMeshNode(
        descriptor,
        frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      ),
      error => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
    );
    monotonicMs = 3;
    assert.equal(
      (await repository.updateMeshNode(
        descriptor,
        frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );
    const replacement = {
      ...descriptor,
      lifecycleGeneration: 2n,
      descriptorRevision: 1n,
      ownerId: second.token.ownerId,
      leaseGeneration: second.token.leaseGeneration
    };
    assert.equal(
      (await repository.updateMeshNode(
        replacement,
        frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.RejectedConflict
    );
    assert.equal((await repository.listMeshNodes('game')).items[0].ownerId, first.token.ownerId);
    assert.equal(await repository.releaseOwnerLease(first.token), 'released');
    await assert.rejects(
      repository.updateMeshNode(
        replacement,
        frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      ),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
    );
    monotonicMs = 6;
    assert.equal(
      (await repository.updateMeshNode(
        replacement,
        frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );
  } finally {
    await provider.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis-backed aggregate prepare commit and abort converge across repository instances', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('aggregate-state-machine');
  const providerA = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });
  const providerB = new redisLocations.ZLinkRedisLocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });
  const source = testLocationRepository(providerA);
  const recovery = testLocationRepository(providerB);

  try {
    const sourceOwner = await source.claimOwnerLease('source-owner', 60_000);
    const targetOwner = await recovery.claimOwnerLease('target-owner', 60_000);
    assert.equal(sourceOwner.kind, 'claimed');
    assert.equal(targetOwner.kind, 'claimed');
    const sourceTarget = {
      meshName: 'play',
      nodeRid: 'source-node',
      nodeLifecycleGeneration: 1n,
      owner: sourceOwner.token
    };
    const targetTarget = {
      meshName: 'play',
      nodeRid: 'target-node',
      nodeLifecycleGeneration: 1n,
      owner: targetOwner.token
    };
    assert.equal(
      (await source.updateMeshNode(
        aggregateDescriptor(sourceTarget, 64),
        frameworkInternal.ZLinkLocationWriteIntent.NewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );
    assert.equal(
      (await recovery.updateMeshNode(
        aggregateDescriptor(targetTarget, 64),
        frameworkInternal.ZLinkLocationWriteIntent.NewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );

    const snapshots = [];
    for (let index = 0; index < 2; index++) {
      snapshots.push(await createReadyUserSpot(
        source,
        `room-${index.toString().padStart(2, '0')}`,
        sourceTarget
      ));
    }
    const sourceDescriptor = (await source.listMeshNodes('play')).items.find(row =>
      String(row.rid) === String(sourceTarget.nodeRid));
    assert.ok(sourceDescriptor);
    assert.deepEqual(sourceDescriptor.populationCapacity.spots, {
      active: 2,
      reserved: 0,
      limit: 64
    });
    assert.deepEqual(sourceDescriptor.populationCapacity.spotTypes[0], {
      objectKind: 'user_spot',
      stableType: 'lobby',
      active: 2,
      reserved: 0,
      limit: 64
    });
    const aggregateId = { value: '44444444-4444-4444-8444-444444444444' };
    const request = aggregateRequest(
      aggregateId,
      1n,
      snapshots,
      targetTarget
    );
    const prepareResults = await Promise.all([
      source.prepareAggregate(request),
      recovery.prepareAggregate(request)
    ]);
    assert.deepEqual(
      prepareResults.map(result => result.kind).sort(),
      ['alreadyPrepared', 'prepared']
    );
    const prepared = prepareResults.find(result =>
      result.kind === 'prepared'
    );
    assert.ok(prepared);
    if (prepared === undefined || prepared.kind !== 'prepared') return;
    assert.deepEqual(
      await recovery.prepareAggregate({
        ...request,
        capacity: userSpotCapacity(request.participants.length + 1)
      }),
      { kind: 'conflict' }
    );

    const hidden = await recovery.readAuthority(
      request.participants[0].authorityKey
    );
    assert.equal(hidden.kind, 'snapshot');
    assert.equal(hidden.ownerId, sourceOwner.token.ownerId);

    runAggregateCrashProcess(
      'commit-crash',
      91,
      fixture.url,
      prefix,
      prepared.fence
    );
    assert.deepEqual(
      await recovery.commitAggregate(prepared.fence),
      { kind: 'alreadyCommitted' }
    );
    assert.deepEqual(
      await source.commitAggregate(prepared.fence),
      { kind: 'alreadyCommitted' }
    );
    for (let index = 0; index < request.participants.length; index++) {
      const moved = await source.readAuthority(
        request.participants[index].authorityKey
      );
      assert.equal(moved.kind, 'snapshot');
      assert.equal(moved.ownerId, targetOwner.token.ownerId);
      assert.equal(moved.objectGeneration, snapshots[index].objectGeneration);
      assert.ok(moved.authorityOwnerGeneration > snapshots[index].authorityOwnerGeneration);
      assert.equal(moved.authorityOwnerGeneration, 2n);
      assert.deepEqual(
        decodeServiceReadySpotAuthority(moved.payload),
        {
          kind: 'user_spot',
          state: 'ready',
          operationKind: 0,
          stableType: 'lobby',
          spotId: `room-${index.toString().padStart(2, '0')}`,
          ownerId: targetOwner.token.ownerId,
          ownerLeaseGeneration: targetOwner.token.leaseGeneration,
          ownerMeshName: 'play',
          ownerNodeRid: 'target-node',
          ownerNodeGeneration: 1n
        }
      );
    }
    for (let index = 0; index < request.participants.length; index++) {
      const authorityOwnerCounter = await providerA.read({
        value: `zlink:v12:authority-owner-counter\0spot\0room-${index.toString().padStart(2, '0')}`
      });
      assert.equal(authorityOwnerCounter.kind, 'found');
      assert.deepEqual(Buffer.from(authorityOwnerCounter.value.bytes), Buffer.from('3'));
    }

    const abortSnapshot = await createReadyUserSpot(
      source,
      'room-abort',
      sourceTarget
    );
    const abortRequest = aggregateRequest(
      { value: '55555555-5555-4555-8555-555555555555' },
      1n,
      [abortSnapshot],
      targetTarget
    );
    const abortPrepared = await recovery.prepareAggregate(abortRequest);
    assert.equal(abortPrepared.kind, 'prepared');
    if (abortPrepared.kind !== 'prepared') return;
    runAggregateCrashProcess(
      'abort-crash',
      92,
      fixture.url,
      prefix,
      abortPrepared.fence
    );
    assert.deepEqual(
      await recovery.abortAggregate(abortPrepared.fence),
      { kind: 'alreadyAborted' }
    );
    const retained = await source.readAuthority(
      abortRequest.participants[0].authorityKey
    );
    assert.equal(retained.kind, 'snapshot');
    assert.equal(retained.ownerId, sourceOwner.token.ownerId);
    const retainedRow = await providerA.read({
      value: authorityPreimage(abortRequest.participants[0].authorityKey)
    });
    assert.equal(retainedRow.kind, 'found');
    if (retainedRow.kind === 'found') {
      // Location runtime §3.4 omits visibleStoreVersion after progress is cleared.
      assert.equal(retained.storeVersion.value, retainedRow.value.version.value);
      assert.notEqual(retained.storeVersion.value, abortSnapshot.storeVersion.value);
      const retainedRecord = JSON.parse(
        Buffer.from(retainedRow.value.bytes).toString('utf8')
      );
      assert.equal(retainedRecord.aggregate, undefined);
      assert.equal(Object.hasOwn(retainedRecord, 'visibleStoreVersion'), false);
    }

    const damagedSnapshot = await createReadyUserSpot(
      source,
      'room-damaged',
      sourceTarget
    );
    const damagedRequest = aggregateRequest(
      { value: '66666666-6666-4666-8666-666666666666' },
      1n,
      [damagedSnapshot],
      targetTarget,
      ['room-damaged']
    );
    const damagedPrepared = await source.prepareAggregate(damagedRequest);
    assert.equal(damagedPrepared.kind, 'prepared');
    if (damagedPrepared.kind !== 'prepared') return;
    const damagedPage = await firstInventoryPage(
      providerA,
      damagedPrepared.fence
    );
    await providerA.write({
      conditions: [{
        kind: 'version',
        key: damagedPage.key,
        expected: damagedPage.value.version
      }],
      mutations: [{
        kind: 'put',
        key: damagedPage.key,
        bytes: Buffer.from('damaged')
      }]
    });
    await assert.rejects(
      recovery.commitAggregate(damagedPrepared.fence),
      /checksum/
    );
    const afterDamage = await recovery.readAuthority(
      damagedRequest.participants[0].authorityKey
    );
    assert.equal(afterDamage.kind, 'snapshot');
    assert.equal(afterDamage.ownerId, sourceOwner.token.ownerId);
  } finally {
    await providerA.dispose();
    await providerB.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('aggregate committer accepts an unchanged target owner lease after renewal', async () => {
  const inner = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  let targetRepository;
  let targetOwner;
  let heartbeatArmed = false;
  let heartbeatWrites = 0;
  let prepareCasAttempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const preparesAggregate = request.mutations.some(mutation =>
        mutation.kind === 'put'
        && mutation.key.value.startsWith('zlink:v11:aggregate:')
        && JSON.parse(Buffer.from(mutation.bytes).toString('utf8')).state === 'prepared'
      );
      if (preparesAggregate) prepareCasAttempts += 1;
      if (preparesAggregate && heartbeatArmed) {
        heartbeatArmed = false;
        const renewed = await targetRepository.renewOwnerLease(
          targetOwner.token,
          60_000,
          signal
        );
        assert.equal(renewed.kind, 'renewed');
        heartbeatWrites += 1;
      }
      return inner.write(request, signal);
    }
  };
  const source = testLocationRepository(provider);
  targetRepository = testLocationRepository(provider);
  const sourceOwner = await source.claimOwnerLease('heartbeat-source-owner', 60_000);
  targetOwner = await targetRepository.claimOwnerLease('heartbeat-target-owner', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') return;
  const sourceTarget = {
    meshName: 'heartbeat-play',
    nodeRid: 'heartbeat-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const targetTarget = {
    meshName: 'heartbeat-play',
    nodeRid: 'heartbeat-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const [repository, target] of [[source, sourceTarget], [targetRepository, targetTarget]]) {
    const stored = await repository.updateMeshNode(
      aggregateDescriptor(target, 4),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(stored.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  }
  const authority = await createReadyUserSpot(
    source,
    'heartbeat-room',
    sourceTarget
  );
  const plan = aggregateCommitterPlan(
    'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
    authority,
    'heartbeat-room',
    targetTarget
  );
  heartbeatArmed = true;

  const prepared = await new frameworkInternal.ServiceRelocationAggregateCommitter(
    targetRepository
  ).prepare(plan);

  assert.equal(prepared.fence.aggregateId.value, plan.envelope.aggregateId);
  assert.equal(heartbeatWrites, 1);
  assert.equal(prepareCasAttempts, 1);
  const unchanged = await targetRepository.readAuthority(plan.participants[0].key);
  assert.equal(unchanged.kind, 'snapshot');
  assert.equal(unchanged.storeVersion.value, authority.storeVersion.value);
});

test('aggregate committer does not retry a conflict after authority StoreVersion changes', async () => {
  const key = encodeAuthorityKey('user_spot', 'changed-authority-room');
  const expected = {
    kind: 'snapshot',
    storeVersion: { value: 'source-v1' },
    payload: Buffer.from('source'),
    objectGeneration: 3n,
    authorityOwnerGeneration: 5n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 7n,
    allocation: {
      state: 'active',
      objectKind: 'user_spot',
      stableType: 'lobby',
      descriptor: { meshName: 'changed-play', rid: 'source-node' },
      descriptorLifecycleGeneration: 1n,
      capacity: userSpotCapacity(1)
    },
    storeNow: new Date()
  };
  const plan = aggregateCommitterPlan(
    'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
    expected,
    'changed-authority-room',
    {
      meshName: 'changed-play',
      nodeRid: 'target-node',
      nodeLifecycleGeneration: 2n,
      owner: { ownerId: 'target-owner', leaseGeneration: 11n }
    }
  );
  let attempts = 0;
  const store = {
    async prepareAggregate() {
      attempts += 1;
      return { kind: 'conflict' };
    },
    async readAuthority(readKey) {
      assert.equal(readKey.value, key.value);
      return { ...expected, storeVersion: { value: 'foreign-v2' } };
    },
    async commitAggregate() { return { kind: 'stale' }; },
    async abortAggregate() { return { kind: 'stale' }; }
  };

  await assert.rejects(
    new frameworkInternal.ServiceRelocationAggregateCommitter(store).prepare(plan),
    /aggregate prepare: conflict/
  );
  assert.equal(attempts, 1);
});

test('aggregate commit accepts an unchanged target owner lease after renewal', async () => {
  const inner = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  let targetRepository;
  let targetOwner;
  let heartbeatArmed = false;
  let heartbeatWrites = 0;
  let commitCasAttempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const commitsAggregate = request.mutations.some(mutation =>
        mutation.kind === 'put'
        && mutation.key.value.startsWith('zlink:v11:aggregate:')
        && JSON.parse(Buffer.from(mutation.bytes).toString('utf8')).state === 'committed'
      );
      if (commitsAggregate) commitCasAttempts += 1;
      if (commitsAggregate && heartbeatArmed) {
        heartbeatArmed = false;
        const renewed = await targetRepository.renewOwnerLease(
          targetOwner.token,
          60_000,
          signal
        );
        assert.equal(renewed.kind, 'renewed');
        heartbeatWrites += 1;
      }
      return inner.write(request, signal);
    }
  };
  const source = testLocationRepository(provider);
  targetRepository = testLocationRepository(provider);
  const sourceOwner = await source.claimOwnerLease('commit-heartbeat-source-owner', 60_000);
  targetOwner = await targetRepository.claimOwnerLease('commit-heartbeat-target-owner', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') return;
  const sourceTarget = {
    meshName: 'commit-heartbeat-play',
    nodeRid: 'commit-heartbeat-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const targetTarget = {
    meshName: 'commit-heartbeat-play',
    nodeRid: 'commit-heartbeat-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const [repository, target] of [[source, sourceTarget], [targetRepository, targetTarget]]) {
    const stored = await repository.updateMeshNode(
      aggregateDescriptor(target, 4),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(stored.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  }
  const authority = await createReadyUserSpot(
    source,
    'commit-heartbeat-room',
    sourceTarget
  );
  const request = aggregateRequest(
    { value: 'cccccccc-cccc-4ccc-8ccc-cccccccccccc' },
    1n,
    [authority],
    targetTarget,
    ['commit-heartbeat-room']
  );
  const prepared = await targetRepository.prepareAggregate(request);
  assert.equal(prepared.kind, 'prepared');
  if (prepared.kind !== 'prepared') return;
  heartbeatArmed = true;

  const committed = await targetRepository.commitAggregate(prepared.fence);

  assert.equal(committed.kind, 'committed');
  assert.equal(heartbeatWrites, 1);
  assert.equal(commitCasAttempts, 1);
  const moved = await targetRepository.readAuthority(request.participants[0].authorityKey);
  assert.equal(moved.kind, 'snapshot');
  assert.equal(moved.ownerId, targetOwner.token.ownerId);
  assert.equal(moved.ownerLeaseGeneration, targetOwner.token.leaseGeneration);
});

test('in-memory aggregate prepare, commit, and abort converge across repository instances', async () => {
  const provider = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  const source = testLocationRepository(provider);
  const recovery = testLocationRepository(provider);
  const sourceOwner = await source.claimOwnerLease('memory-source-owner', 60_000);
  const targetOwner = await recovery.claimOwnerLease('memory-target-owner', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') return;
  const sourceTarget = {
    meshName: 'memory-play', nodeRid: 'memory-source-node', nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const targetTarget = {
    meshName: 'memory-play', nodeRid: 'memory-target-node', nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const [repository, target] of [[source, sourceTarget], [recovery, targetTarget]]) {
    const stored = await repository.updateMeshNode(
      aggregateDescriptor(target, 16), frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(stored.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
  }
  const snapshots = [];
  for (let index = 0; index < 4; index++) {
    snapshots.push(await createReadyUserSpot(source, `memory-room-${index}`, sourceTarget));
  }
  const request = aggregateRequest(
    { value: '77777777-7777-4777-8777-777777777777' }, 1n, snapshots, targetTarget,
    snapshots.map((_, index) => `memory-room-${index}`)
  );
  const prepares = await Promise.all([
    source.prepareAggregate(request), recovery.prepareAggregate(request)
  ]);
  assert.deepEqual(prepares.map(value => value.kind).sort(), ['alreadyPrepared', 'prepared']);
  const prepared = prepares.find(value => value.kind === 'prepared');
  assert.ok(prepared);
  if (prepared === undefined || prepared.kind !== 'prepared') return;
  const commits = await Promise.all([
    source.commitAggregate(prepared.fence), recovery.commitAggregate(prepared.fence)
  ]);
  assert.equal(commits.every(value =>
    value.kind === 'committed' || value.kind === 'alreadyCommitted'), true);

  const abortSnapshot = await createReadyUserSpot(source, 'memory-room-abort', sourceTarget);
  const abortRequest = aggregateRequest(
    { value: '88888888-8888-4888-8888-888888888888' }, 1n,
    [abortSnapshot], targetTarget, ['memory-room-abort']
  );
  const abortPrepared = await source.prepareAggregate(abortRequest);
  assert.equal(abortPrepared.kind, 'prepared');
  if (abortPrepared.kind !== 'prepared') return;
  const aborts = await Promise.all([
    source.abortAggregate(abortPrepared.fence), recovery.abortAggregate(abortPrepared.fence)
  ]);
  assert.deepEqual(aborts.map(value => value.kind).sort(), ['aborted', 'alreadyAborted']);

  const foreignSnapshot = await createReadyUserSpot(
    source, 'memory-room-foreign-source', sourceTarget
  );
  const foreignRequest = aggregateRequest(
    { value: '99999999-9999-4999-8999-999999999999' },
    1n,
    [foreignSnapshot],
    targetTarget,
    ['memory-room-foreign-source']
  );
  const foreignPrepared = await recovery.prepareAggregate(foreignRequest);
  assert.equal(foreignPrepared.kind, 'prepared');
  if (foreignPrepared.kind !== 'prepared') return;
  const foreignSourceCapacityKey = {
    value: `zlink:v12:capacity\0memory-play\0${Buffer.from('memory-source-node').toString('hex')}\0spots\0active`
  };
  const foreignSourceCapacity = await provider.read(foreignSourceCapacityKey);
  assert.equal(foreignSourceCapacity.kind, 'found');
  if (foreignSourceCapacity.kind !== 'found') return;
  assert.equal(
    (
      await provider.write({
        conditions: [
          {
            kind: 'version',
            key: foreignSourceCapacityKey,
            expected: foreignSourceCapacity.value.version
          }
        ],
        mutations: [{ kind: 'delete', key: foreignSourceCapacityKey }]
      })
    ).kind,
    'applied'
  );
  await assert.rejects(recovery.commitAggregate(foreignPrepared.fence), {
    kind: frameworkInternal.ZLinkFrameworkErrorKind.DataLost
  });
  const retained = await recovery.readAuthority(foreignRequest.participants[0].authorityKey);
  assert.equal(retained.kind, 'snapshot');
  assert.equal(retained.ownerId, sourceOwner.token.ownerId);
});

test('redis opaque Relocation Store uses Framework-issued immutable references', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('relocation');
  const store = new redisLocations.ZLinkRedisRelocationStore({
    url: fixture.url,
    keyPrefix: prefix
  });
  const blob = reference('framework-issued-reference');
  const payload = Uint8Array.from([0, 1, 2, 255]);

  try {
    const stored = await store.put(blob, payload, 60_000);
    assert.equal(stored.kind, 'stored');
    assert.equal(stored.expiresAt > stored.storeNow, true);
    const duplicate = await store.put(blob, payload, 60_000);
    assert.equal(duplicate.kind, 'alreadyStored');
    const conflict = await store.put(blob, Buffer.from('different'), 60_000);
    assert.equal(conflict.kind, 'conflict');

    const found = await store.read(blob);
    assert.equal(found.kind, 'found');
    assert.deepEqual([...found.bytes], [...payload]);
    const renewed = await store.renew(blob, 120_000);
    assert.equal(renewed.kind, 'renewed');
    assert.equal(renewed.expiresAt > renewed.storeNow, true);

    await store.delete(blob);
    await store.delete(blob);
    assert.equal((await store.read(blob)).kind, 'missing');
    assert.equal((await store.renew(blob, 10_000)).kind, 'missing');
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis Store validates exact public bounds', async () => {
  assert.throws(
    () => new redisLocations.ZLinkRedisLocationStore({
      url: 'redis://127.0.0.1:6379',
      keyPrefix: ''
    }),
    /keyPrefix/
  );
  const location = new redisLocations.ZLinkRedisLocationStore({
    url: 'redis://127.0.0.1:6379',
    keyPrefix: 'bounds'
  });
  await assert.rejects(
    location.write({
      conditions: [],
      mutations: [{ kind: 'put', key: key('large'), bytes: new Uint8Array(1024 * 1024 + 1) }]
    }),
    /1 MiB/
  );
  await assert.rejects(location.scan({ prefix: '', limit: 0 }), /1..1000/);
  await location.dispose();
});

test('redis-backed repository writes the golden canonical authority allocation envelope', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const golden = JSON.parse(fs.readFileSync(
    goldenPath('store-record-v1.json'),
    'utf8'
  ));
  const vector = golden.valueVectors.genericOpaqueRecord.find(
    item => item.name === 'authority-actor-normal'
  );
  assert.ok(vector);
  const prefix = testPrefix('golden-conformance');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  const repository = testLocationRepository(store);
  try {
    const owner = await repository.claimOwnerLease('owner-a', 60_000);
    assert.equal(owner.kind, 'claimed');
    if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
    const routingId = {
      toHex: () => vector.decoded.allocation.descriptor.routingIdHex,
      toString: () => vector.decoded.allocation.descriptor.routingIdHex
    };
    const target = {
      meshName: vector.decoded.allocation.descriptor.meshName,
      nodeRid: routingId,
      nodeLifecycleGeneration: 1n,
      owner: owner.token
    };
    const descriptor = aggregateDescriptor(target, 0);
    descriptor.populationCapacity.actors.limit = vector.decoded.allocation.capacity.actors;
    descriptor.objectCapabilities = [{
      objectKind: 'actor', stableType: vector.decoded.allocation.stableType,
      policy: 'snapshot', hasSnapshotAdapter: true, limit: vector.decoded.allocation.capacity.actors
    }];
    assert.equal(
      (await repository.updateMeshNode(
        descriptor,
        frameworkInternal.ZLinkLocationWriteIntent.NewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );
    const objectCounter = golden.counterVectors.vectors.find(
      item => item.logicalKey === 'zlink:v11:object-counter'
    );
    const authorityOwnerCounter = golden.counterVectors.vectors.find(
      item => item.logicalKey === 'zlink:v11:authority-owner-counter'
    );
    assert.ok(objectCounter);
    assert.ok(authorityOwnerCounter);
    const idCounter = (counter) =>
      key(counter.logicalKey.replace('zlink:v11:', 'zlink:v12:') + '\0actor\0user:42');
    const seededCounters = await store.write({
      conditions: [
        { kind: 'missing', key: idCounter(objectCounter) },
        { kind: 'missing', key: idCounter(authorityOwnerCounter) }
      ],
      mutations: [
        {
          kind: 'put',
          key: idCounter(objectCounter),
          bytes: Buffer.from(objectCounter.issuedValue)
        },
        {
          kind: 'put',
          key: idCounter(authorityOwnerCounter),
          bytes: Buffer.from(authorityOwnerCounter.issuedValue)
        }
      ]
    });
    assert.equal(seededCounters.kind, 'applied');
    const actorId = 'user:42';
    const stableType = vector.decoded.allocation.stableType;
    const { freshLeaseReadyHex } = require('../fixtures/actor-authority-storage-java.json');
    const readyPayload = Buffer.from(freshLeaseReadyHex, 'hex');
    assert.equal(owner.token.leaseGeneration, 1n);
    assert.deepEqual(actorAuthorityPayload(actorId, target, 'ready', stableType), readyPayload);
    const authorityKey = encodeAuthorityKey('actor', actorId);
    const reserved = await repository.reserve({
      key: { kind: 'actor', globalId: 'user:42' },
      intent: {
        stableType: vector.decoded.allocation.stableType,
        requestContentReference: 'inline-v1:' + Buffer.from('golden-authority-request').toString('base64url'),
        requestSha256: Buffer.alloc(32, 1),
        requestEncodedSize: 16n
      },
      target,
      creatingPayload: actorAuthorityPayload(actorId, target, 'creating', stableType),
      capacity: { actors: vector.decoded.allocation.capacity.actors, spots: 0 }
    });
    assert.equal(reserved.kind, 'reserved');
    if (reserved.kind !== 'reserved') throw new Error('authority reserve failed');
    assert.equal(reserved.creating.objectGeneration, BigInt(objectCounter.issuedValue));
    assert.equal(
      reserved.creating.authorityOwnerGeneration,
      BigInt(authorityOwnerCounter.issuedValue)
    );
    for (const counter of [objectCounter, authorityOwnerCounter]) {
      const read = await store.read(idCounter(counter));
      assert.equal(read.kind, 'found');
      assert.deepEqual(
        Buffer.from(read.value.bytes),
        Buffer.from(counter.storedNextValue),
        `${counter.logicalKey} must retain the golden bare-decimal next value`
      );
    }
    const committed = await repository.commit({
      key: { kind: 'actor', globalId: 'user:42' },
      reservationId: reserved.reservationId,
      expectedStoreVersion: reserved.creating.storeVersion.value,
      target,
      readyPayload
    });
    assert.equal(committed.kind, 'committed');

    // Read the opaque row written by reserve()/commit(), rather than injecting
    // fixture bytes into the provider. Dynamic ID generations and the
    // lease token are intentionally compared by type; every fixed envelope
    // field must match the authoritative golden allocation exactly.
    const read = await store.read(key(authorityPreimage(authorityKey)));
    assert.equal(read.kind, 'found');
    const stored = JSON.parse(Buffer.from(read.value.bytes).toString('utf8'));
    const canonicalStored = Object.fromEntries(
      Object.keys(vector.decoded).map((field) => [field, stored[field]])
    );
    assert.deepEqual(canonicalStored, {
      ...vector.decoded,
      payload: readyPayload.toString('base64'),
      objectGeneration: String(stored.objectGeneration),
      authorityOwnerGeneration: String(stored.authorityOwnerGeneration),
      ownerLeaseGeneration: String(stored.ownerLeaseGeneration)
    });
    assert.match(stored.objectGeneration, /^\d+$/);
    assert.match(stored.authorityOwnerGeneration, /^\d+$/);
    assert.match(stored.ownerLeaseGeneration, /^\d+$/);
    assert.equal('target' in stored.allocation, false);
    assert.equal('capacityBundle' in stored.allocation, false);
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis-backed repository completes Actor creation from a canonical authority row', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('canonical-creation-completion');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  const repository = testLocationRepository(store);
  try {
    const owner = await repository.claimOwnerLease('owner-a', 60_000);
    assert.equal(owner.kind, 'claimed');
    if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
    const target = {
      meshName: 'main',
      nodeRid: 'actor-node',
      nodeLifecycleGeneration: 1n,
      owner: owner.token
    };
    const descriptor = aggregateDescriptor(target, 0);
    descriptor.populationCapacity.actors.limit = 1;
    descriptor.objectCapabilities = [{
      objectKind: 'actor',
      stableType: 'player',
      policy: 'snapshot',
      hasSnapshotAdapter: true,
      limit: 1
    }];
    assert.equal(
      (await repository.updateMeshNode(
        descriptor,
        frameworkInternal.ZLinkLocationWriteIntent.NewClaim
      )).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );

    const reserved = await repository.reserve({
      key: { kind: 'actor', globalId: 'actor-canonical' },
      intent: {
        stableType: 'player',
        requestContentReference: 'inline-v1:' + Buffer.from('creation-request').toString('base64url'),
        requestSha256: Buffer.alloc(32, 1),
        requestEncodedSize: 16n
      },
      target,
      creatingPayload: actorAuthorityPayload('actor-canonical', target, 'creating'),
      capacity: { actors: 1, spots: 0 }
    });
    assert.equal(reserved.kind, 'reserved');
    if (reserved.kind !== 'reserved') throw new Error('authority reserve failed');

    const authorityKey = encodeAuthorityKey('actor', 'actor-canonical');
    const rowKey = key(authorityPreimage(authorityKey));
    const before = await store.read(rowKey);
    assert.equal(before.kind, 'found');
    if (before.kind !== 'found') throw new Error('authority row is missing');
    const canonical = JSON.parse(Buffer.from(before.value.bytes).toString('utf8'));
    delete canonical.reservationId;
    const rewritten = await store.write({
      conditions: [{ kind: 'version', key: rowKey, expected: before.value.version }],
      mutations: [{ kind: 'put', key: rowKey, bytes: Buffer.from(JSON.stringify(canonical)) }]
    });
    assert.equal(rewritten.kind, 'applied');
    if (rewritten.kind !== 'applied') throw new Error('canonical authority row rewrite failed');
    const expectedStoreVersion = rewritten.putVersions.find(
      item => item.key.value === rowKey.value
    )?.version.value;
    assert.ok(expectedStoreVersion);

    const terminalGolden = JSON.parse(
      fs.readFileSync(goldenPath('creation-operation-terminal-v2.json'), 'utf8')
    );
    const terminalEnvelope = Buffer.from(terminalGolden.canonical[0].framesHex[0], 'hex');
    const operation = {
      sourceNodeRid: {
        toHex: () => '00ff10',
        toString: () => 'source-node'
      },
      sourceNodeGeneration: 7n,
      operationId: { high: 0x1n, low: 0xabcdefn }
    };
    const terminalKey = key([
      'creation-terminal',
      '00ff10',
      '7',
      '00000000000000010000000000abcdef'
    ].join('\0'));
    const completed = await repository.completeCreation({
      key: { kind: 'actor', globalId: 'actor-canonical' },
      reservationId: reserved.reservationId,
      expectedStoreVersion,
      target,
      completion: {
        kind: 'created',
        readyPayload: actorAuthorityPayload('actor-canonical', target, 'ready'),
        terminal: {
          operation,
          terminalEnvelope,
          operationDeadline: new Date(Date.now() + 60_000)
        }
      }
    });
    assert.equal(completed.kind, 'created');
    if (completed.kind !== 'created') throw new Error('canonical creation completion was rejected');
    assert.equal(completed.ready.allocation.state, 'active');
    assert.equal(completed.ready.pendingCreation, undefined);
    const storedTerminal = await store.read(terminalKey);
    assert.equal(storedTerminal.kind, 'found');
    if (storedTerminal.kind === 'found') {
      assert.deepEqual(Buffer.from(storedTerminal.value.bytes), terminalEnvelope);
    }
    const terminalRows = await store.scan({ prefix: terminalKey.value, limit: 10 });
    assert.equal(terminalRows.kind, 'page');
    if (terminalRows.kind === 'page') assert.equal(terminalRows.value.items.length, 1);
    const reread = await repository.readCreationTerminal(operation);
    assert.equal(reread.kind, 'found');
    if (reread.kind === 'found') assert.deepEqual(reread.terminalEnvelope, terminalEnvelope);
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

for (const liveMember of [false, true]) {
  test(`redis-backed ended User Spot re-creation ${liveMember ? 'keeps a live member' : 'releases ended-owner members'}`, async (t) => {
    let monotonicMs = 0;
    let descriptorMonotonicMs = 0;
    t.mock.method(performance, 'now', () => monotonicMs);
    const fixture = await redisFixture(t);
    if (fixture === undefined) return;
    const {
      encodeServiceUserSpotAuthorityPayload
    } = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
    const {
      encodeActorAuthorityPayload
    } = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
    const prefix = testPrefix(`ended-spot-members-${liveMember}`);
    const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
    const repository = testLocationRepository(store, () => monotonicMs, 5_000);
    const descriptorRepository = testLocationRepository(
      store,
      () => descriptorMonotonicMs,
      1
    );
    try {
      const publish = async (ownerId, nodeRid) => {
        const claimed = await repository.claimOwnerLease(ownerId, 60_000);
        if (claimed.kind !== 'claimed') throw new Error('owner lease claim failed');
        const target = {
          meshName: 'main',
          nodeRid,
          nodeLifecycleGeneration: 1n,
          owner: claimed.token
        };
        const descriptor = aggregateDescriptor(target, 1);
        descriptor.populationCapacity.actors.limit = 1;
        descriptor.objectCapabilities = [
          { ...descriptor.objectCapabilities[0], policy: 'disabled', hasSnapshotAdapter: false },
          {
            objectKind: 'actor',
            stableType: 'player',
            policy: 'disabled',
            hasSnapshotAdapter: false,
            limit: 1
          }
        ];
        await assert.rejects(
          descriptorRepository.updateMeshNode(
            descriptor,
            frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
          ),
          error => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
        );
        descriptorMonotonicMs += 3;
        assert.equal(
          (await descriptorRepository.updateMeshNode(
            descriptor,
            frameworkInternal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
          )).status,
          frameworkInternal.ZLinkLocationWriteStatus.Stored
        );
        return target;
      };
      const old = await publish('owner-old', 'node-old');
      const next = await publish('owner-new', 'node-new');
      const spotId = 'ended-spot';
      const spotRequest = target => ({
        key: { kind: 'user_spot', globalId: spotId },
        intent: {
          stableType: 'lobby',
          requestContentReference: 'inline-v1:' + Buffer.from(`request:${spotId}`).toString('base64url'),
          requestSha256: Buffer.alloc(32, 1),
          requestEncodedSize: 16n
        },
        target,
        creatingPayload: userSpotAuthorityPayload(spotId, target, 'creating'),
        capacity: userSpotCapacity(1)
      });
      const reserved = await repository.reserve(spotRequest(old));
      if (reserved.kind !== 'reserved') throw new Error('Spot reservation failed');
      const spot = await repository.commit({
        key: { kind: 'user_spot', globalId: spotId },
        reservationId: reserved.reservationId,
        expectedStoreVersion: reserved.creating.storeVersion.value,
        target: old,
        readyPayload: encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'lobby',
          spotId,
          ownerId: old.owner.ownerId,
          ownerLeaseGeneration: old.owner.leaseGeneration,
          ownerMeshName: 'main',
          ownerNodeRid: 'node-old',
          ownerNodeGeneration: 1n
        })
      });
      if (spot.kind !== 'committed') throw new Error('Spot commit failed');
      const memberTarget = liveMember ? next : old;
      const actorRequest = {
        key: { kind: 'actor', globalId: 'member' },
        intent: {
          stableType: 'player',
          requestContentReference: 'inline-v1:' + Buffer.from('request:member').toString('base64url'),
          requestSha256: Buffer.alloc(32, 2),
          requestEncodedSize: 16n
        },
        target: memberTarget,
        creatingPayload: actorAuthorityPayload('member', memberTarget, 'creating'),
        capacity: { actors: 1, spots: 0 }
      };
      const member = await repository.reserve(actorRequest);
      if (member.kind !== 'reserved') throw new Error('member reservation failed');
      const created = await repository.completeCreation({
        key: actorRequest.key,
        reservationId: member.reservationId,
        expectedStoreVersion: member.creating.storeVersion.value,
        target: memberTarget,
        completion: {
          kind: 'created',
          readyPayload: encodeActorAuthorityPayload({
            state: 'ready',
            stableType: 'player',
            actorId: 'member',
            currentSpotId: spotId,
            currentSpotGeneration: spot.ready.objectGeneration,
            currentSpotKind: framework.ZLinkSpotKind.User,
            ownerId: memberTarget.owner.ownerId,
            ownerLeaseGeneration: memberTarget.owner.leaseGeneration,
            meshName: 'main',
            nodeRid: memberTarget.nodeRid,
            nodeGeneration: 1n
          }),
          terminal: {
            operation: {
              sourceNodeRid: memberTarget.nodeRid,
              sourceNodeGeneration: 1n,
              operationId: { high: 3n, low: 1n }
            },
            terminalEnvelope: Buffer.from('member-terminal'),
            operationDeadline: new Date(Date.now() + 60_000)
          }
        }
      });
      assert.equal(created.kind, 'created');
      await repository.releaseOwnerLease(old.owner);
      const memberKey = encodeAuthorityKey('actor', 'member');
      if (liveMember) {
        await assert.rejects(
          repository.reserve(spotRequest(next)),
          error => error instanceof framework.ZLinkFrameworkException
            && error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
        );
        monotonicMs = 15_000;
        await assert.rejects(
          repository.reserve(spotRequest(next)),
          error => error instanceof framework.ZLinkFrameworkException
            && error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
        );
        const retained = await repository.readAuthority(encodeAuthorityKey('user_spot', spotId));
        assert.equal(retained.kind, 'snapshot');
        assert.equal(retained.storeVersion.value, spot.ready.storeVersion.value);
        assert.equal((await repository.readAuthority(memberKey)).kind, 'snapshot');
        return;
      }
      await assert.rejects(
        repository.reserve(spotRequest(next)),
        error => error instanceof framework.ZLinkFrameworkException
          && error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      monotonicMs = 14_999;
      await assert.rejects(
        repository.reserve(spotRequest(next)),
        error => error instanceof framework.ZLinkFrameworkException
          && error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      monotonicMs = 15_000;
      const recreated = await repository.reserve(spotRequest(next));
      assert.equal(recreated.kind, 'reserved');
      assert.ok(recreated.creating.objectGeneration > spot.ready.objectGeneration);
      assert.equal((await repository.readAuthority(memberKey)).kind, 'missing');
      const again = await repository.reserve({ ...actorRequest, target: next });
      assert.equal(again.kind, 'reserved');
    } finally {
      await store.dispose();
      await cleanup(fixture.client, prefix);
      await fixture.client.quit();
    }
  });
}

test('redis-backed production repository writes the golden canonical descriptor bodies', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const golden = JSON.parse(fs.readFileSync(goldenPath('store-record-v1.json'), 'utf8'));
  const prefix = testPrefix('golden-descriptor-conformance');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  const repository = testLocationRepository(store);
  try {
    const owner = await repository.claimOwnerLease('owner-a', 60_000);
    assert.equal(owner.kind, 'claimed');
    if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
    for (const [name, update] of [
      ['meshNodeDescriptor-normal', 'updateMeshNode'],
      ['clientServerDescriptor-normal', 'updateClientServer'],
      ['fanoutPublisherDescriptor-normal', 'updateFanoutPublisher']
    ]) {
      const vector = golden.valueVectors.genericOpaqueRecord.find(item => item.name === name);
      assert.ok(vector, `${name} fixture missing`);
      const body = vector.decoded.descriptor;
      const rid = { toHex: () => body.routingIdHex ?? body.serverRoutingIdHex ?? body.publisherRoutingIdHex,
        toString: () => body.routingIdHex ?? body.serverRoutingIdHex ?? body.publisherRoutingIdHex };
      const common = {
        lifecycleGeneration: BigInt(body.lifecycleGeneration), descriptorRevision: BigInt(body.descriptorRevision),
        endpoint: body.endpoint, state: framework.ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: body.securityIdentity, ownerId: owner.token.ownerId,
        leaseGeneration: owner.token.leaseGeneration, updatedAt: new Date(Number(body.updatedAtEpochMs))
      };
      const descriptor = update === 'updateMeshNode' ? {
        ...common, meshName: body.meshName, rid, objectRole: framework.ZLinkObjectRole.Server,
        entrySpotId: body.entrySpotId, channelWeights: body.channelWeights,
        applicationVersion: BigInt(body.applicationVersion), placementWeight: body.placementWeight,
        populationCapacity: { ...body.capacity, spotTypes: body.capacity.spotTypes.map(value => ({ ...value,
          objectKind: value.objectKind === 'userSpot' ? 'user_spot' : 'instance_spot' })) },
        activationConcurrency: body.activationConcurrency,
        spotTypes: [], objectCapabilities: body.objectCapabilities.map(value => ({ ...value,
          objectKind: value.objectKind === 'userSpot' ? 'user_spot' : value.objectKind === 'instanceSpot' ? 'instance_spot' : 'actor' })),
        maintenanceWave: body.maintenanceWave ?? undefined
      } : update === 'updateClientServer' ? { ...common, channelName: body.channelName, serverRid: rid, weight: body.weight }
        : { ...common, channelName: body.channelName, publisherRid: rid };
      const result = await repository[update](descriptor, frameworkInternal.ZLinkLocationWriteIntent.NewClaim);
      assert.equal(result.status, frameworkInternal.ZLinkLocationWriteStatus.Stored);
      const read = await store.read(key(vector.originalKey.replace(/\\u0000/g, '\0')));
      assert.equal(read.kind, 'found', name);
      const stored = JSON.parse(Buffer.from(read.value.bytes).toString('utf8'));
      assert.deepEqual(stored, {
        ...vector.decoded,
        leaseGeneration: String(owner.token.leaseGeneration),
        ownerId: owner.token.ownerId,
        descriptor: { ...vector.decoded.descriptor, leaseGeneration: String(owner.token.leaseGeneration), ownerId: owner.token.ownerId }
      });
    }
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

test('redis-backed production repository rejects an authority envelope without recordVersion', async (t) => {
  const fixture = await redisFixture(t);
  if (fixture === undefined) return;
  const prefix = testPrefix('record-version');
  const store = new redisLocations.ZLinkRedisLocationStore({ url: fixture.url, keyPrefix: prefix });
  const repository = testLocationRepository(store);
  const authorityKey = encodeAuthorityKey('actor', 'legacy-record');
  try {
    const written = await store.write({
      conditions: [{ kind: 'missing', key: key(authorityPreimage(authorityKey)) }],
      mutations: [{
        kind: 'put',
        key: key(authorityPreimage(authorityKey)),
        bytes: Buffer.from(JSON.stringify({ snapshot: {} }))
      }]
    });
    assert.equal(written.kind, 'applied');
    await assert.rejects(
      repository.readAuthority(authorityKey),
      (error) => {
        assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.DataLost);
        assert.match(error.message, /legacy-record.*unreadable/);
        assert.match(error.cause.message, /unrecognized recordVersion/);
        return true;
      }
    );
  } finally {
    await store.dispose();
    await cleanup(fixture.client, prefix);
    await fixture.client.quit();
  }
});

function aggregateCommitterPlan(aggregateId, snapshot, spotId, target) {
  const key = encodeAuthorityKey('user_spot', spotId);
  return {
    envelope: {
      aggregateId,
      aggregateGeneration: 1n,
      participants: [{
        key: key.value,
        objectKind: 'user_spot',
        stableType: 'lobby',
        objectGeneration: snapshot.objectGeneration,
        authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
        applicationState: Buffer.alloc(0),
        boundSessionState: Buffer.alloc(0),
        queuedMessages: [],
        timers: []
      }],
      memberships: []
    },
    participants: [
      {
        key,
        expected: snapshot,
        ownerTransition: 'newOwner',
        authorityPayload: encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'lobby',
          spotId,
          ownerId: snapshot.ownerId,
          ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
          ownerMeshName: snapshot.allocation.descriptor.meshName,
          ownerNodeRid: snapshot.allocation.descriptor.rid,
          ownerNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration
        }),
        membershipMutation: Buffer.from('[]')
      }
    ],
    targetDescriptor: { meshName: target.meshName, rid: target.nodeRid },
    targetDescriptorLifecycleGeneration: target.nodeLifecycleGeneration,
    capacity: userSpotCapacity(1),
    targetOwner: target.owner
  };
}

async function firstInventoryPage(provider, fence) {
  const prefix =
    `zlink:v11:aggregate-inventory:${fence.aggregateId.value}:`
    + `${fence.aggregateGeneration}:page:`;
  const result = await provider.scan({ prefix, limit: 1 });
  assert.equal(result.kind, 'page');
  assert.equal(result.value.items.length, 1);
  return result.value.items[0];
}

function runAggregateCrashProcess(
  operation,
  expectedExitCode,
  url,
  keyPrefix,
  fence
) {
  const fixture = path.join(
    __dirname,
    'fixtures',
    'redis-aggregate-process.js'
  );
  const result = spawnSync(process.execPath, [
    fixture,
    operation,
    url,
    keyPrefix,
    fence.aggregateId.value,
    fence.aggregateGeneration.toString()
  ], {
    cwd: path.resolve(__dirname, '../..'),
    encoding: 'utf8',
    timeout: 30_000
  });
  assert.equal(result.status, expectedExitCode, result.stderr);
}

async function redisFixture(t) {
  const client = await connectTestRedis(t);
  return client === undefined ? undefined : { url: testRedisUrl, client };
}

async function cleanup(client, prefix) {
  let cursorValue = '0';
  do {
    const page = await client.scan(cursorValue, {
      MATCH: `${prefix}:*`,
      COUNT: 100
    });
    cursorValue = String(page.cursor);
    if (page.keys.length > 0) await client.del(page.keys);
  } while (cursorValue !== '0');
}

function testLocationRepository(
  store,
  monotonicNowMs = () => performance.now(),
  ownerLeaseFencingMarginMs = 0
) {
  return new frameworkInternal.ZLinkLocationStoreRepository(
    store,
    () => new Date(),
    undefined,
    monotonicNowMs,
    ownerLeaseFencingMarginMs
  );
}

function testPrefix(scope) {
  return `zlink:opaque:${scope}:${process.pid}:${Date.now()}`;
}

function key(value) {
  return { value };
}

function version(value) {
  return { value };
}

function cursor(value) {
  return { value };
}

function reference(value) {
  return { value };
}

test('aggregate capacity contention rebuilds final commit beyond 64 conflicts', async () => {
  const conflictsBeforeSuccess = 65;
  const inner = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  let commitAttempts = 0;
  const provider = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    async write(request, signal) {
      const mutation = request.mutations.find(
        (value) => value.kind === 'put' && value.key.value.startsWith('zlink:v11:aggregate:')
      );
      const state =
        mutation === undefined
          ? undefined
          : JSON.parse(Buffer.from(mutation.bytes).toString()).state;
      if (state === 'committed' && ++commitAttempts <= conflictsBeforeSuccess) {
        return { kind: 'conflict', storeNow: new Date() };
      }
      return inner.write(request, signal);
    }
  };
  const repository = testLocationRepository(provider);
  const sourceOwner = await repository.claimOwnerLease('1304-source', 60_000);
  const targetOwner = await repository.claimOwnerLease('1304-target', 60_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  const source = {
    meshName: '1304-play',
    nodeRid: '1304-source-node',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const target = {
    meshName: '1304-play',
    nodeRid: '1304-target-node',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  for (const descriptor of [source, target]) {
    assert.equal(
      (
        await repository.updateMeshNode(
          aggregateDescriptor(descriptor, 4),
          frameworkInternal.ZLinkLocationWriteIntent.NewClaim
        )
      ).status,
      frameworkInternal.ZLinkLocationWriteStatus.Stored
    );
  }
  const authority = await createReadyUserSpot(repository, '1304-room', source);
  const request = aggregateRequest(
    { value: '13041304-1304-4304-8304-130413041304' },
    1n,
    [authority],
    target,
    ['1304-room']
  );
  const signal = AbortSignal.timeout(5000);
  const prepared = await repository.prepareAggregate(request, signal);
  assert.equal(prepared.kind, 'prepared');
  assert.equal((await repository.commitAggregate(prepared.fence, signal)).kind, 'committed');
  assert.equal(commitAttempts, conflictsBeforeSuccess + 1);
  const moved = await repository.readAuthority(request.participants[0].authorityKey);
  assert.equal(moved.ownerId, targetOwner.token.ownerId);
});

test('immediately resolved capacity Conflict terminates at the original operation deadline', async () => {
  const inner = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  let armed = false;
  let attempts = 0;
  const provider = {
    read: (...a) => inner.read(...a),
    scan: (...a) => inner.scan(...a),
    async write(...a) {
      if (armed) {
        attempts++;
        return { kind: 'conflict', storeNow: new Date() };
      }
      return inner.write(...a);
    }
  };
  const repository = testLocationRepository(provider);
  const owner = await repository.claimOwnerLease('1304-deadline-negative', 1000);
  const target = {
    meshName: '1304-deadline',
    nodeRid: '1304-negative-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  const key = { kind: 'user_spot', globalId: '1304-negative' };
  const reserved = await repository.reserve({
    key,
    intent: {
      stableType: 'lobby',
      requestContentReference: 'inline-v1:' + Buffer.from('request:1304-negative').toString('base64url'),
      requestSha256: Buffer.alloc(32, 1),
      requestEncodedSize: 16n
    },
    target,
    creatingPayload: userSpotAuthorityPayload(key.globalId, target, 'creating'),
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'lobby', count: 1 }
    }
  });
  assert.equal(reserved.kind, 'reserved');
  const deadlineMs = 50;
  const deadlineUnixMs = BigInt(Date.now() + deadlineMs);
  const signal = undefined;
  armed = true;
  await assert.rejects(
    repository.commit(
      {
        key,
        reservationId: reserved.reservationId,
        expectedStoreVersion: reserved.creating.storeVersion.value,
        target,
        readyPayload: userSpotAuthorityPayload(key.globalId, target, 'ready')
      },
      signal,
      deadlineUnixMs
    ),
    { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded }
  );
  assert.ok(attempts > 0);
});

test('immediately resolved reservation Abort Conflict terminates at the original operation deadline', async () => {
  const inner = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  let armed = false;
  let attempts = 0;
  const provider = {
    read: (...a) => inner.read(...a),
    scan: (...a) => inner.scan(...a),
    async write(...a) {
      if (armed) {
        attempts++;
        return { kind: 'conflict', storeNow: new Date() };
      }
      return inner.write(...a);
    }
  };
  const repository = testLocationRepository(provider);
  const owner = await repository.claimOwnerLease('1304-deadline-negative', 1000);
  const target = {
    meshName: '1304-deadline',
    nodeRid: '1304-negative-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  const key = { kind: 'user_spot', globalId: '1304-negative' };
  const reserved = await repository.reserve({
    key,
    intent: {
      stableType: 'lobby',
      requestContentReference: 'inline-v1:' + Buffer.from('request:1304-negative').toString('base64url'),
      requestSha256: Buffer.alloc(32, 1),
      requestEncodedSize: 16n
    },
    target,
    creatingPayload: userSpotAuthorityPayload(key.globalId, target, 'creating'),
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'lobby', count: 1 }
    }
  });
  assert.equal(reserved.kind, 'reserved');
  const deadlineMs = 50;
  const deadlineUnixMs = BigInt(Date.now() + deadlineMs);
  const signal = undefined;
  armed = true;
  await assert.rejects(
    repository.abort(
      {
        key,
        reservationId: reserved.reservationId,
        expectedStoreVersion: reserved.creating.storeVersion.value,
        target
      },
      signal,
      deadlineUnixMs
    ),
    { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded }
  );
  assert.ok(attempts > 0);
});

for (const transition of ['preserve', 'newOwner']) {
  for (const outcome of ['abort', 'commit']) {
    test(`shared aggregate authority ${transition} ${outcome} preserves preparation visibility and clears progress`, async () => {
      const provider = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
      const repository = testLocationRepository(provider);
      const sourceOwner = await repository.claimOwnerLease('shared-source', 60_000);
      const targetOwner = await repository.claimOwnerLease('shared-target', 60_000);
      const sourceDescriptor = {
        meshName: 'shared',
        nodeRid: 'source',
        nodeLifecycleGeneration: 1n,
        owner: sourceOwner.token
      };
      const target = {
        meshName: 'shared',
        nodeRid: 'target',
        nodeLifecycleGeneration: 1n,
        owner: targetOwner.token
      };
      for (const descriptor of [sourceDescriptor, target]) {
        await repository.updateMeshNode(
          aggregateDescriptor(descriptor, 4),
          frameworkInternal.ZLinkLocationWriteIntent.NewClaim
        );
      }
      const source = transition === 'preserve' ? target : sourceDescriptor;
      const ready = await createReadyUserSpot(repository, 'shared-room', source);
      const authorityKey = encodeAuthorityKey('user_spot', 'shared-room');
      const rowKey = { value: authorityPreimage(authorityKey) };
      const before = await provider.read(rowKey);
      const initialRecord = JSON.parse(Buffer.from(before.value.bytes).toString());
      assert.equal(Object.hasOwn(initialRecord, 'aggregate'), false);
      assert.equal(Object.hasOwn(initialRecord, 'visibleStoreVersion'), false);
      const request = aggregateRequest(
        { value: '47304730-4730-4730-8730-473047304730' },
        9007199254740993n,
        [ready],
        target,
        ['shared-room']
      );
      request.participants[0].ownerTransition = transition;
      if (transition === 'preserve') request.capacity = { actors: 0, spots: 0 };
      const prepared = await repository.prepareAggregate(request);
      assert.equal(prepared.kind, 'prepared');
      const stored = await provider.read(rowKey);
      const record = JSON.parse(Buffer.from(stored.value.bytes).toString());
      assert.deepEqual(
        Object.keys(record.aggregate).sort(),
        [
          'aggregateId',
          'aggregateGeneration',
          'index',
          'expectedStoreVersion',
          'ownerTransition',
          'targetAuthorityOwnerGeneration',
          'authorityPayloadSha256',
          'membershipMutationSha256'
        ].sort()
      );
      assert.equal(record.aggregate.aggregateId, request.aggregateId.value);
      assert.equal(record.aggregate.aggregateGeneration, '9007199254740993');
      assert.equal(record.aggregate.index, 0);
      assert.equal(record.aggregate.expectedStoreVersion, ready.storeVersion.value);
      assert.equal(record.aggregate.ownerTransition, transition);
      assert.match(record.aggregate.targetAuthorityOwnerGeneration, /^[1-9][0-9]*$/);
      assert.equal(
        record.aggregate.authorityPayloadSha256,
        createHash('sha256').update(request.participants[0].authorityPayload).digest('hex')
      );
      assert.equal(
        record.aggregate.membershipMutationSha256,
        createHash('sha256').update(request.participants[0].membershipMutation).digest('hex')
      );
      assert.equal(record.visibleStoreVersion, ready.storeVersion.value);
      assert.notEqual(stored.value.version.value, ready.storeVersion.value);
      const aggregateRow = await provider.read({
        value: `zlink:v11:aggregate:${request.aggregateId.value}:9007199254740993`
      });
      assert.equal(aggregateRow.kind, 'found');
      const preparing = await repository.readAuthority(authorityKey);
      assert.deepEqual(preparing.payload, ready.payload);
      assert.equal(preparing.storeVersion.value, ready.storeVersion.value);
      assert.equal(
        (
          await repository.compareExchangeAuthority(authorityKey, ready.storeVersion, {
            kind: 'put',
            payload: Buffer.from('must-conflict'),
            generationTransition: 'preserve'
          })
        ).kind,
        'conflict'
      );
      if (process.env.ZLINK_TEST_JAVA_AUTHORITY_CLASSPATH) {
        const java = spawnSync(
          'java',
          [
            '--class-path',
            process.env.ZLINK_TEST_JAVA_AUTHORITY_CLASSPATH,
            path.join(__dirname, 'fixtures/AuthorityRecordRoundTrip.java')
          ],
          { input: stored.value.bytes, encoding: 'utf8' }
        );
        assert.equal(java.status, 0, java.stderr);
        const javaRecord = JSON.parse(java.stdout);
        assert.deepEqual(javaRecord.aggregate, record.aggregate);
        assert.equal(javaRecord.visibleStoreVersion, record.visibleStoreVersion);
        assert.equal(
          (
            await provider.write({
              conditions: [{ kind: 'version', key: rowKey, expected: stored.value.version }],
              mutations: [{ kind: 'put', key: rowKey, bytes: Buffer.from(java.stdout) }]
            })
          ).kind,
          'applied'
        );
        const javaVisible = await testLocationRepository(provider).readAuthority(authorityKey);
        assert.equal(javaVisible.storeVersion.value, ready.storeVersion.value);
        assert.deepEqual(javaVisible.payload, ready.payload);
        console.log(`Java authority codec -> Node ${transition} ${outcome}: read and update`);
      }
      const recovered = testLocationRepository(provider);
      const result =
        outcome === 'abort'
          ? await recovered.abortAggregate(prepared.fence)
          : await recovered.commitAggregate(prepared.fence);
      assert.equal(result.kind, outcome === 'abort' ? 'aborted' : 'committed');
      const finalized = await provider.read(rowKey);
      const finalRecord = JSON.parse(Buffer.from(finalized.value.bytes).toString());
      assert.equal(Object.hasOwn(finalRecord, 'aggregate'), false);
      assert.equal(Object.hasOwn(finalRecord, 'visibleStoreVersion'), false);
      const visible = await recovered.readAuthority(authorityKey);
      assert.equal(visible.storeVersion.value, finalized.value.version.value);
      assert.deepEqual(
        visible.payload,
        outcome === 'abort'
          ? ready.payload
          : transition === 'preserve'
            ? request.participants[0].authorityPayload
            : encodeServiceUserSpotAuthorityPayload({
                ...decodeServiceReadySpotAuthority(request.participants[0].authorityPayload),
                ownerId: request.targetOwner.ownerId,
                ownerLeaseGeneration: request.targetOwner.leaseGeneration,
                ownerMeshName: request.targetDescriptor.meshName,
                ownerNodeRid: request.targetDescriptor.rid,
                ownerNodeGeneration: request.targetDescriptorLifecycleGeneration
              })
      );
      assert.equal(
        visible.ownerId,
        outcome === 'commit' && transition === 'newOwner'
          ? target.owner.ownerId
          : source.owner.ownerId
      );
      assert.equal(
        (
          await recovered.compareExchangeAuthority(authorityKey, visible.storeVersion, {
            kind: 'put',
            payload: Buffer.from('updated'),
            generationTransition: 'preserve'
          })
        ).kind,
        'stored'
      );
    });
  }
}

for (const state of ['preparing', 'prepared', 'committed', 'aborted']) {
  test(`aggregate ${state} exposes the correct authority store version`, async () => {
    const provider = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
    const repository = testLocationRepository(provider);
    const owner = await repository.claimOwnerLease('version-owner', 60_000);
    const target = {
      meshName: 'version',
      nodeRid: 'node',
      nodeLifecycleGeneration: 1n,
      owner: owner.token
    };
    await repository.updateMeshNode(
      aggregateDescriptor(target, 4),
      frameworkInternal.ZLinkLocationWriteIntent.NewClaim
    );
    const ready = await createReadyUserSpot(repository, 'version-room', target);
    const key = encodeAuthorityKey('user_spot', 'version-room');
    const request = aggregateRequest(
      { value: '48304830-4830-4830-8830-483048304830' },
      1n,
      [ready],
      target,
      ['version-room']
    );
    request.participants[0].ownerTransition = 'preserve';
    request.capacity = { actors: 0, spots: 0 };
    assert.equal((await repository.prepareAggregate(request)).kind, 'prepared');
    const rowKey = { value: authorityPreimage(key) };
    const row = await provider.read(rowKey);
    assert.notEqual(row.value.version.value, ready.storeVersion.value);
    const aggregateKey = { value: `zlink:v11:aggregate:${request.aggregateId.value}:1` };
    const aggregate = await provider.read(aggregateKey);
    const value = JSON.parse(Buffer.from(aggregate.value.bytes).toString());
    value.state = state;
    await provider.write({
      conditions: [],
      mutations: [{ kind: 'put', key: aggregateKey, bytes: Buffer.from(JSON.stringify(value)) }]
    });
    const snapshot = await repository.readAuthority(key);
    assert.equal(
      snapshot.storeVersion.value,
      state === 'preparing' || state === 'prepared'
        ? ready.storeVersion.value
        : row.value.version.value
    );
    if (state === 'aborted') {
      assert.deepEqual(
        { ...snapshot, storeVersion: ready.storeVersion, storeNow: ready.storeNow },
        ready
      );
      assert.equal(
        (
          await repository.compareExchangeAuthority(key, ready.storeVersion, {
            kind: 'put',
            payload: Buffer.from('stale'),
            generationTransition: 'preserve'
          })
        ).kind,
        'conflict'
      );
      assert.equal(
        (
          await repository.compareExchangeAuthority(key, snapshot.storeVersion, {
            kind: 'put',
            payload: Buffer.from('updated'),
            generationTransition: 'preserve'
          })
        ).kind,
        'stored'
      );
    }
  });
}

test('committed aggregate projects target and physical version with prepared relocation', async () => {
  const provider = new frameworkInternal.ZLinkInMemoryProviderLocationStore();
  const repository = testLocationRepository(provider);
  const sourceOwner = await repository.claimOwnerLease('projection-source', 60_000);
  const targetOwner = await repository.claimOwnerLease('projection-target', 60_000);
  const source = {
    meshName: 'projection',
    nodeRid: 'source',
    nodeLifecycleGeneration: 1n,
    owner: sourceOwner.token
  };
  const target = {
    meshName: 'projection',
    nodeRid: 'target',
    nodeLifecycleGeneration: 1n,
    owner: targetOwner.token
  };
  await repository.updateMeshNode(
    aggregateDescriptor(source, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  await repository.updateMeshNode(
    aggregateDescriptor(target, 4),
    frameworkInternal.ZLinkLocationWriteIntent.NewClaim
  );
  const ready = await createReadyUserSpot(repository, 'projection-room', source);
  const key = encodeAuthorityKey('user_spot', 'projection-room');
  const request = aggregateRequest(
    { value: '48304830-4830-4830-8830-483048304831' },
    1n,
    [ready],
    target,
    ['projection-room']
  );
  const prepared = await repository.prepareAggregate(request);
  assert.equal(prepared.kind, 'prepared');
  const rowKey = { value: authorityPreimage(key) };
  const row = await provider.read(rowKey);
  const record = JSON.parse(Buffer.from(row.value.bytes).toString());
  const fence = {
    nodeRid: '736f75726365',
    nodeGeneration: '1',
    ownerId: 'projection-source',
    ownerLeaseGeneration: '1'
  };
  const targetFence = {
    nodeRid: '746172676574',
    nodeGeneration: '1',
    ownerId: 'projection-target',
    ownerLeaseGeneration: '1'
  };
  record.aggregate.relocation = {
    relocationId: request.aggregateId.value,
    phase: 'prepared',
    source: fence,
    target: { ...targetFence, attemptGeneration: '1' },
    coordinator: { ...fence, expectedStoreVersion: ready.storeVersion.value },
    sourceInventorySha256: '0'.repeat(64),
    applicationVersion: '1'
  };
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: rowKey, bytes: Buffer.from(JSON.stringify(record)) }]
  });
  const physical = await provider.read(rowKey);
  const aggregateKey = { value: `zlink:v11:aggregate:${request.aggregateId.value}:1` };
  const aggregate = await provider.read(aggregateKey);
  const value = JSON.parse(Buffer.from(aggregate.value.bytes).toString());
  value.state = 'committed';
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: aggregateKey, bytes: Buffer.from(JSON.stringify(value)) }]
  });
  const snapshot = await repository.readAuthority(key);
  assert.equal(snapshot.storeVersion.value, physical.value.version.value);
  assert.equal(snapshot.ownerId, targetOwner.token.ownerId);
  assert.equal(snapshot.relocation.phase, 'committed');
  assert.equal(snapshot.relocation.target.ownerId, targetOwner.token.ownerId);
  const sourceAuthority = decodeServiceReadySpotAuthority(request.participants[0].authorityPayload);
  const projectedPayload = encodeServiceUserSpotAuthorityPayload({
    ...sourceAuthority,
    ownerId: request.targetOwner.ownerId,
    ownerLeaseGeneration: request.targetOwner.leaseGeneration,
    ownerMeshName: request.targetDescriptor.meshName,
    ownerNodeRid: request.targetDescriptor.rid,
    ownerNodeGeneration: request.targetDescriptorLifecycleGeneration
  });
  assert.deepEqual(snapshot.payload, projectedPayload);
  assert.equal((await repository.commitAggregate(prepared.fence)).kind, 'alreadyCommitted');
  const normalized = await provider.read(rowKey);
  const normalizedRecord = JSON.parse(Buffer.from(normalized.value.bytes).toString());
  assert.equal(normalizedRecord.aggregate.aggregateId, undefined);
  assert.equal(normalizedRecord.aggregate.relocation.phase, 'prepared');
  assert.deepEqual(Buffer.from(normalizedRecord.payload, 'base64'), projectedPayload);
});
