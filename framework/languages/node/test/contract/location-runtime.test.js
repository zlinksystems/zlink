const { goldenPath } = require('../../scripts/wire-paths');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const { liveUserSpotAuthority } = require('../helpers/live-user-spot-authority');
const {
  actorAuthorityPayload,
  aggregateDescriptor,
  createReadyUserSpot,
  userSpotReserveRequest
} = require('./helpers/location-aggregate-fixture');
const { createReadyActor } = require('./helpers/location-aggregate-actor-fixture');
const {
  encodeActorAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const { ownerLeaseClaimMutation } = require('./helpers/owner-lease-claim-mutation');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const { getEventListeners } = require('node:events');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const { startupClaim } = require('./fixtures/startup-claim');
const deferred = require('./helpers/deferred.cjs');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  createAbortError,
  createDeadlineExceededError
} = require('../../packages/framework/dist/runtime/abort');
const {
  DEFAULT_HOST_CONTROL_TIMEOUT_MS
} = require('../../packages/framework/dist/contracts/Configuration/InternalDefaults');
const {
  ZLinkActorLocationClaims
} = require('../../packages/framework/dist/runtime/locations/actor-location-claims');
const {
  ZLinkSpotLocationClaims
} = require('../../packages/framework/dist/runtime/locations/spot-location-claims');
const authorityKeys = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  describeCreationRequest,
  readCreationRequest
} = require('../../packages/framework/dist/runtime/locations/creation-request-record');
const { ZLinkRedisLocationStore } = require('../../packages/framework-locations-redis/dist');
const msgpack = require('@msgpack/msgpack');

const encodeObjectEntry = (entry) => ({
  globalId: entry.globalId,
  objectGeneration: Number(entry.objectGeneration),
  meshName: entry.meshName,
  nodeRid: entry.nodeRid.toString(),
  state: entry.state,
  stableType: entry.stableType
});

// Target-contract pin for checklist C-3 (store record golden fixture). The
// generic value vectors remain decode-side pins; creation-terminal also
// exercises the production logical-key builder added to the opaque store.
test('store record golden fixture: key derivation and value byte vectors decode as pinned', async () => {
  const fixture = JSON.parse(
    fs.readFileSync(
      goldenPath('store-record-v1.json'),
      'utf8'
    )
  );

  // zlink-location-v3 and zlink-relocation-v1 are Redis Cluster hashtags
  // ({...}) so a multi-key EVAL script (record + sequence counter + index,
  // 22-location-store-redis.md#7) stays same-slot atomic under Cluster; a
  // brace-less key would let Cluster route the keys to different slots.
  for (const key of fixture.keyDerivation) {
    const preimageBytes = Buffer.from(key.preimageHex, 'hex');
    const sha256Hex = crypto.createHash('sha256').update(preimageBytes).digest('hex');
    assert.equal(sha256Hex, key.sha256Hex, `sha256 mismatch: ${key.record}`);
    assert.equal(
      key.redisKey,
      `${fixture.prefixExample}:{zlink-location-v3}:opaque:${sha256Hex}`,
      `redis key assembly mismatch: ${key.record}`
    );
  }
  assert.equal(fixture.namespace, '{zlink-location-v3}:opaque');

  const creation = fixture.keyDerivation.find((item) => item.record === 'creation-terminal');
  assert.ok(creation);
  let actualCreationPreimage;
  const repository = testLocationStoreRepository({
    async read(key) {
      actualCreationPreimage = key.value;
      return { kind: 'missing', storeNow: new Date(0) };
    }
  });
  await repository.readCreationTerminal({
    sourceNodeRid: {
      toHex: () => creation.components.sourceNodeRidHex,
      toString: () => creation.components.sourceNodeRidHex
    },
    sourceNodeGeneration: BigInt(creation.components.sourceHostGeneration),
    operationId: {
      high: BigInt(creation.components.operationIdHigh),
      low: BigInt(creation.components.operationIdLow)
    }
  });
  assert.equal(
    Buffer.from(actualCreationPreimage, 'utf8').toString('hex'),
    creation.preimageHex,
    'production key builder mismatch: creation-terminal'
  );

  const relocationBlobBytes = Buffer.from(fixture.relocationBlob.rawBytesHex, 'hex');
  assert.ok(relocationBlobBytes.length > 0);
  assert.equal(
    fixture.relocationBlob.redisKey,
    `${fixture.prefixExample}:{zlink-relocation-v1}:blob:${fixture.relocationBlob.reference}`
  );

  for (const vector of fixture.valueVectors.genericOpaqueRecord) {
    const fullBytes = Buffer.from(vector.fullValueHex, 'hex');
    assert.equal(fullBytes[0], 0x01, `format tag mismatch: ${vector.name}`);
    const decoded = msgpack.decode(fullBytes.subarray(1), { rawStrings: false });
    assert.equal(decoded.length, 5, `member arity mismatch: ${vector.name}`);
    const [originalKey, rawBytes, version, expiresAtMs, tombstone] = decoded;
    assert.equal(
      originalKey,
      vector.originalKey.replace(/\\u0000/g, '\0'),
      `originalKey mismatch: ${vector.name}`
    );
    assert.equal(
      Buffer.from(rawBytes, 'utf8').toString('hex'),
      vector.jsonBytesHex,
      `rawBytes mismatch: ${vector.name}`
    );
    assert.equal(version, vector.version, `version mismatch: ${vector.name}`);
    assert.equal(String(expiresAtMs), vector.expiresAtMs, `expiresAtMs mismatch: ${vector.name}`);
    assert.equal(tombstone, vector.tombstone, `tombstone mismatch: ${vector.name}`);
    if (!vector.tombstone) {
      assert.deepEqual(JSON.parse(rawBytes), vector.decoded, `JSON field mismatch: ${vector.name}`);
    }
  }
});

test('creation request record uses the golden store key and verifies the stored bytes', async () => {
  const fixture = JSON.parse(fs.readFileSync(goldenPath('store-record-v1.json'), 'utf8'));
  const key = fixture.keyDerivation.find((item) => item.record === 'creation-request');
  assert.ok(key, 'missing creation-request key vector in store-record-v1.json');

  const reservationId = 'r1';
  const preimage = `creation-request\0${reservationId}`;
  assert.equal(Buffer.from(preimage, 'utf8').toString('hex'), key.preimageHex);
  assert.equal(crypto.createHash('sha256').update(preimage).digest('hex'), key.sha256Hex);

  const requestBytes = Buffer.from('00017f80ff', 'hex');
  const { content, bytes } = describeCreationRequest({
    key: { kind: 'actor', globalId: 'actor-a' },
    intent: { stableType: 'player', requestBytes }
  });
  assert.deepEqual(bytes, requestBytes);
  assert.equal(content.requestContentReference, 'record-v1');
  assert.equal(content.requestEncodedSize, 5n);
  assert.equal(
    content.requestSha256.toString('hex'),
    '0150a92bb1212cd00516b65fde0704614760000963874fcbb11eaa734ee87809'
  );

  let storedBytes = bytes;
  const provider = new ZLinkRedisLocationStore({
    keyPrefix: fixture.prefixExample,
    client: {
      isOpen: true,
      isReady: true,
      async sendCommand(args) {
        assert.deepEqual(args.slice(2), ['1', key.redisKey]);
        return storedBytes === undefined ? [0, 0] : [1, 0, preimage, storedBytes, '1', 0];
      }
    }
  });
  const repository = testLocationStoreRepository(provider);
  const pending = { reservationId, ...content };
  assert.deepEqual(await readCreationRequest(repository, pending), new Uint8Array(requestBytes));
  assert.equal(
    await readCreationRequest(repository, { ...pending, requestEncodedSize: 4n }),
    undefined
  );
  assert.equal(
    await readCreationRequest(repository, { ...pending, requestContentReference: 'inline-v1:AA' }),
    undefined
  );
  storedBytes = Buffer.from('00017f80fe', 'hex');
  assert.equal(await readCreationRequest(repository, pending), undefined);
  storedBytes = undefined;
  assert.equal(await readCreationRequest(repository, pending), undefined);
});

test('authority key codec consumes the shared fixture and rejects non-canonical input', () => {
  const fixture = JSON.parse(
    fs.readFileSync(
      goldenPath('authority-key-v1.json'),
      'utf8'
    )
  );
  for (const item of fixture.cases) {
    const globalId = Buffer.from(item.identityHex, 'hex').toString('utf8');
    const kind = item.objectKind === 'actor' ? 'actor' : 'user_spot';
    assert.equal(authorityKeys.encodeAuthorityKey(kind, globalId).value, item.encoded);
    assert.deepEqual(authorityKeys.decodeAuthorityKey({ value: item.encoded }), {
      kind,
      globalId
    });
  }

  const maximum = authorityKeys.encodeAuthorityKey('actor', '\0'.repeat(255));
  assert.equal(Buffer.byteLength(maximum.value), 776);
  assert.equal(authorityKeys.decodeAuthorityKey(maximum).globalId.length, 255);
  for (const value of [
    'zla1:a:01:A',
    'zla1:a:256:' + '%00'.repeat(256),
    'zla1:a:1:%41',
    'zla1:a:1:%c3',
    'zla1:a:1::',
    'zla1:a:1:%FF'
  ]) {
    assert.throws(() => authorityKeys.decodeAuthorityKey({ value }), TypeError);
  }
});

test('an isolation racing renewal closes the old Actor first and acknowledges it after its cleanup', async (t) => {
  const provider = new internal.ZLinkInMemoryProviderLocationStore();
  const repository = testLocationStoreRepository(provider);
  const runtime = runtimeFor(repository, { ownerId: 'live' });
  await runtime.start(rid('live'));
  t.after(() => runtime.stop());
  const owner = runtime.currentOwnerToken;
  runtime.confirmOwnerPublication(owner);
  const leaseKey = { value: 'owner-lease\0live' };
  const lease = await provider.read(leaseKey);
  const key = authorityKeys.encodeAuthorityKey('actor', 'isolated');
  const original = { value: 'authority\0actor\0isolated' };
  const markerKey = { value: 'authority-isolation\0actor\0isolated' };
  const revisionKey = { value: 'authority-isolation-revision' };
  const actor = {};
  const closing = deferred();
  const closed = deferred();
  runtime.trackExecution(
    actor,
    () => true,
    () => {
      closing.resolve();
      return closed.promise;
    },
    undefined,
    key
  );
  const write = provider.write.bind(provider);
  const bad = await write({
    conditions: [],
    mutations: [{ kind: 'put', key: original, bytes: Buffer.from('{') }]
  });
  const renewals = [];
  const decisions = [];
  t.mock.method(provider, 'write', async (batch, signal) => {
    if (batch.mutations.some((m) => m.kind === 'put' && m.key.value === leaseKey.value)) {
      renewals.push(batch);
      decisions.push(runtime.executionDecision(actor));
      if (renewals.length === 1) {
        await assert.rejects(repository.readAuthority(key), {
          kind: framework.ZLinkFrameworkErrorKind.DataLost
        });
      }
    }
    return write(batch, signal);
  });

  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  await closing.promise;
  // The renewal that saw the marker closed the admission of the old Actor before its write.
  assert.deepEqual(decisions, ['allowed', 'lost']);
  assert.equal(runtime.executionDecision({}), 'allowed');
  assert.notDeepEqual((await provider.read(leaseKey)).value.version, lease.value.version);
  const marker = JSON.parse(Buffer.from((await provider.read(markerKey)).value.bytes));
  assert.match(marker.isolationGeneration, /^[0-9a-f]{32}$/);
  assert.equal(marker.brokenRawVersion, bad.putVersions[0].version.value);
  const ackKey = {
    value: [
      'authority-isolation-ack',
      'actor',
      'isolated',
      marker.isolationGeneration,
      owner.ownerId,
      owner.leaseGeneration
    ].join('\0')
  };
  assert.equal((await provider.read(ackKey)).kind, 'missing');
  closed.resolve();
  await closed.promise;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.deepEqual(runtime.currentOwnerToken, owner);
  assert.equal(renewals.length, 3);
  assert.ok(
    renewals[0].conditions.some((c) => c.kind === 'missing' && c.key.value === revisionKey.value)
  );
  const revision = await provider.read(revisionKey);
  assert.ok(
    renewals[1].conditions.some(
      (c) =>
        c.kind === 'version' &&
        c.key.value === revisionKey.value &&
        c.expected.value === revision.value.version.value
    )
  );
  assert.ok(renewals[1].mutations.every((m) => m.key.value !== ackKey.value));
  assert.ok(renewals[2].mutations.some((m) => m.key.value === ackKey.value));
  assert.deepEqual(JSON.parse(Buffer.from((await provider.read(ackKey)).value.bytes)), {
    recordVersion: 1,
    isolationGeneration: marker.isolationGeneration,
    brokenRawVersion: marker.brokenRawVersion,
    ownerId: owner.ownerId,
    leaseGeneration: owner.leaseGeneration.toString()
  });
  assert.equal(runtime.executionDecision(actor), 'lost');
  assert.throws(() =>
    runtime.trackExecution(
      {},
      () => true,
      () => {},
      undefined,
      key
    )
  );
});

/** The deletion waits this long after the first scan in which no unconfirmed lease was left. */
const ISOLATION_RELEASE_WAIT_MS = 750;

async function isolationFixture(t, kind = 'actor') {
  const margin = 100;
  let now = 0;
  const storeNow = () => new Date(now);
  const provider = new internal.ZLinkInMemoryProviderLocationStore(storeNow);
  const repository = new internal.ZLinkLocationStoreRepository(
    provider,
    storeNow,
    undefined,
    () => now,
    margin
  );
  const runtime = runtimeFor(repository, {
    ownerId: 'isolating',
    monotonicNowMs: () => now,
    locationOptions: {
      ownerLeaseTtlMs: 1000,
      ownerLeaseRenewIntervalMs: 250,
      ownerLeaseFencingMarginMs: margin,
      ownerIsolationTimeoutMs: 1000 + ISOLATION_RELEASE_WAIT_MS - margin
    }
  });
  await runtime.start(rid('isolating'));
  t.after(() => runtime.stop());
  const key = authorityKeys.encodeAuthorityKey(kind === 'actor' ? 'actor' : 'user_spot', 'damaged');
  const row = { value: 'authority\0' + kind + '\0damaged' };
  const marker = { value: 'authority-isolation\0' + kind + '\0damaged' };
  const counters = ['object-counter', 'authority-owner-counter'].map((name) => ({
    value: 'zlink:v12:' + name + '\0' + kind + '\0damaged'
  }));
  async function damage(bytes) {
    assert.equal(
      (
        await provider.write({
          conditions: [],
          mutations: [{ kind: 'put', key: row, bytes }]
        })
      ).kind,
      'applied'
    );
    await assert.rejects(repository.readAuthority(key), {
      kind: framework.ZLinkFrameworkErrorKind.DataLost
    });
    assert.equal((await provider.read(marker)).kind, 'found');
  }
  async function renew(at) {
    now = at;
    assert.equal(await runtime.renewOwnerLeaseOnce(), true);
    await repository[inspectRuntime]().isolationRelease;
  }
  return {
    provider,
    storeNow,
    repository,
    runtime,
    key,
    row,
    marker,
    counters,
    damage,
    renew,
    advance: (at) => {
      now = at;
    }
  };
}

for (const lostReply of [false, true]) {
  test('isolation timestamps a delayed marker commit, lost reply=' + lostReply, async (t) => {
    const { provider, marker, damage, renew, advance } = await isolationFixture(t);
    const write = provider.write.bind(provider);
    t.mock.method(provider, 'write', async (batch, signal) => {
      if (batch.conditions.some((c) => c.kind === 'missing' && c.key.value === marker.value)) {
        advance(100);
        const result = await write(batch, signal);
        advance(200);
        if (lostReply) throw new Error('Lost marker reply');
        return result;
      }
      return write(batch, signal);
    });
    await damage(Buffer.from('{'));
    const q = lostReply ? 200 : 100;
    const timed = JSON.parse(Buffer.from((await provider.read(marker)).value.bytes));
    assert.equal(timed.isolatedAtStoreMs, q);
    await renew(500);
    await renew(1249);
    assert.equal((await provider.read(marker)).kind, 'found');
    await renew(1250);
    assert.equal((await provider.read(marker)).kind, 'missing');
  });
}

test('isolation acknowledges a null timestamp and defers deletion until exact read recovery', async (t) => {
  const { provider, runtime, marker, damage, renew } = await isolationFixture(t);
  const write = provider.write.bind(provider);
  let blocked = true;
  t.mock.method(provider, 'write', (batch, signal) => {
    if (blocked && batch.mutations.length === 1 && batch.mutations[0].key.value === marker.value)
      throw new Error('Timestamp write failed');
    return write(batch, signal);
  });
  await damage(Buffer.from('{'));
  await renew(500);
  await renew(1250);
  const untimed = JSON.parse(Buffer.from((await provider.read(marker)).value.bytes));
  assert.equal(untimed.isolatedAtStoreMs, null);
  const { ownerId, leaseGeneration } = runtime.currentOwnerToken;
  const ack = {
    value: [
      'authority-isolation-ack',
      'actor',
      'damaged',
      untimed.isolationGeneration,
      ownerId,
      leaseGeneration
    ].join('\0')
  };
  assert.equal((await provider.read(ack)).kind, 'found');
  blocked = false;
  await renew(1500);
  const timed = JSON.parse(Buffer.from((await provider.read(marker)).value.bytes));
  assert.equal(timed.isolatedAtStoreMs, 1500);
  assert.equal(timed.isolationGeneration, untimed.isolationGeneration);
  await renew(2200);
  await renew(2949);
  assert.equal((await provider.read(marker)).kind, 'found');
  await renew(2950);
  assert.equal((await provider.read(marker)).kind, 'missing');
});

test('isolation does not count a scan from before the marker', async (t) => {
  const { provider, marker, damage, renew, advance } = await isolationFixture(t);
  advance(600);
  await damage(Buffer.from('{'));
  // The Store went back to an earlier time.
  await renew(500);
  await renew(1250);
  assert.equal((await provider.read(marker)).kind, 'found');
  await renew(2000);
  assert.equal((await provider.read(marker)).kind, 'missing');
});

test('isolation accepts a complete scan after the earlier unobserved lease has expired', async (t) => {
  const { provider, repository, marker, damage, renew } = await isolationFixture(t);
  assert.equal((await repository.claimOwnerLease('unobserved', 300)).kind, 'claimed');
  await damage(Buffer.from('{'));
  await renew(500);
  await renew(1250);
  assert.equal((await provider.read(marker)).kind, 'missing');
});

test('isolation waits again after a scan that still shows a lease without an acknowledgment', async (t) => {
  const { provider, repository, marker, damage, renew, advance } = await isolationFixture(t);
  assert.equal((await repository.claimOwnerLease('unconfirmed', 1000)).kind, 'claimed');
  await damage(Buffer.from('{'));
  await renew(500);
  // Its host still runs a handler of the object, so it renews and puts the acknowledgment off.
  advance(900);
  const lease = { value: 'owner-lease\0unconfirmed' };
  const held = await provider.read(lease);
  await provider.write({
    conditions: [{ kind: 'version', key: lease, expected: held.value.version }],
    mutations: [{ kind: 'put', key: lease, bytes: held.value.bytes, retentionMs: 1100 }]
  });
  await renew(1250);
  await renew(1750);
  assert.equal((await provider.read(marker)).kind, 'found');
  await renew(2250);
  await renew(2749);
  assert.equal((await provider.read(marker)).kind, 'found');
  await renew(2750);
  assert.equal((await provider.read(marker)).kind, 'missing');
});

for (const replacement of ['healthy', 'missing']) {
  test('isolation prevents typed access after an external change to ' + replacement, async (t) => {
    const { provider, repository, row, key, marker, damage, renew } = await isolationFixture(t);
    const descriptor = await ownedPlacementDescriptor(repository, 'external', 'external', 500);
    const owner = { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration };
    await repository.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim);
    const request = authorityReserveRequest('damaged', descriptor, owner);
    assert.equal((await repository.reserve(request)).kind, 'reserved');
    const original = await provider.read(row);
    await damage(Buffer.from('{'));
    const isolated = await provider.read(marker);
    const mutation =
      replacement === 'healthy'
        ? { kind: 'put', key: row, bytes: original.value.bytes }
        : { kind: 'delete', key: row };
    assert.equal((await provider.write({ conditions: [], mutations: [mutation] })).kind, 'applied');
    const changed = await provider.read(row);
    const dataLost = { kind: framework.ZLinkFrameworkErrorKind.DataLost };
    await assert.rejects(repository.readAuthority(key), dataLost);
    await assert.rejects(repository.reserve(request), dataLost);
    const page = await repository.listAuthorities('zla1:a:', undefined, 10);
    assert.equal(page.kind, 'page');
    assert.equal(page.items.length, 0);
    await renew(500);
    await renew(1250);
    assert.deepEqual((await provider.read(marker)).value.version, isolated.value.version);
    const retained = await provider.read(row);
    assert.equal(retained.kind, changed.kind);
    if (retained.kind === 'found') assert.deepEqual(retained.value.version, changed.value.version);
  });
}

test('isolation on a new host rejects late activation and acknowledges its own lease generation', async (t) => {
  const { provider, repository, key, marker, damage } = await isolationFixture(t);
  await damage(Buffer.from('{'));
  const next = runtimeFor(repository, { ownerId: 'other' });
  await next.start(rid('other'));
  t.after(() => next.stop());
  const { isolationGeneration } = JSON.parse(
    Buffer.from((await provider.read(marker)).value.bytes)
  );
  const { ownerId, leaseGeneration } = next.currentOwnerToken;
  const ack = await provider.read({
    value: [
      'authority-isolation-ack',
      'actor',
      'damaged',
      isolationGeneration,
      ownerId,
      leaseGeneration
    ].join('\0')
  });
  assert.equal(ack.kind, 'found');
  const late = {};
  assert.throws(() =>
    next.trackExecution(
      late,
      () => true,
      () => {},
      undefined,
      key
    )
  );
  assert.equal(next.executionDecision(late), 'lost');
});

test('isolation withholds only the acknowledgment while a local operation can still publish the old Actor', async (t) => {
  const { provider, runtime, key, marker, damage } = await isolationFixture(t);
  let settled = false;
  let discarded = 0;
  const actor = {};
  const lease = { value: 'owner-lease\0isolating' };
  const original = await provider.read(lease);
  runtime.trackExecution(
    actor,
    () => settled,
    () => {
      discarded++;
    },
    undefined,
    key
  );
  await damage(Buffer.from('{'));
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.equal(runtime.executionDecision(actor), 'lost');
  assert.equal(discarded, 0);
  assert.notDeepEqual((await provider.read(lease)).value.version, original.value.version);
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), false);
  settled = true;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.equal(discarded, 1);
  assert.equal(runtime.executionDecision(actor), 'lost');
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), true);
});

async function acknowledged(provider, marker, { ownerId, leaseGeneration }) {
  const { isolationGeneration } = JSON.parse(
    Buffer.from((await provider.read(marker)).value.bytes)
  );
  const [, kind, id] = marker.value.split('\0');
  const ack = ['authority-isolation-ack', kind, id, isolationGeneration, ownerId, leaseGeneration];
  return (await provider.read({ value: ack.join('\0') })).kind === 'found';
}

test('isolation keeps the row while an old callback runs and removes it after the callback ends', async (t) => {
  const { provider, runtime, key, row, marker, damage, renew } = await isolationFixture(t);
  const ended = deferred();
  runtime.trackExecution(
    {},
    () => true,
    () => ended.promise,
    undefined,
    key
  );
  await damage(Buffer.from('{'));
  for (const at of [500, 1250, 2000, 2750]) {
    await renew(at);
    assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), false);
    assert.equal((await provider.read(row)).kind, 'found');
  }
  ended.resolve();
  await ended.promise;
  await renew(3000);
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), true);
  // The scan at 2750 saw the unacknowledged lease ending at 3750; release waits until 3750 + 750.
  await renew(3750);
  await renew(4500);
  await renew(5000);
  assert.equal((await provider.read(row)).kind, 'missing');
  assert.equal((await provider.read(marker)).kind, 'missing');
});

for (const failure of ['throw', 'reject']) {
  test('isolation retries a failed cleanup in the next renewal, failure=' + failure, async (t) => {
    const { provider, runtime, key, marker, damage, renew } = await isolationFixture(t);
    let attempts = 0;
    runtime.trackExecution(
      {},
      () => attempts === 0,
      () => {
        if (++attempts > 1) return Promise.resolve();
        const error = new Error('Cleanup failed');
        if (failure === 'throw') throw error;
        return Promise.reject(error);
      },
      undefined,
      key
    );
    await damage(Buffer.from('{'));
    await renew(250);
    assert.equal(attempts, 1);
    assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), false);
    await renew(500);
    assert.equal(attempts, 2);
    await renew(750);
    assert.equal(attempts, 2);
    assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), true);
  });
}

test('isolation repeats only the failed cleanup step of an Actor', async (t) => {
  const { provider, repository, runtime, marker, damage, renew } = await isolationFixture(t);
  const lifecycle = new internal.ZLinkLocationLifecycle(
    runtime,
    repository,
    'mesh',
    repository,
    repository
  );
  t.after(() => lifecycle.dispose());
  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  const steps = [];
  const failure = new Error('Session unbind failed');
  const reported = [];
  const actors = new internal.DefaultZLinkActorManager(
    {
      actorFactories: new Map([['Player', { create: (context) => new Player(context) }]]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => 'node',
      nativeActorNode: {
        actorLookup: () => undefined,
        createActor: (actorId) => ({ nodeRid: 'node', actorId, generation: 7n }),
        status: () => ({ routingId: 'node', lifecycleGeneration: 1n }),
        async destroyActor() {}
      },
      locationLifecycle: lifecycle,
      discardActorActivation: () => steps.push('discard'),
      async actorDestroyedCleanup() {
        steps.push('cleanup');
        if (steps.length === 2) throw failure;
      }
    },
    {
      runDetached(_name, task) {
        void Promise.resolve()
          .then(task)
          .catch((error) => reported.push(...error.errors));
      }
    }
  );
  const actor = await actors.getOrCreateActor('damaged', 'Player');
  await damage(Buffer.from('{'));
  await renew(250);
  assert.equal(runtime.executionDecision(actor), 'lost');
  assert.deepEqual(steps, ['discard', 'cleanup']);
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), false);
  await renew(500);
  assert.deepEqual(steps, ['discard', 'cleanup', 'cleanup']);
  assert.deepEqual(reported, [failure]);
  await renew(750);
  assert.deepEqual(steps, ['discard', 'cleanup', 'cleanup']);
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), true);
});

test('isolation resumes the failed cleanup of a Spot', async (t) => {
  const { provider, repository, runtime, marker, damage, renew } = await isolationFixture(t, 'spot');
  const lifecycle = new internal.ZLinkLocationLifecycle(
    runtime,
    repository,
    'mesh',
    repository,
    repository
  );
  t.after(() => lifecycle.dispose());
  class Room {}
  const tasks = [];
  let attempts = 0;
  const spots = new internal.DefaultZLinkSpotManager({
    spotFactories: [Room],
    locationLifecycle: lifecycle,
    nodeRid: 'node',
    nodeRidProvider: () => 'node',
    nodeGenerationProvider: () => 1n,
    createNativeSpot: (_mesh, spotId) => ({
      routingId: spotId,
      lifecycleGeneration: 1n,
      async dispose() {
        if (++attempts === 1) throw new Error('Native Spot cleanup failed');
      }
    }),
    createTopicMessage: () => ({}),
    detachedTaskRunner: {
      runDetached(_name, task) {
        tasks.push(Promise.resolve().then(task));
      }
    }
  });
  await spots.getOrCreate('mesh', Room, 'damaged');
  await damage(Buffer.from('{'));
  await renew(250);
  await Promise.allSettled(tasks);
  assert.equal(attempts, 1);
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), false);
  await renew(500);
  await Promise.allSettled(tasks);
  assert.equal(attempts, 2);
  await renew(750);
  assert.equal(attempts, 2);
  assert.equal(await acknowledged(provider, marker, runtime.currentOwnerToken), true);
});

for (const lostReply of [false, true]) {
  test('isolation lets a new claim proceed while a callback of the old lease runs, lost reply=' + lostReply, async (t) => {
    const { provider, runtime, key, marker, damage, renew, advance } = await isolationFixture(t);
    const ended = deferred();
    runtime.trackExecution(
      {},
      () => true,
      () => ended.promise,
      undefined,
      key
    );
    await damage(Buffer.from('{'));
    await renew(250);
    const before = runtime.currentOwnerToken;
    const write = provider.write.bind(provider);
    let claims = 0;
    t.mock.method(provider, 'write', async (batch, signal) => {
      const result = await write(batch, signal);
      if (batch.mutations.some((m) => m.key.value === 'zlink:v11:owner-counter')) {
        claims++;
        if (lostReply) throw new Error('Lost claim reply');
      }
      return result;
    });
    advance(1251);
    assert.equal(await runtime.renewOwnerLeaseOnce(), true);
    assert.equal(claims, 1);
    const claimed = runtime.currentOwnerToken;
    assert.ok(claimed.leaseGeneration > before.leaseGeneration);
    assert.equal(await acknowledged(provider, marker, claimed), false);
    ended.resolve();
    await ended.promise;
    assert.equal(await runtime.renewOwnerLeaseOnce(), true);
    assert.equal(await acknowledged(provider, marker, claimed), true);
  });
}

test('isolation waits for the release delay after an observed lease without an acknowledgment ends', async (t) => {
  const { provider, repository, runtime, key, row, damage, renew, advance } =
    await isolationFixture(t);
  runtime.trackExecution(
    {},
    () => true,
    () => new Promise(() => {}),
    undefined,
    key
  );
  await damage(Buffer.from('{'));
  let now = 0;
  const observer = new internal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(now),
    undefined,
    () => now,
    100,
    undefined,
    300
  );
  const host = { close: () => new Set(), releaseWaitMs: 1250 };
  const { token } = await repository.claimOwnerLease('observer', 10000, undefined, host);
  const observe = async (at) => {
    now = at;
    advance(at);
    assert.equal((await observer.renewOwnerLease(token, 10000, undefined, host)).kind, 'renewed');
    await observer[inspectRuntime]().isolationRelease;
    return (await provider.read(row)).kind;
  };
  await renew(500);
  await renew(1250);
  assert.equal(await observe(1300), 'found');
  // The scan at 1300 saw the unacknowledged lease ending at 2250; release waits until 2250 + 300 = 2550.
  assert.equal(await observe(2300), 'found');
  assert.equal(await observe(2549), 'found');
  assert.equal(await observe(2550), 'missing');
});

for (const committed of [false, true]) {
  test(
    'isolation preserves DataLost after ' + (committed ? 'lost reply' : 'lost request'),
    async (t) => {
      const { provider, repository, key, row, marker } = await isolationFixture(t);
      await provider.write({
        conditions: [],
        mutations: [{ kind: 'put', key: row, bytes: Buffer.from('{') }]
      });
      const write = provider.write.bind(provider);
      const writes = t.mock.method(provider, 'write', async (batch, signal) => {
        if (committed) await write(batch, signal);
        throw new Error('Store did not reply');
      });
      const read = () =>
        assert.rejects(repository.readAuthority(key), {
          kind: framework.ZLinkFrameworkErrorKind.DataLost
        });
      await read();
      writes.mock.restore();
      const observed = await provider.read(marker);
      assert.equal(observed.kind, committed ? 'found' : 'missing');
      await read();
      const confirmed = await provider.read(marker);
      assert.equal(confirmed.kind, 'found');
      if (committed) assert.deepEqual(confirmed.value.version, observed.value.version);
    }
  );
}

test('isolation does not convert provider read failure into DataLost', async (t) => {
  const { provider, repository, key, row, marker } = await isolationFixture(t);
  const read = provider.read.bind(provider);
  t.mock.method(provider, 'read', (target, signal) => {
    if (target.value === row.value) throw new Error('Store cannot read this record');
    return read(target, signal);
  });
  await assert.rejects(repository.readAuthority(key), {
    kind: framework.ZLinkFrameworkErrorKind.Unavailable
  });
  assert.equal((await read(marker)).kind, 'missing');
});

test('isolation uses a newer raw version when another write wins before the marker', async (t) => {
  const { provider, repository, key, row, marker } = await isolationFixture(t);
  const write = provider.write.bind(provider);
  await write({ conditions: [], mutations: [{ kind: 'put', key: row, bytes: Buffer.from('{') }] });
  let newer;
  t.mock.method(provider, 'write', async (batch, signal) => {
    if (newer === undefined && batch.mutations.some((m) => m.key.value === marker.value)) {
      newer = await write({
        conditions: [],
        mutations: [{ kind: 'put', key: row, bytes: Buffer.from('[') }]
      });
    }
    return write(batch, signal);
  });
  await assert.rejects(repository.readAuthority(key), {
    kind: framework.ZLinkFrameworkErrorKind.DataLost
  });
  const stored = JSON.parse(Buffer.from((await provider.read(marker)).value.bytes));
  assert.equal(stored.brokenRawVersion, newer.putVersions[0].version.value);
  assert.deepEqual((await provider.read(row)).value.version, newer.putVersions[0].version);
});

for (const committed of [false, true]) {
  test(
    'isolation checks an indeterminate deletion without replaying old mutations, applied=' +
      committed,
    async (t) => {
      const { provider, row, marker, damage, renew } = await isolationFixture(t);
      await damage(Buffer.from('{'));
      await renew(500);
      const write = provider.write.bind(provider);
      let submitted = 0;
      t.mock.method(provider, 'write', async (batch, signal) => {
        if (batch.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value)) {
          submitted++;
          if (submitted === 1) {
            if (committed) {
              await write(batch, signal);
              await write({
                conditions: [],
                mutations: [{ kind: 'put', key: row, bytes: Buffer.from('replacement') }]
              });
            }
            throw new Error('Lost delete result');
          }
        }
        return write(batch, signal);
      });
      await renew(1250);
      assert.equal(submitted, 1);
      assert.equal((await provider.read(marker)).kind, committed ? 'missing' : 'found');
      await renew(1500);
      if (committed) {
        assert.equal(submitted, 1);
        assert.equal(Buffer.from((await provider.read(row)).value.bytes).toString(), 'replacement');
      } else {
        assert.equal(submitted, 2);
        assert.equal((await provider.read(row)).kind, 'missing');
      }
    }
  );
}

test('isolation retains all rows when a new lease races the final batch', async (t) => {
  const { provider, storeNow, row, marker, damage, renew } = await isolationFixture(t);
  await damage(Buffer.from('{'));
  await renew(500);
  const contender = runtimeFor(
    new internal.ZLinkLocationStoreRepository(provider, storeNow),
    { ownerId: 'competitor' }
  );
  const write = provider.write.bind(provider);
  let attempted = false;
  t.mock.method(provider, 'write', async (batch, signal) => {
    if (
      !attempted &&
      batch.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value)
    ) {
      attempted = true;
      await contender.start(rid('competitor'));
      t.after(() => contender.stop());
    }
    return write(batch, signal);
  });
  await renew(1250);
  assert.ok(attempted);
  assert.equal((await provider.read(marker)).kind, 'found');
  assert.equal((await provider.read(row)).kind, 'found');
  await renew(1500);
  assert.equal((await provider.read(row)).kind, 'missing');
  assert.equal((await provider.read(marker)).kind, 'missing');
});

test('isolation requires both absent generation counters before deleting unreadable JSON', async (t) => {
  const { provider, repository, key, row, marker, counters, damage, renew } =
    await isolationFixture(t);
  await damage(Buffer.from('{'));
  const original = await provider.read(row);
  const writes = t.mock.method(provider, 'write');
  await renew(500);
  await renew(1249);
  assert.deepEqual((await provider.read(row)).value.version, original.value.version);
  await renew(1250);
  assert.equal((await repository.readAuthority(key)).kind, 'missing');
  assert.equal((await provider.read(marker)).kind, 'missing');
  const deletion = writes.mock.calls
    .map((call) => call.arguments[0])
    .find((request) =>
      request.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value)
    );
  for (const counter of counters) {
    assert.ok(
      deletion.conditions.some((c) => c.kind === 'missing' && c.key.value === counter.value)
    );
  }
  for (const guarded of [row, marker]) {
    assert.ok(
      deletion.conditions.some((c) => c.kind === 'version' && c.key.value === guarded.value)
    );
    assert.ok(deletion.mutations.some((m) => m.kind === 'delete' && m.key.value === guarded.value));
  }
  assert.ok(
    deletion.mutations.some(
      (m) => m.kind === 'delete' && m.key.value.startsWith('authority-isolation-ack\0')
    )
  );
  const revision = await provider.read({ value: 'authority-isolation-revision' });
  assert.equal(JSON.parse(Buffer.from(revision.value.bytes)).revision, '2');
});

for (const changed of ['object counter', 'authority owner counter', 'raw version']) {
  test('isolation preserves unreadable JSON after a change to ' + changed, async (t) => {
    const { provider, row, marker, counters, damage, renew } = await isolationFixture(t);
    await damage(Buffer.from('{'));
    await renew(500);
    const key = changed === 'raw version' ? row : counters[changed === 'object counter' ? 0 : 1];
    await provider.write({
      conditions: [],
      mutations: [{ kind: 'put', key, bytes: Buffer.from('2') }]
    });
    const original = await provider.read(row);
    await renew(1250);
    assert.deepEqual((await provider.read(row)).value.version, original.value.version);
    assert.equal((await provider.read(marker)).kind, 'found');
  });
}

test('isolation requires every live owner to acknowledge the same generation', async (t) => {
  const { provider, repository, row, marker, damage, renew } = await isolationFixture(t);
  const previouslyLive = await repository.claimOwnerLease('another', 3000);
  assert.equal(previouslyLive.kind, 'claimed');
  await damage(Buffer.from('{'));
  await renew(500);
  await renew(1250);
  assert.equal((await provider.read(row)).kind, 'found');
  assert.equal((await provider.read(marker)).kind, 'found');
  const host = { close: () => new Set(), releaseWaitMs: ISOLATION_RELEASE_WAIT_MS };
  assert.equal(
    (await repository.renewOwnerLease(previouslyLive.token, 3000, undefined, host)).kind,
    'renewed'
  );
  const { isolationGeneration } = JSON.parse(
    Buffer.from((await provider.read(marker)).value.bytes)
  );
  const ack = {
    value: [
      'authority-isolation-ack',
      'actor',
      'damaged',
      isolationGeneration,
      previouslyLive.token.ownerId,
      previouslyLive.token.leaseGeneration
    ].join('\0')
  };
  const record = JSON.parse(Buffer.from((await provider.read(ack)).value.bytes));
  const replace = (bytes) =>
    provider.write({ conditions: [], mutations: [{ kind: 'put', key: ack, bytes }] });
  await replace(Buffer.from(JSON.stringify({ ...record, brokenRawVersion: 'another-version' })));
  // The first scan at 500 saw the other lease end at 3000 without an acknowledgment.
  for (const at of [2000, 2900, 3000 + ISOLATION_RELEASE_WAIT_MS]) await renew(at);
  assert.equal((await provider.read(row)).kind, 'found');
  // A provider may preserve JSON escaped characters from another runtime.
  await replace(Buffer.from(JSON.stringify(record).replace('another', '\\u0061nother')));
  // The scan at 3750 still saw the other lease, which then ended at 4250, without one.
  await renew(4250 - 1);
  assert.equal(
    (await repository.renewOwnerLease(previouslyLive.token, 3000, undefined, host)).kind,
    'renewed'
  );
  await renew(4250 + ISOLATION_RELEASE_WAIT_MS - 1);
  assert.equal((await provider.read(row)).kind, 'found');
  await renew(4250 + ISOLATION_RELEASE_WAIT_MS);
  assert.equal((await provider.read(row)).kind, 'missing');
});

for (const observed of [false, true]) {
  test(
    'isolation checks unacknowledged tokens observed by the holder scan, observed=' + observed,
    async (t) => {
      const { provider, repository, row, marker, damage, renew } = await isolationFixture(t);
      const descriptor = await ownedPlacementDescriptor(
        repository,
        'earlier',
        'earlier',
        observed ? 1450 : 400
      );
      await repository.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim);
      const owner = { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration };
      const request = authorityReserveRequest('damaged', descriptor, owner);
      assert.equal((await repository.reserve(request)).kind, 'reserved');
      const record = JSON.parse(Buffer.from((await provider.read(row)).value.bytes));
      record.payload = Buffer.from('broken').toString('base64');
      await damage(Buffer.from(JSON.stringify(record)));
      await renew(500);
      await renew(1250);
      if (!observed) {
        assert.equal((await provider.read(row)).kind, 'missing');
        return;
      }
      assert.equal((await provider.read(marker)).kind, 'found');
      // The wait starts when the last unconfirmed lease of the first scan ends.
      const endedMs = 1450 + ISOLATION_RELEASE_WAIT_MS;
      await renew(1800);
      await renew(endedMs - 1);
      assert.equal((await provider.read(marker)).kind, 'found');
      const ownerCounter = { value: 'zlink:v11:owner-counter' };
      const claims = await provider.read(ownerCounter);
      const writes = t.mock.method(provider, 'write');
      await renew(endedMs);
      assert.equal((await provider.read(row)).kind, 'missing');
      const deletion = writes.mock.calls
        .map((call) => call.arguments[0])
        .find((request) =>
          request.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value)
        );
      // A lease claimed after the scan would not have confirmed.
      assert.ok(
        deletion.conditions.some(
          (c) =>
            c.kind === 'version' &&
            c.key.value === ownerCounter.value &&
            c.expected.value === claims.value.version.value
        )
      );
    }
  );
}

for (const scenario of ['empty', 'member', 'missing Spot type']) {
  test(
    'isolation checks User Spot membership and allocation before returning active capacity, ' +
      scenario,
    async (t) => {
      const { provider, repository, runtime, row, marker, damage, renew } = await isolationFixture(
        t,
        'spot'
      );
      const target = {
        owner: runtime.currentOwnerToken,
        meshName: 'play',
        nodeRid: 'isolating',
        nodeLifecycleGeneration: 1n
      };
      const descriptor = aggregateDescriptor(target, 1);
      descriptor.objectCapabilities.push(
        ...placementDescriptor('isolating', 'Player', 1, 0, 0).objectCapabilities
      );
      descriptor.populationCapacity.actors.limit = 1;
      await repository.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim);
      const ready = await createReadyUserSpot(repository, 'damaged', target);
      if (scenario === 'member') {
        await createReadyActor(
          repository,
          'guest',
          'Player',
          target,
          encodeActorAuthorityPayload({
            state: 'ready',
            stableType: 'Player',
            actorId: 'guest',
            currentSpotKind: framework.ZLinkSpotKind.User,
            currentSpotId: 'damaged',
            currentSpotGeneration: ready.objectGeneration,
            ownerId: target.owner.ownerId,
            ownerLeaseGeneration: target.owner.leaseGeneration,
            meshName: target.meshName,
            nodeRid: target.nodeRid,
            nodeGeneration: target.nodeLifecycleGeneration
          })
        );
      }
      const record = JSON.parse(Buffer.from((await provider.read(row)).value.bytes));
      if (scenario === 'missing Spot type') record.allocation.capacity.spotType = null;
      record.payload = Buffer.from('broken ZLAU').toString('base64');
      await damage(Buffer.from(JSON.stringify(record)));
      const before = await provider.read(row);
      await renew(500);
      await renew(1250);
      if (scenario !== 'empty') {
        assert.equal((await provider.read(marker)).kind, 'found');
        assert.deepEqual((await provider.read(row)).value.version, before.value.version);
      } else {
        assert.equal((await provider.read(marker)).kind, 'missing');
        assert.equal((await provider.read(row)).kind, 'missing');
        const next = await createReadyUserSpot(repository, 'damaged', target);
        assert.ok(next.objectGeneration > ready.objectGeneration);
      }
    }
  );
}

async function isolatedReservation(t, { id = 'damaged', actorLimit = 1, kind = 'actor' } = {}) {
  const fixture = await isolationFixture(t, kind);
  const { provider, repository, runtime } = fixture;
  const owner = runtime.currentOwnerToken;
  runtime.confirmOwnerPublication(owner);
  const target = { owner, meshName: 'play', nodeRid: 'isolating', nodeLifecycleGeneration: 1n };
  const descriptor =
    kind === 'actor'
      ? { ...placementDescriptor('isolating', 'Player', 1, 0, 0), ...owner }
      : aggregateDescriptor(target, 1);
  descriptor.populationCapacity.actors.limit = actorLimit;
  await repository.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  const request =
    kind === 'actor'
      ? authorityReserveRequest(id, descriptor, owner)
      : userSpotReserveRequest(id, target);
  const writes = t.mock.method(provider, 'write');
  const reserved = await repository.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  const batch = writes.mock.calls.at(-1).arguments[0];
  writes.mock.restore();
  const source = { value: 'authority\0' + kind + '\0' + id };
  const record = JSON.parse(Buffer.from((await provider.read(source)).value.bytes));
  record.payload = Buffer.from('invalid ZLAU').toString('base64');
  const capacityKey = batch.mutations.find((m) => m.kind === 'add').key;
  const descriptorKey = batch.conditions.find((c) => c.key?.value.startsWith('mesh-node\0')).key;
  const creationKey = { value: 'creation-request\0' + reserved.reservationId };
  return { ...fixture, request, reserved, record, capacityKey, creationKey, descriptorKey };
}

for (const kind of ['actor', 'spot']) {
  for (const change of [
    'unknown reference',
    'missing reference',
    'missing request',
    'length',
    'hash'
  ]) {
    test(
      'isolation checks the ' + kind + ' creation request by reservation ID, ' + change,
      async (t) => {
        const { provider, row, marker, record, capacityKey, creationKey, damage, renew } =
          await isolatedReservation(t, { kind });
        const pending = record.pendingCreation;
        if (change === 'unknown reference') pending.requestContentReference = 'unknown';
        if (change === 'missing reference') delete pending.requestContentReference;
        if (change === 'length') pending.requestEncodedSize++;
        if (change === 'hash') pending.requestSha256 = '00'.repeat(32);
        if (change === 'missing request')
          await provider.write({
            conditions: [],
            mutations: [{ kind: 'delete', key: creationKey }]
          });
        const request = await provider.read(creationKey);
        const capacity = await provider.read(capacityKey);
        await damage(Buffer.from(JSON.stringify(record)));
        await renew(500);
        const writes = t.mock.method(provider, 'write');
        await renew(1250);
        if (change === 'length' || change === 'hash') {
          assert.equal((await provider.read(marker)).kind, 'found');
          assert.equal((await provider.read(row)).kind, 'found');
          assert.deepEqual(
            (await provider.read(capacityKey)).value.version,
            capacity.value.version
          );
          assert.deepEqual((await provider.read(creationKey)).value.version, request.value.version);
          return;
        }
        for (const key of [row, marker, creationKey])
          assert.equal((await provider.read(key)).kind, 'missing');
        const release = writes.mock.calls
          .map((call) => call.arguments[0])
          .find((batch) =>
            batch.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value)
          );
        const expected =
          request.kind === 'missing'
            ? { kind: 'missing', key: creationKey }
            : { kind: 'version', key: creationKey, expected: request.value.version };
        assert.deepEqual(
          release.conditions.find((c) => c.key.value === creationKey.value),
          expected
        );
      }
    );
  }
}

test('isolation never debits another Actor when both generation counters are missing', async (t) => {
  const { provider, row, marker, counters, record, capacityKey, creationKey, damage, renew } =
    await isolatedReservation(t, { id: 'other' });
  const capacity = await provider.read(capacityKey);
  const creation = await provider.read(creationKey);
  await damage(Buffer.from(JSON.stringify(record)));
  await renew(500);
  await renew(1250);
  for (const key of [row, marker, ...counters])
    assert.equal((await provider.read(key)).kind, 'missing');
  assert.deepEqual((await provider.read(capacityKey)).value.version, capacity.value.version);
  assert.deepEqual((await provider.read(creationKey)).value.version, creation.value.version);
});

for (const invalid of [
  'missing object',
  'missing owner',
  'unissued object',
  'unissued owner',
  'invalid capacity'
]) {
  test('isolation retains an inconsistent reservation with ' + invalid, async (t) => {
    const { provider, row, marker, counters, record, capacityKey, creationKey, damage, renew } =
      await isolatedReservation(t);
    if (invalid === 'invalid capacity') {
      record.allocation.capacity.actors = 0;
    } else {
      const object = invalid.endsWith('object');
      const key = counters[object ? 0 : 1];
      const issued = object ? record.objectGeneration : record.authorityOwnerGeneration;
      const mutation = invalid.startsWith('missing')
        ? { kind: 'delete', key }
        : { kind: 'put', key, bytes: Buffer.from(issued) };
      assert.equal(
        (await provider.write({ conditions: [], mutations: [mutation] })).kind,
        'applied'
      );
    }
    await damage(Buffer.from(JSON.stringify(record)));
    const rows = [row, marker, capacityKey, creationKey];
    const versions = await Promise.all(
      rows.map(async (key) => (await provider.read(key)).value.version)
    );
    await renew(500);
    await renew(1250);
    for (const [index, key] of rows.entries()) {
      const retained = await provider.read(key);
      assert.equal(retained.kind, 'found');
      assert.deepEqual(retained.value.version, versions[index]);
    }
  });
}

test('isolation writes the shared Store key and canonical value vectors', async (t) => {
  const fixture = JSON.parse(fs.readFileSync(goldenPath('store-record-v1.json'), 'utf8'));
  const values = fixture.valueVectors.genericOpaqueRecord;
  const vector = (name) => values.find((entry) => entry.name === 'authorityIsolation' + name);
  const marker = vector('Marker-confirmed').decoded;
  const owner = vector('Ack').decoded;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(
    () => new Date(marker.isolatedAtStoreMs)
  );
  const repository = new internal.ZLinkLocationStoreRepository(provider);
  const key = authorityKeys.encodeAuthorityKey(marker.kind, marker.id);
  const put = (value, bytes) => ({ kind: 'put', key: { value }, bytes: Buffer.from(bytes) });
  // Advance the in-memory provider's opaque version to the fixture's brokenRawVersion.
  const mutations = Array.from({ length: Number(marker.brokenRawVersion) - 3 }, (_, i) =>
    put('padding-' + i, '')
  );
  mutations.push(
    put('zlink:v11:owner-counter', owner.leaseGeneration),
    put('authority-isolation-revision', JSON.stringify({
      recordVersion: 1, revision: String(BigInt(vector('Revision').decoded.revision) - 1n)
    })),
    put(['authority', marker.kind, marker.id].join('\0'), '{')
  );
  await provider.write({ conditions: [], mutations });
  const writes = t.mock.method(provider, 'write');
  const random = t.mock.method(crypto, 'randomBytes', () => Buffer.from(marker.isolationGeneration, 'hex'));
  await assert.rejects(repository.readAuthority(key), { kind: framework.ZLinkFrameworkErrorKind.DataLost });
  random.mock.restore();
  const claim = await repository.claimOwnerLease(owner.ownerId, 1000, undefined, {
    close: () => new Set(),
    releaseWaitMs: 1250
  });
  assert.equal(claim.kind, 'claimed');
  function check(batch, record, name) {
    const { preimageHex } = fixture.keyDerivation.find((entry) => entry.record === record);
    const mutation = writes.mock.calls[batch].arguments[0].mutations.find(
      (entry) => Buffer.from(entry.key.value).toString('hex') === preimageHex
    );
    assert.ok(mutation, name);
    assert.equal(Buffer.from(mutation.bytes).toString('hex'), vector(name).jsonBytesHex);
  }
  check(0, 'authority-isolation-revision', 'Revision');
  check(0, 'authority-isolation', 'Marker-pending');
  check(1, 'authority-isolation', 'Marker-confirmed');
  // The claim writes the Store ID first.
  check(3, 'authority-isolation-ack', 'Ack');
});

const { ZLINK_PROVIDER_MAX_WRITE_KEYS: writeLimit } =
  require('../../packages/framework/dist/contracts/Locations/Stores');

async function seedIsolations(provider, count) {
  const revision = { value: 'authority-isolation-revision' };
  const markers = Array.from({ length: count }, (_, i) => ({
    kind: 'put',
    key: { value: 'authority-isolation\0actor\0' + i },
    bytes: Buffer.from(JSON.stringify({
      recordVersion: 1, kind: 'actor', id: String(i),
      isolationGeneration: (i + 1).toString(16).padStart(32, '0'),
      brokenRawVersion: '17', isolatedAtStoreMs: 0
    }))
  }));
  for (let i = 0; i < count; i += writeLimit - 1) {
    const mutations = markers.slice(i, i + writeLimit - 1);
    mutations.push({
      kind: 'put', key: revision,
      bytes: Buffer.from(JSON.stringify({ recordVersion: 1, revision: String(i + 1) }))
    });
    await provider.write({ conditions: [], mutations });
  }
  return (await provider.read(revision)).value.version;
}

for (const count of [writeLimit - 3, writeLimit - 2, writeLimit - 1, writeLimit, writeLimit + 1]) {
  test('isolation renew fences every batch and reuses acknowledgments for ' + count + ' markers', async (t) => {
    const { provider, renew } = await isolationFixture(t);
    const revision = await seedIsolations(provider, count);
    const writes = t.mock.method(provider, 'write');
    await renew(250);
    const batches = writes.mock.calls.map((call) => call.arguments[0]);
    let acknowledgments = 0;
    for (const batch of batches) {
      assert.ok(batch.conditions.some((c) => c.key.value === 'authority-isolation-revision' &&
        c.kind === 'version' && c.expected.value === revision.value));
      acknowledgments += batch.mutations.filter((m) => m.key.value.startsWith('authority-isolation-ack\0')).length;
    }
    assert.equal(acknowledgments, count);
    assert.equal(batches.length === 1, count + 2 <= writeLimit);
    assert.ok(batches.at(-1).mutations.some((m) => m.key.value.startsWith('owner-lease\0')));
    if (batches.length > 1) assert.equal(batches.at(-1).mutations.length, 1);
    writes.mock.resetCalls();
    await renew(500);
    assert.equal(writes.mock.callCount(), 1);
    assert.equal(writes.mock.calls[0].arguments[0].mutations.length, 1);
  });
}

test('isolation cleanup logs an oversized batch and retries on the next heartbeat', async (t) => {
  const { provider, runtime, row, marker, record, damage, renew } = await isolatedReservation(t);
  await damage(Buffer.from(JSON.stringify(record)));
  const markerRecord = JSON.parse(Buffer.from((await provider.read(marker)).value.bytes));
  const owner = runtime.currentOwnerToken;
  runtime.confirmOwnerPublication(owner);
  const acknowledgments = Array.from({ length: writeLimit }, (_, index) => {
    const ownerId = index === 0 ? owner.ownerId : `stale-${index}`;
    const leaseGeneration = index === 0 ? owner.leaseGeneration : BigInt(100000 + index);
    return {
      kind: 'put',
      key: {
        value: [
          'authority-isolation-ack',
          'actor',
          'damaged',
          markerRecord.isolationGeneration,
          ownerId,
          leaseGeneration.toString()
        ].join('\0')
      },
      bytes: Buffer.from(JSON.stringify({
        recordVersion: 1,
        isolationGeneration: markerRecord.isolationGeneration,
        brokenRawVersion: markerRecord.brokenRawVersion,
        ownerId,
        leaseGeneration: leaseGeneration.toString()
      }))
    };
  });
  await provider.write({ conditions: [], mutations: acknowledgments });
  const { messageFlowDelivery } =
    require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
  const diagnostics = t.mock.method(messageFlowDelivery(), 'submit', () => {});
  await renew(500);
  await renew(1250);
  for (const key of [row, marker]) assert.equal((await provider.read(key)).kind, 'found');
  const limit = diagnostics.mock.calls.map((call) => call.arguments[1])
    .find((entry) => entry.marker === 'authority_isolation_release_batch_limit');
  assert.equal(limit.level, 'error');
  assert.deepEqual(limit.detail.authorities, [
    { objectKind: 'actor', objectId: 'damaged', storeKey: marker.value }
  ]);
  await provider.write({ conditions: [], mutations: acknowledgments.map(({ key }) => ({ kind: 'delete', key })) });
  await renew(1500);
  assert.equal((await provider.read(row)).kind, 'missing');
  assert.equal((await provider.read(marker)).kind, 'missing');
});

test('isolation never extends the lease after a partial acknowledgment write', async (t) => {
  const { provider, runtime, advance } = await isolationFixture(t);
  await seedIsolations(provider, writeLimit + 1);
  const lease = { value: 'owner-lease\0isolating' };
  const before = await provider.read(lease);
  const write = provider.write.bind(provider);
  let calls = 0;
  t.mock.method(provider, 'write', (request, signal) => {
    if (++calls === 2) throw new Error('Second batch unavailable');
    return write(request, signal);
  });
  advance(250);
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.equal(calls, 2);
  const after = await provider.read(lease);
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.expiresAt, before.value.expiresAt);
});

test('isolation rescans after the revision changes during split acknowledgment writes', async (t) => {
  const { provider, runtime, advance } = await isolationFixture(t);
  await seedIsolations(provider, writeLimit + 1);
  const revisionKey = { value: 'authority-isolation-revision' };
  const newMarkerKey = { value: 'authority-isolation\0actor\0added-during-split' };
  const write = provider.write.bind(provider);
  const requests = [];
  const firstBatchAcknowledgments = new Map();
  let acknowledgmentBatches = 0;
  let leaseAtConflict;
  t.mock.method(provider, 'write', async (request, signal) => {
    const hasAcknowledgment = request.mutations.some((mutation) =>
      mutation.key.value.startsWith('authority-isolation-ack\0')
    );
    if (hasAcknowledgment && ++acknowledgmentBatches === 2) {
      const current = await provider.read(revisionKey);
      const currentRecord = JSON.parse(Buffer.from(current.value.bytes).toString('utf8'));
      await write({
        conditions: [
          {
            kind: 'version',
            key: revisionKey,
            expected: current.value.version
          }
        ],
        mutations: [
          {
            kind: 'put',
            key: revisionKey,
            bytes: Buffer.from(
              JSON.stringify({
                recordVersion: 1,
                revision: String(BigInt(currentRecord.revision) + 1n)
              })
            )
          },
          {
            kind: 'put',
            key: newMarkerKey,
            bytes: Buffer.from(JSON.stringify({
              recordVersion: 1,
              kind: 'actor',
              id: 'added-during-split',
              isolationGeneration: 'ffeeddccbbaa99887766554433221100',
              brokenRawVersion: '17',
              isolatedAtStoreMs: 0
            }))
          }
        ]
      });
    }
    const result = await write(request, signal);
    if (hasAcknowledgment) {
      if (result.kind === 'applied' && acknowledgmentBatches === 1) {
        for (const mutation of request.mutations) {
          if (!mutation.key.value.startsWith('authority-isolation-ack\0')) continue;
          firstBatchAcknowledgments.set(
            mutation.key.value,
            (await provider.read(mutation.key)).value.version.value
          );
        }
      }
      if (acknowledgmentBatches === 2 && result.kind === 'conflict')
        leaseAtConflict = await provider.read({ value: 'owner-lease\0isolating' });
      requests.push({ request, result, batch: acknowledgmentBatches });
    }
    return result;
  });
  const leaseBefore = await provider.read({ value: 'owner-lease\0isolating' });
  advance(250);
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.equal(acknowledgmentBatches, 3);
  assert.equal(requests[0].result.kind, 'applied');
  assert.equal(requests[1].result.kind, 'conflict');
  assert.deepEqual(leaseAtConflict.value.version, leaseBefore.value.version);
  assert.equal((await provider.read(newMarkerKey)).kind, 'found');
  const revision = await provider.read(revisionKey);
  const acknowledgments = [];
  let cursor;
  do {
    const page = await provider.scan({
      prefix: 'authority-isolation-ack\0',
      cursor,
      limit: 1000
    });
    assert.equal(page.kind, 'page');
    acknowledgments.push(...page.value.items);
    cursor = page.value.nextCursor;
  } while (cursor !== undefined);
  assert.equal(acknowledgments.length, writeLimit + 2);
  for (const [key, version] of firstBatchAcknowledgments)
    assert.equal((await provider.read({ value: key })).value.version.value, version);
  assert.ok(
    requests[2].request.conditions.some(
      (condition) =>
        condition.key.value === revisionKey.value &&
        condition.kind === 'version' &&
        condition.expected.value === revision.value.version.value
    )
  );
});

test('isolation releases a ZLAU record with only its checksum damaged', async (t) => {
  const { provider, row, marker, damage, renew } = await isolatedReservation(t);
  const record = JSON.parse(Buffer.from((await provider.read(row)).value.bytes));
  const payload = Buffer.from(record.payload, 'base64');
  assert.equal(payload.subarray(0, 4).toString(), 'ZLAU');
  payload[payload.length - 1] ^= 1;
  record.payload = payload.toString('base64');
  await damage(Buffer.from(JSON.stringify(record)));
  await renew(500);
  await renew(1250);
  for (const key of [row, marker]) assert.equal((await provider.read(key)).kind, 'missing');
});

test('isolation skips a malformed timestamp and continues with other markers', async (t) => {
  const { provider, repository, marker, row, damage, renew } = await isolationFixture(t);
  await damage(Buffer.from('{'));
  const otherKey = authorityKeys.encodeAuthorityKey('actor', 'other-damaged');
  const otherRow = { value: 'authority\0actor\0other-damaged' };
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: otherRow, bytes: Buffer.from('{') }]
  });
  await assert.rejects(repository.readAuthority(otherKey), {
    kind: framework.ZLinkFrameworkErrorKind.DataLost
  });
  const otherMarker = { value: 'authority-isolation\0actor\0other-damaged' };
  const original = JSON.parse(Buffer.from((await provider.read(marker)).value.bytes));
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: marker,
      bytes: Buffer.from(JSON.stringify({ ...original, isolatedAtStoreMs: '0' })) }]
  });
  const { messageFlowDelivery } =
    require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
  const diagnostics = t.mock.method(messageFlowDelivery(), 'submit', () => {});
  await renew(500);
  await renew(1250);
  for (const key of [row, marker]) assert.equal((await provider.read(key)).kind, 'found');
  assert.equal((await provider.read(otherRow)).kind, 'missing');
  assert.equal((await provider.read(otherMarker)).kind, 'missing');
  const invalid = diagnostics.mock.calls.map((call) => call.arguments[1])
    .find((entry) => entry.marker === 'authority_isolation_timestamp_invalid');
  assert.equal(invalid.level, 'error');
  assert.deepEqual(invalid.detail, {
    objectKind: 'actor',
    objectId: 'damaged',
    storeKey: marker.value,
    errorKind: framework.ZLinkFrameworkErrorKind.DataLost
  });
});

test('isolation holder scan may stall and fail without delaying renewals', async (t) => {
  const { provider, repository, runtime, marker, damage, renew, advance } = await isolationFixture(t);
  await damage(Buffer.from('{'));
  await renew(500);
  const { messageFlowDelivery } =
    require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
  const diagnostics = t.mock.method(messageFlowDelivery(), 'submit', () => {});
  const scan = provider.scan.bind(provider);
  const started = deferred();
  const blocked = deferred();
  let attempts = 0;
  t.mock.method(provider, 'scan', async (request, signal) => {
    if (request.prefix === 'owner-lease\0' && ++attempts === 1) {
      started.resolve();
      await blocked.promise;
      throw new Error('Holder scan failed');
    }
    return scan(request, signal);
  });
  advance(1250);
  const renewal = runtime.renewOwnerLeaseOnce();
  await started.promise;
  try {
    assert.equal(await renewal, true);
    advance(1500);
    assert.equal(await runtime.renewOwnerLeaseOnce(), true);
    assert.equal(attempts, 1);
  } finally {
    blocked.resolve();
    await repository[inspectRuntime]().isolationRelease;
  }
  assert.equal((await provider.read(marker)).kind, 'found');
  const failure = diagnostics.mock.calls.map((call) => call.arguments[1])
    .find((entry) => entry.marker === 'authority_isolation_release_failed');
  assert.equal(failure.level, 'error');
  assert.deepEqual(failure.detail.storeKeys, [marker.value]);
  await renew(1750);
  assert.equal((await provider.read(marker)).kind, 'missing');
});

test('isolation returns reserved Actor capacity only from independently readable JSON', async (t) => {
  const {
    provider,
    repository,
    row,
    marker,
    counters,
    request,
    reserved,
    record,
    descriptorKey,
    creationKey,
    damage,
    renew
  } = await isolatedReservation(t);
  await damage(Buffer.from(JSON.stringify(record)));
  await renew(500);
  const writes = t.mock.method(provider, 'write');
  await renew(1250);
  const release = writes.mock.calls
    .map((call) => call.arguments[0])
    .find((batch) => batch.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value));
  for (const key of [...counters, descriptorKey]) {
    const current = await provider.read(key);
    assert.equal(current.kind, 'found');
    assert.ok(
      release.conditions.some(
        (c) =>
          c.kind === 'version' &&
          c.key.value === key.value &&
          c.expected.value === current.value.version.value
      )
    );
  }
  for (const key of [marker, row, creationKey])
    assert.equal((await provider.read(key)).kind, 'missing');
  const replacement = await repository.reserve(request);
  assert.equal(replacement.kind, 'reserved');
  assert.ok(replacement.creating.objectGeneration > reserved.creating.objectGeneration);
});

test('isolation retains the allocation when a generation counter changes before deletion', async (t) => {
  const { provider, row, marker, counters, capacityKey, record, damage, renew } =
    await isolatedReservation(t);
  await damage(Buffer.from(JSON.stringify(record)));
  await renew(500);
  const before = await provider.read(capacityKey);
  const write = provider.write.bind(provider);
  let raced = false;
  t.mock.method(provider, 'write', async (batch, signal) => {
    if (!raced && batch.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value)) {
      raced = true;
      const unchanged = await provider.read(counters[1]);
      await write({
        conditions: [],
        mutations: [{ kind: 'put', key: counters[1], bytes: unchanged.value.bytes }]
      });
    }
    return write(batch, signal);
  });
  await renew(1250);
  assert.equal(raced, true);
  assert.equal((await provider.read(marker)).kind, 'found');
  assert.equal((await provider.read(row)).kind, 'found');
  assert.deepEqual((await provider.read(capacityKey)).value.version, before.value.version);
  await renew(1500);
  assert.equal((await provider.read(row)).kind, 'missing');
});

test('isolation checks a shared descriptor once when releasing two reservations', async (t) => {
  const { provider, repository, row, record, request, capacityKey, descriptorKey, damage, renew } =
    await isolatedReservation(t, { actorLimit: 2 });
  const other = { ...request, key: { kind: 'actor', globalId: 'second' } };
  other.creatingPayload = fixtureAuthorityPayload(other, 'creating');
  assert.equal((await repository.reserve(other)).kind, 'reserved');
  const otherRow = { value: 'authority\0actor\0second' };
  const second = JSON.parse(Buffer.from((await provider.read(otherRow)).value.bytes));
  second.payload = record.payload;
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: otherRow, bytes: Buffer.from(JSON.stringify(second)) }]
  });
  await assert.rejects(
    repository.readAuthority(authorityKeys.encodeAuthorityKey('actor', 'second')),
    {
      kind: framework.ZLinkFrameworkErrorKind.DataLost
    }
  );
  await damage(Buffer.from(JSON.stringify(record)));
  await renew(500);
  const writes = t.mock.method(provider, 'write');
  await renew(1250);
  const release = writes.mock.calls
    .map((call) => call.arguments[0])
    .find((batch) => batch.mutations.some((m) => m.kind === 'delete' && m.key.value === row.value));
  assert.equal(release.conditions.filter((c) => c.key.value === descriptorKey.value).length, 1);
  assert.ok(release.mutations.some((m) => m.kind === 'delete' && m.key.value === otherRow.value));
  assert.equal(Buffer.from((await provider.read(capacityKey)).value.bytes).toString(), '0');
});

test('an expired isolation scan cannot extend the lease deadline', async (t) => {
  let now = 0;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(now));
  const repository = testLocationStoreRepository(provider);
  const runtime = runtimeFor(repository, {
    ownerId: 'expired-scan',
    monotonicNowMs: () => now,
    locationOptions: { ownerLeaseTtlMs: 1000, ownerLeaseFencingMarginMs: 100 }
  });
  await runtime.start(rid('expired-scan'));
  t.after(() => runtime.stop());
  const leaseKey = { value: 'owner-lease\0expired-scan' };
  const before = await provider.read(leaseKey);
  const scan = provider.scan.bind(provider);
  t.mock.method(provider, 'scan', async (request, signal) =>
    request.prefix === 'authority-isolation\0' ? { kind: 'expired' } : scan(request, signal)
  );
  now = 500;
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.deepEqual((await provider.read(leaseKey)).value.version, before.value.version);
  now = 901;
  assert.equal(runtime.ownerAdmissionOpen, false);
});

test('location runtime renews owner lease, records store failure, and recovers', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const leaseStore = new FlakyOwnerLeaseStore(store);
  const runtime = runtimeFor(store, { ownerLeaseStore: leaseStore });

  await runtime.start(rid('node-a'));
  assert.equal(runtime.ownerLeaseHealthy, true);
  assert.equal(runtime.lastError, undefined);

  leaseStore.fail = true;
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  assert.equal(runtime.ownerLeaseHealthy, false);
  assert.match(runtime.lastError, /store unreachable/);

  leaseStore.fail = false;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.equal(runtime.ownerLeaseHealthy, true);
  assert.equal(runtime.lastError, undefined);
});

test('location runtime completes startup without a lease after the initial claim times out', async (t) => {
  const renewIntervalMs = 25;
  const renewTimeoutMs = 5;
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });

  const store = testInMemoryLocationStore();
  const timers = [];
  const leaseStore = {
    async claimOwnerLease(_ownerId, _leaseTtlMs, signal) {
      await new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    renewOwnerLease: store.renewOwnerLease.bind(store),
    releaseOwnerLease: store.releaseOwnerLease.bind(store)
  };
  const runtime = runtimeFor(store, {
    ownerId: 'owner-startup-timeout',
    ownerLeaseStore: leaseStore,
    timers,
    locationOptions: {
      ownerLeaseRenewIntervalMs: renewIntervalMs,
      ownerLeaseRenewTimeoutMs: renewTimeoutMs
    }
  });

  const startup = runtime.start(rid('node-startup-timeout'));
  now += renewTimeoutMs;
  t.mock.timers.tick(renewTimeoutMs);
  await startup;

  assert.equal(runtime.isStarted, true);
  assert.equal(runtime.currentOwnerToken, undefined);
  assert.equal(runtime.ownerLeaseUsable, false);
  const heartbeat = timers.find((timer) => timer.delayMs === renewIntervalMs - renewTimeoutMs);
  assert.ok(heartbeat !== undefined, 'expected heartbeat timer for next renewal attempt');
  await runtime.stop();
});

test('location runtime claims on the next heartbeat after startup Store recovery', async () => {
  const store = testInMemoryLocationStore();
  const timers = [];
  let unavailable = true;
  const leaseStore = {
    async claimOwnerLease(ownerId, leaseTtlMs, signal) {
      if (unavailable) throw new Error('transport unavailable');
      return await store.claimOwnerLease(ownerId, leaseTtlMs, signal);
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    renewOwnerLease: store.renewOwnerLease.bind(store),
    releaseOwnerLease: store.releaseOwnerLease.bind(store)
  };
  const runtime = runtimeFor(store, {
    ownerId: 'owner-startup-recovery',
    ownerLeaseStore: leaseStore,
    timers,
    locationOptions: {
      ownerLeaseRenewIntervalMs: 25,
      ownerLeaseRenewTimeoutMs: 5
    }
  });
  let recovered = 0;
  runtime.addOwnerLeaseRenewedHandler(() => {
    recovered += 1;
  });

  await runtime.start(rid('node-startup-recovery'));
  unavailable = false;
  const heartbeat = timers.find((timer) => timer.delayMs <= 25);
  assert.ok(heartbeat !== undefined);
  heartbeat.callback();
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(runtime.currentOwnerToken?.ownerId, 'owner-startup-recovery');
  assert.equal(recovered, 1);
  assert.equal(runtime.ownerLeaseUsable, true);
  await runtime.stop();
});

test('location runtime installs the same late-committed lease after heartbeat Conflict', async (t) => {
  const initialMockClockMs = 511.99999999999994;
  let now = initialMockClockMs;
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const store = testInMemoryLocationStore();
  const timers = [];
  let claimCalls = 0;
  let commitFirstClaim;
  let releaseCalls = 0;
  let confirmationReads = 0;
  const leaseStore = {
    async claimOwnerLease(ownerId, leaseTtlMs, signal) {
      claimCalls += 1;
      if (claimCalls === 1) {
        return await new Promise((resolve) => {
          commitFirstClaim = async () => resolve(await store.claimOwnerLease(ownerId, leaseTtlMs));
        });
      }
      return await store.claimOwnerLease(ownerId, leaseTtlMs, signal);
    },
    async readOwnerLease(ownerId, signal) {
      confirmationReads += 1;
      return await store.readOwnerLease(ownerId, signal);
    },
    renewOwnerLease: store.renewOwnerLease.bind(store),
    async releaseOwnerLease(token, signal) {
      releaseCalls += 1;
      return await store.releaseOwnerLease(token, signal);
    }
  };
  const runtime = runtimeFor(store, {
    ownerId: 'owner-late-conflict',
    ownerLeaseStore: leaseStore,
    timers,
    locationOptions: {
      ownerLeaseRenewIntervalMs: 20,
      ownerLeaseRenewTimeoutMs: 5
    }
  });
  const startup = runtime.start(rid('node-late-conflict'));
  assert.equal(typeof commitFirstClaim, 'function');
  now += 5;
  t.mock.timers.tick(5);
  await startup;
  assert.equal(runtime.currentOwnerToken, undefined);
  await commitFirstClaim();
  const renewed = new Promise((resolve) => runtime.addOwnerLeaseRenewedHandler(resolve));
  const heartbeat = timers.find((timer) => timer.delayMs === 15);
  assert.ok(heartbeat !== undefined);
  heartbeat.callback();
  await renewed;
  assert.equal(runtime.ownerLeaseUsable, true);

  assert.equal(claimCalls, 2);
  assert.equal(confirmationReads, 1);
  assert.equal(runtime.currentOwnerToken?.ownerId, 'owner-late-conflict');
  assert.equal(runtime.currentOwnerToken?.leaseGeneration, 1n);
  assert.equal(releaseCalls, 0);
  await runtime.stop();
});

test('location runtime does not start confirmation read after claim consumes renew deadline', async () => {
  const store = testInMemoryLocationStore();
  let readCalls = 0;
  const leaseStore = {
    async claimOwnerLease() {
      return await new Promise(() => {});
    },
    async readOwnerLease() {
      readCalls += 1;
      return await new Promise(() => {});
    },
    renewOwnerLease: store.renewOwnerLease.bind(store),
    releaseOwnerLease: store.releaseOwnerLease.bind(store)
  };
  const runtime = runtimeFor(store, {
    ownerLeaseStore: leaseStore,
    locationOptions: { ownerLeaseRenewTimeoutMs: 5 }
  });
  const startedAt = performance.now();
  const keepAlive = setTimeout(() => {}, 100);

  await runtime.start(rid('node-non-cooperative'));

  assert.ok(performance.now() - startedAt < 100);
  assert.equal(readCalls, 0);
  assert.equal(runtime.ownerLeaseUsable, false);
  leaseStore.readOwnerLease = store.readOwnerLease.bind(store);
  await runtime.stop();
  clearTimeout(keepAlive);
});

test('location runtime fails startup for terminal owner lease claim results', async () => {
  for (const kind of ['conflict', 'generationExhausted']) {
    const store = testInMemoryLocationStore();
    const leaseStore = {
      async claimOwnerLease() {
        return { kind };
      },
      readOwnerLease: store.readOwnerLease.bind(store),
      renewOwnerLease: store.renewOwnerLease.bind(store),
      releaseOwnerLease: store.releaseOwnerLease.bind(store)
    };
    const runtime = runtimeFor(store, {
      ownerLeaseStore: leaseStore,
      ownerId: `owner-startup-${kind}`
    });

    await assert.rejects(
      runtime.start(rid(`node-startup-${kind}`)),
      (error) => error instanceof internal.ZLinkOwnerLeaseClaimError && error.kind === kind
    );
    assert.equal(runtime.isStarted, false);
    assert.equal(runtime.currentOwnerToken, undefined);
  }
});

test('location runtime preserves claim conflict when confirmation fails', async () => {
  for (const claimFails of [false, true]) {
    const store = testInMemoryLocationStore();
    const failure = new Error('claim unavailable');
    const confirmationFailure = new DOMException('confirmation deadline exceeded', 'TimeoutError');
    const timers = [];
    let reads = 0;
    const leaseStore = {
      async claimOwnerLease() {
        if (claimFails) throw failure;
        return { kind: 'conflict' };
      },
      async readOwnerLease() {
        reads += 1;
        throw confirmationFailure;
      },
      renewOwnerLease: store.renewOwnerLease.bind(store),
      releaseOwnerLease: store.releaseOwnerLease.bind(store)
    };
    const runtime = runtimeFor(store, { ownerLeaseStore: leaseStore, timers });
    try {
      if (claimFails) {
        await runtime.start(rid('node-claim-unavailable'));
        assert.equal(runtime.ownerLeaseUsable, false);
      } else {
        await assert.rejects(
          runtime.start(rid('node-conflict-confirmation-failed')),
          (error) =>
            error instanceof internal.ZLinkOwnerLeaseClaimError && error.kind === 'conflict'
        );
        assert.equal(runtime.isStarted, false);
        assert.equal(timers.filter((timer) => timer.delayMs <= 5_000).length, 0);
      }
      assert.equal(reads, 1);
      assert.equal(runtime.currentOwnerToken, undefined);
    } finally {
      leaseStore.readOwnerLease = store.readOwnerLease.bind(store);
      if (runtime.isStarted) await runtime.stop();
    }
  }
});

test('direct startup cancellation releases a claim committed after the renew timeout', async (t) => {
  const store = testInMemoryLocationStore();
  const claim = startupClaim(t, store);
  const cancellation = new AbortController();
  const stop = new AbortController();
  const timers = [];
  const runtime = runtimeFor(store, { ownerLeaseStore: claim.leaseStore, timers });
  const starting = assert.rejects(runtime.start(rid('late-direct-claim'), cancellation.signal), {
    name: 'AbortError'
  });
  await claim.started;
  cancellation.abort();
  await claim.cancelled;
  const stopping = runtime.stop(stop.signal);
  const stopped = Promise.allSettled([stopping]);
  claim.commitAfterRenewTimeout();
  await starting;

  assert.deepEqual(claim.calls, ['read', 'release']);
  assert.deepEqual(await stopped, [{ status: 'fulfilled', value: undefined }]);
  assert.equal(timers.filter((timer) => timer.delayMs === 5_000).length, 0);
  assert.equal((await store.readOwnerLease(runtime.ownerId)).kind, 'missing');
});

test('direct startup claim cleanup abandons a pending claim when the Stop deadline expires', async (t) => {
  const store = testInMemoryLocationStore();
  const claim = startupClaim(t, store);
  const cancellation = new AbortController();
  const stop = new AbortController();
  const sweep = t.mock.method(store, 'removeAllByOwner');
  const runtime = runtimeFor(store, { ownerLeaseStore: claim.leaseStore });
  const starting = assert.rejects(runtime.start(rid('expired-direct-claim'), cancellation.signal), {
    name: 'AbortError'
  });
  await claim.started;
  cancellation.abort();
  await claim.cancelled;
  const deadline = new Error('Stop deadline exceeded');
  const stopping = assert.rejects(runtime.stop(stop.signal), {
    name: 'ZLinkOwnerCleanupError',
    cause: deadline
  });
  stop.abort(deadline);
  await starting;
  await stopping;
  await claim.commitAfterRenewTimeout();

  assert.deepEqual(claim.calls, []);
  assert.equal(sweep.mock.callCount(), 0);
  assert.equal((await store.readOwnerLease(runtime.ownerId)).kind, 'found');
});

test(
  'direct stop without a signal uses the default deadline for startup claim cleanup',
  { timeout: 1_000 },
  async (t) => {
    const store = testInMemoryLocationStore();
    const claim = startupClaim(t, store);
    const cancellation = new AbortController();
    const timers = [];
    const clearedTimers = [];
    const sweep = t.mock.method(store, 'removeAllByOwner');
    const runtime = runtimeFor(store, {
      ownerLeaseStore: claim.leaseStore,
      timers,
      clearTimer: (handle) => clearedTimers.push(handle)
    });
    const starting = assert.rejects(
      runtime.start(rid('expired-default-direct-claim'), cancellation.signal),
      { name: 'AbortError' }
    );
    await claim.started;
    cancellation.abort();
    await claim.cancelled;

    const testTimeoutGuard = setTimeout(() => {}, 2_000);
    t.after(() => clearTimeout(testTimeoutGuard));
    const stopping = runtime.stop();
    timers.find(({ delayMs }) => delayMs === DEFAULT_HOST_CONTROL_TIMEOUT_MS)?.callback();
    await starting;
    const [stopped] = await Promise.allSettled([stopping]);

    assert.equal(stopped.status, 'rejected');
    assert.equal(stopped.reason.name, 'ZLinkOwnerCleanupError');
    assert.equal(stopped.reason.cause?.name, 'DeadlineExceededError');
    assert.deepEqual(claim.calls, []);
    assert.equal(sweep.mock.callCount(), 0);
    assert.ok(timers.some(({ delayMs }) => delayMs === DEFAULT_HOST_CONTROL_TIMEOUT_MS));
    assert.ok(clearedTimers.includes(timers.findIndex(({ delayMs }) => delayMs === DEFAULT_HOST_CONTROL_TIMEOUT_MS)));
    assert.equal((await store.readOwnerLease(runtime.ownerId)).kind, 'missing');
  }
);

test('location runtime releases a claim confirmed after startup cancellation without starting heartbeat', async () => {
  const store = testInMemoryLocationStore();
  const timers = [];
  const controller = new AbortController();
  let claimStarted;
  let releaseCount = 0;
  const leaseStore = {
    async claimOwnerLease(ownerId, leaseTtlMs, signal) {
      claimStarted?.();
      await new Promise((_resolve, reject) => {
        signal.addEventListener(
          'abort',
          async () => {
            await store.claimOwnerLease(ownerId, leaseTtlMs);
            reject(signal.reason);
          },
          { once: true }
        );
      });
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    renewOwnerLease: store.renewOwnerLease.bind(store),
    async releaseOwnerLease(token, signal) {
      releaseCount += 1;
      return await store.releaseOwnerLease(token, signal);
    }
  };
  const runtime = runtimeFor(store, {
    ownerId: 'owner-startup-cancel',
    ownerLeaseStore: leaseStore,
    timers,
    locationOptions: { ownerLeaseRenewTimeoutMs: 50 }
  });
  const keepAlive = setTimeout(() => {}, 100);
  const started = new Promise((resolve) => {
    claimStarted = resolve;
  });
  const starting = runtime.start(rid('node-startup-cancel'), controller.signal);
  await started;
  controller.abort();

  await assert.rejects(starting, (error) => error?.name === 'AbortError');
  clearTimeout(keepAlive);
  assert.equal(releaseCount, 1);
  assert.equal(runtime.isStarted, false);
  assert.equal(runtime.currentOwnerToken, undefined);
  assert.equal(timers.filter((timer) => timer.delayMs <= 5_000).length, 0);
  assert.deepEqual(await store.readOwnerLease('owner-startup-cancel'), { kind: 'missing' });
});

test('location runtime preserves startup cancellation when Stop expires during release', async () => {
  const store = testInMemoryLocationStore();
  const cancellation = new AbortController();
  const stop = new AbortController();
  const started = deferred();
  const releasing = deferred();
  const leaseStore = {
    async claimOwnerLease(ownerId, leaseTtlMs, signal) {
      started.resolve();
      await new Promise((_resolve, reject) => {
        signal.addEventListener(
          'abort',
          async () => {
            await store.claimOwnerLease(ownerId, leaseTtlMs);
            reject(signal.reason);
          },
          { once: true }
        );
      });
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    renewOwnerLease: store.renewOwnerLease.bind(store),
    async releaseOwnerLease() {
      releasing.resolve();
      return await new Promise(() => {});
    }
  };
  const runtime = runtimeFor(store, {
    ownerId: 'owner-cancel-release-failure',
    ownerLeaseStore: leaseStore
  });
  const starting = assert.rejects(
    runtime.start(rid('node-cancel-release-failure'), cancellation.signal),
    { name: 'AbortError' }
  );
  await started.promise;
  cancellation.abort();
  await releasing.promise;
  const deadline = new Error('Stop deadline exceeded');
  const stopping = assert.rejects(runtime.stop(stop.signal), { cause: deadline });
  stop.abort(deadline);

  await starting;
  await stopping;
  assert.equal(runtime.lastError, deadline.message);
  assert.equal(runtime.currentOwnerToken, undefined);
});

test('location runtime records a stop-race claim release failure', async () => {
  const store = testInMemoryLocationStore();
  let claimStarted;
  let completeClaim;
  const leaseStore = {
    async claimOwnerLease() {
      claimStarted?.();
      return await new Promise((resolve) => {
        completeClaim = resolve;
      });
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    renewOwnerLease: store.renewOwnerLease.bind(store),
    async releaseOwnerLease() {
      throw new Error('release transport unavailable');
    }
  };
  const runtime = runtimeFor(store, {
    ownerId: 'owner-stop-race-release-failure',
    ownerLeaseStore: leaseStore
  });
  const started = new Promise((resolve) => {
    claimStarted = resolve;
  });
  const starting = runtime.start(rid('node-stop-race-release-failure'));
  await started;
  const stopping = runtime.stop();
  completeClaim(await store.claimOwnerLease('owner-stop-race-release-failure', 30_000));
  await starting;
  await assert.rejects(stopping, (error) => error instanceof internal.ZLinkOwnerCleanupError);

  assert.equal(runtime.currentOwnerToken, undefined);
  assert.match(runtime.lastError, /release transport unavailable/u);
});

test('late startup claim release observes the stop shutdown deadline', async () => {
  const store = testInMemoryLocationStore();
  const shutdown = new AbortController();
  let claimStarted;
  let completeClaim;
  let releaseStarted;
  let completeRelease;
  let releaseSignal;
  const releasing = new Promise((resolve) => {
    releaseStarted = resolve;
  });
  const leaseStore = {
    async claimOwnerLease() {
      claimStarted();
      return await new Promise((resolve) => {
        completeClaim = resolve;
      });
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    renewOwnerLease: store.renewOwnerLease.bind(store),
    async releaseOwnerLease(token, signal) {
      releaseSignal = signal;
      releaseStarted();
      await new Promise((resolve) => {
        completeRelease = resolve;
      });
      return await store.releaseOwnerLease(token, signal);
    }
  };
  const runtime = runtimeFor(store, { ownerId: 'late-startup-stop', ownerLeaseStore: leaseStore });
  const started = new Promise((resolve) => {
    claimStarted = resolve;
  });
  const starting = runtime.start(rid('late-startup-stop'));
  await started;
  const stopping = runtime.stop(shutdown.signal);
  const observedStop = stopping.then(
    () => undefined,
    (error) => error
  );
  completeClaim(await store.claimOwnerLease('late-startup-stop', 15_000));
  try {
    await releasing;
    assert.equal(releaseSignal.aborted, false);
    await starting;
    assert.equal(runtime.isStarted, false);
    const deadline = createDeadlineExceededError('Host shutdown deadline exceeded.');
    shutdown.abort(deadline);
    assert.equal(releaseSignal.reason, deadline);
    let settled = false;
    observedStop.then(() => {
      settled = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(settled, false);
    completeRelease();
    assert.match((await observedStop).message, /Host shutdown deadline exceeded/u);
  } finally {
    completeRelease?.();
    await starting;
    await observedStop;
  }
});

for (const failedPhase of ['confirmation', 'release']) {
  test(`startup cancellation preserves ${failedPhase} failure for stop without retry`, async () => {
    const store = testInMemoryLocationStore();
    const cancellation = new AbortController();
    const shutdown = new AbortController();
    let claimStarted;
    let readCalls = 0;
    let releaseCalls = 0;
    const leaseStore = {
      async claimOwnerLease(ownerId, ttl, signal) {
        claimStarted();
        return await new Promise((_resolve, reject) => {
          signal.addEventListener(
            'abort',
            async () => {
              await store.claimOwnerLease(ownerId, ttl);
              reject(signal.reason);
            },
            { once: true }
          );
        });
      },
      async readOwnerLease(ownerId, signal) {
        readCalls += 1;
        if (failedPhase === 'confirmation') throw new Error('confirmation unavailable');
        return await store.readOwnerLease(ownerId, signal);
      },
      renewOwnerLease: store.renewOwnerLease.bind(store),
      async releaseOwnerLease() {
        releaseCalls += 1;
        throw new Error('release unavailable');
      }
    };
    const runtime = runtimeFor(store, {
      ownerId: `cancel-failed-${failedPhase}`,
      ownerLeaseStore: leaseStore
    });
    const started = new Promise((resolve) => {
      claimStarted = resolve;
    });
    const starting = runtime.start(
      rid(`cancel-failed-${failedPhase}`),
      cancellation.signal,
      () => shutdown.signal
    );
    await started;
    cancellation.abort();
    await assert.rejects(starting, (error) => error?.name === 'AbortError');
    await assert.rejects(
      runtime.stop(shutdown.signal),
      (error) => error instanceof internal.ZLinkOwnerCleanupError
    );
    assert.equal(readCalls, 1);
    assert.equal(releaseCalls, failedPhase === 'release' ? 1 : 0);
    assert.equal((await store.readOwnerLease(`cancel-failed-${failedPhase}`)).kind, 'found');
  });
}

test('location runtime reclaims immediately after the Store rejects a stale owner token', async () => {
  const store = testInMemoryLocationStore();
  let stale = true;
  const leaseStore = {
    claimOwnerLease: store.claimOwnerLease.bind(store),
    readOwnerLease: store.readOwnerLease.bind(store),
    async renewOwnerLease(token, leaseTtlMs, signal) {
      if (stale) {
        stale = false;
        await store.releaseOwnerLease(token, signal);
        return { kind: 'stale' };
      }
      return await store.renewOwnerLease(token, leaseTtlMs, signal);
    },
    releaseOwnerLease: store.releaseOwnerLease.bind(store)
  };
  const runtime = runtimeFor(store, { ownerLeaseStore: leaseStore });

  await runtime.start(rid('node-a'));
  const previous = runtime.currentOwnerToken;
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  assert.notDeepEqual(runtime.currentOwnerToken, previous);
  assert.equal(runtime.ownerLeaseHealthy, true);
  assert.equal(runtime.lastError, undefined);
});

test('location runtime exact object queries preserve Ready rows as unavailable after owner loss', async () => {
  const store = testInMemoryLocationStore();
  const authorityStore = new internal.ZLinkInMemoryAuthorityStore({
    isTargetLive: () => true
  });
  let monotonicMs = 0;
  const runtime = runtimeFor(store, {
    ownerId: 'owner-query',
    authorityStore,
    monotonicNowMs: () => monotonicMs
  });
  await runtime.start(rid('node-query'));
  const target = {
    meshName: 'play',
    nodeRid: rid('node-query'),
    nodeLifecycleGeneration: 1n,
    owner: runtime.currentOwnerToken
  };
  const reserved = await authorityStore.reserve({
    key: { kind: 'user_spot', globalId: 'spot-query' },
    intent: {
      stableType: 'player',
      requestBytes: Buffer.alloc(1, 1)
    },
    target,
    creatingPayload: Buffer.from('creating'),
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'player', count: 1 }
    }
  });
  assert.equal(reserved.kind, 'reserved');
  const committed = await authorityStore.commit({
    key: { kind: 'user_spot', globalId: 'spot-query' },
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    readyPayload: Buffer.from('ready')
  });
  assert.equal(committed.kind, 'committed');

  assert.deepEqual(await runtime.findSpotLocation('spot-query'), {
    globalId: 'spot-query',
    objectGeneration: committed.ready.objectGeneration,
    meshName: 'play',
    nodeRid: rid('node-query'),
    state: 'ready',
    stableType: 'player'
  });
  assert.equal(await runtime.findActorLocation('missing'), undefined);

  await store.releaseOwnerLease(runtime.currentOwnerToken);
  monotonicMs = 6_000;
  const unavailable = await runtime.findSpotLocation('spot-query');
  assert.equal(unavailable.state, 'unavailable');
  const page = await runtime.listObjectLocations({ objectKind: 'user_spot' });
  assert.deepEqual(
    page.items.map((entry) => [entry.globalId, entry.state]),
    [['spot-query', 'unavailable']]
  );
});

test('object location pages follow the shared continuation fixture', async (t) => {
  const fixture = JSON.parse(
    fs.readFileSync(
      path.resolve(__dirname, '../../../../runtime/conformance/object-location-pages-v1.json'),
      'utf8'
    )
  );
  for (const scenario of fixture.cases)
    await t.test(scenario.name, async () => {
      const ids = new Map();
      const records = fixture.datasets[scenario.dataset].map((row) => {
        const profile = fixture.profiles[row.profile];
        const globalId = profile.idPrefix + row.globalIdSuffix;
        ids.set(row.id, globalId);
        return {
          key: authorityKeys.encodeAuthorityKey(row.kind, globalId),
          snapshot: {
            storeVersion: { value: 'v1' },
            payload: Buffer.alloc(0),
            objectGeneration: 1n,
            authorityOwnerGeneration: 1n,
            ownerId: 'owner',
            ownerLeaseGeneration: 1n,
            allocation: {
              state: 'active',
              objectKind: row.kind,
              stableType: profile.stableType,
              descriptor: { meshName: profile.meshName, rid: rid(profile.nodeRid) },
              descriptorLifecycleGeneration: 1n
            }
          }
        };
      });
      const labels = new Map(
        fixture.datasets[scenario.dataset]
          .filter((row) => row.kind === scenario.objectKind)
          .map((row) => [ids.get(row.id), row.id])
      );
      const calls = [];
      const authorityStore = {
        async listAuthorities(prefix, cursor, limit) {
          calls.push({ prefix, cursor: cursor?.encoded, limit });
          const rows = records.filter((row) => row.key.value.startsWith(prefix));
          const offset = cursor === undefined ? 0 : Number(cursor.encoded);
          const end = Math.min(offset + Math.min(limit, scenario.storePageSize), rows.length);
          return {
            kind: 'page',
            items: rows.slice(offset, end),
            nextCursor: end < rows.length ? { encoded: String(end) } : undefined
          };
        }
      };
      const runtime = runtimeFor(testInMemoryLocationStore(), { authorityStore });
      const all = [];
      let continuationToken;
      let previousBoundaryPage;
      for (let pageIndex = 0; pageIndex < scenario.expectedPages.length; pageIndex++) {
        const expected = scenario.expectedPages[pageIndex];
        const page = await runtime.listObjectLocations(
          { objectKind: scenario.objectKind },
          { pageSize: scenario.pageSize, continuationToken }
        );
        const serializedPage = { items: page.items.map(encodeObjectEntry) };
        if (page.continuationToken !== undefined)
          serializedPage.continuationToken = page.continuationToken;
        const serializedPageBytes = Buffer.byteLength(JSON.stringify(serializedPage));
        assert.ok(serializedPageBytes <= 4 * 1024 * 1024, `${scenario.name} encoded page size`);
        if (
          previousBoundaryPage !== undefined &&
          scenario.pageSize === 1000 &&
          page.items.length > 0 &&
          previousBoundaryPage.items.length < scenario.pageSize
        ) {
          const encodedWithNext = Buffer.byteLength(
            JSON.stringify({
              items: [...previousBoundaryPage.items, page.items[0]].map(encodeObjectEntry),
              continuationToken: previousBoundaryPage.continuationToken
            })
          );
          assert.ok(encodedWithNext > 4 * 1024 * 1024, `${scenario.name} next item crosses 4 MiB`);
        }
        assert.deepEqual(
          page.items.map((entry) => labels.get(entry.globalId)),
          expected
        );
        all.push(...page.items.map((entry) => entry.globalId));
        continuationToken = page.continuationToken;
        previousBoundaryPage = page;
      }
      assert.equal(continuationToken, undefined);
      assert.equal(calls.length, scenario.expectedScanCalls);
      assert.deepEqual(
        all.map((id) => labels.get(id)),
        scenario.expectedAll
      );
      assert.equal(new Set(all).size, all.length);
      assert.ok(
        calls.every(
          (call) => call.prefix === (scenario.objectKind === 'actor' ? 'zla1:a:' : 'zla1:s:')
        )
      );
    });
});

test('object location pages pack escaped fields to the actual JSON byte boundary', async () => {
  const encodingProbe = 'é"\\\b\t\n\f\r\u0001\u00a0\u2028\u2029\ue000';
  const records = Array.from({ length: 1050 }, (_, index) => ({
    key: authorityKeys.encodeAuthorityKey(
      'user_spot',
      `room-${String(index).padStart(4, '0')}-${encodingProbe}`
    ),
    snapshot: {
      storeVersion: { value: 'v1' },
      payload: Buffer.alloc(0),
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: 'owner',
      ownerLeaseGeneration: 1n,
      allocation: {
        state: 'active',
        objectKind: 'user_spot',
        stableType: encodingProbe.repeat(220),
        descriptor: { meshName: encodingProbe, rid: rid('node-1') },
        descriptorLifecycleGeneration: 1n
      }
    }
  }));
  const authorityStore = {
    async listAuthorities(prefix, cursor, limit) {
      assert.equal(prefix, 'zla1:s:');
      assert.ok(limit > 0);
      const offset = cursor === undefined ? 0 : Number(cursor.encoded);
      const end = Math.min(offset + 1, records.length);
      return {
        kind: 'page',
        items: records.slice(offset, end),
        nextCursor: end < records.length ? { encoded: String(end).padStart(4, '0') } : undefined
      };
    }
  };
  const runtime = runtimeFor(testInMemoryLocationStore(), { authorityStore });
  const all = [];
  let continuationToken;
  let previousPage;
  do {
    const page = await runtime.listObjectLocations(
      { objectKind: 'user_spot' },
      { pageSize: 1000, continuationToken }
    );
    assert.ok(page.items.length > 0);
    const wire = JSON.stringify({
      items: page.items.map(encodeObjectEntry),
      continuationToken: page.continuationToken
    });
    assert.ok(Buffer.byteLength(wire) <= 4 * 1024 * 1024);
    for (const entry of page.items) {
      assert.equal(entry.meshName, encodingProbe);
      assert.equal(entry.stableType, encodingProbe.repeat(220));
    }
    if (previousPage !== undefined) {
      assert.ok(previousPage.items.length < 1000);
      const withNext = JSON.stringify({
        items: [...previousPage.items, page.items[0]].map(encodeObjectEntry),
        continuationToken: previousPage.continuationToken
      });
      assert.ok(Buffer.byteLength(withNext) > 4 * 1024 * 1024);
    }
    all.push(...page.items.map((entry) => entry.globalId));
    continuationToken = page.continuationToken;
    previousPage = page;
  } while (continuationToken !== undefined);
  assert.deepEqual(
    all,
    records.map((record) => authorityKeys.decodeAuthorityKey(record.key).globalId)
  );
});

test('object location page rechecks a cursor returned for its consumed rows', async () => {
  const records = Array.from({ length: 1050 }, (_, index) => {
    const globalId = `room-${String(index).padStart(4, '0')}-${'%'.repeat(240)}`;
    return {
      key: authorityKeys.encodeAuthorityKey('user_spot', globalId),
      snapshot: {
        storeVersion: { value: 'v1' },
        payload: Buffer.alloc(0),
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'r'.repeat(4000),
          descriptor: { meshName: 'play', rid: rid('node-1') },
          descriptorLifecycleGeneration: 1n
        }
      }
    };
  });
  const calls = new Map();
  let requeryCalls = 0;
  let firstRowRequeryOffset;
  const authorityStore = {
    async listAuthorities(prefix, cursor, limit) {
      if (limit < 1) throw new RangeError('authority scan limit must be positive');
      const offset = cursor === undefined ? 0 : Number(cursor.encoded.split(':', 1)[0]);
      const callCount = calls.get(offset) ?? 0;
      calls.set(offset, callCount + 1);
      if (callCount > 0) requeryCalls++;
      if (callCount > 0 && limit === 1 && firstRowRequeryOffset === undefined)
        firstRowRequeryOffset = offset;
      const end = Math.min(offset + Math.min(limit, 2), records.length);
      const rows = records.slice(offset, end);
      const nextCursor =
        end < records.length
          ? {
              encoded:
                callCount === 0
                  ? String(end)
                  : `${end}:${'c'.repeat(Math.min(rows.at(-1).key.value.length * 4, 3000))}`
            }
          : undefined;
      assert.equal(prefix, 'zla1:s:');
      return { kind: 'page', items: rows, nextCursor };
    }
  };
  const runtime = runtimeFor(testInMemoryLocationStore(), { authorityStore });
  const all = [];
  let continuationToken;
  do {
    const requestedOffset =
      continuationToken === undefined ? undefined : Number(continuationToken.split(':', 1)[0]);
    const page = await runtime.listObjectLocations(
      { objectKind: 'user_spot' },
      { pageSize: 1000, continuationToken }
    );
    if (firstRowRequeryOffset !== undefined && requestedOffset === firstRowRequeryOffset)
      assert.equal(
        page.items[0]?.globalId,
        authorityKeys.decodeAuthorityKey(records[firstRowRequeryOffset].key).globalId
      );
    const wire = JSON.stringify({
      items: page.items.map(encodeObjectEntry),
      continuationToken: page.continuationToken
    });
    assert.ok(Buffer.byteLength(wire) <= 4 * 1024 * 1024);
    all.push(...page.items.map((entry) => entry.globalId));
    continuationToken = page.continuationToken;
  } while (continuationToken !== undefined);
  assert.notEqual(firstRowRequeryOffset, undefined);
  assert.ok(requeryCalls > 0);
  assert.deepEqual(
    all,
    records.map((record) => authorityKeys.decodeAuthorityKey(record.key).globalId)
  );
  assert.equal(new Set(all).size, records.length);
});

test('location lifecycle tracks Spot and Actor rows created after an owner lease generation change', async () => {
  const store = testInMemoryLocationStore();
  const runtime = runtimeFor(store, { ownerId: 'owner-a' });
  const lifecycle = new internal.ZLinkLocationLifecycle(runtime, store, 'play', store);

  await runtime.start(rid('node-a'));
  const oldOwner = runtime.currentOwnerToken;
  await store.releaseOwnerLease(oldOwner);
  assert.equal(await runtime.renewOwnerLeaseOnce(), true);
  const newOwner = runtime.currentOwnerToken;
  assert.notDeepEqual(newOwner, oldOwner);

  const actorClaim = await lifecycle.claimActor('player', 'actor-1', rid('node-a'));
  assert.equal(actorClaim.status, internal.ZLinkActorClaimStatus.Claimed);
  assert.equal(
    await lifecycle.claimSpot(
      'play',
      'spot-1',
      'player',
      rid('node-a'),
      framework.ZLinkSpotKind.Entry,
      1n,
      1n
    ),
    internal.ZLinkLocationWriteStatus.Stored
  );

  await lifecycle.reclaimOwnerRows();
  assert.equal(
    (await store.resolveActor({ meshName: 'play', actorId: 'actor-1' })).leaseGeneration,
    newOwner.leaseGeneration
  );
  assert.equal(
    (await store.resolveSpot({ meshName: 'play', spotId: 'spot-1' })).leaseGeneration,
    newOwner.leaseGeneration
  );

  await lifecycle.releaseActor('player', 'actor-1');
  await lifecycle.releaseSpot('play', 'spot-1');
  assert.equal(await store.resolveActor({ meshName: 'play', actorId: 'actor-1' }), undefined);
  assert.equal(await store.resolveSpot({ meshName: 'play', spotId: 'spot-1' }), undefined);
  await runtime.stop();
});

test('location runtime bounds fixed routing-id owner lease renewal by the configured timeout', async () => {
  const store = testInMemoryLocationStore();
  const leaseStore = {
    claimOwnerLease: store.claimOwnerLease.bind(store),
    readOwnerLease: store.readOwnerLease.bind(store),
    async renewOwnerLease(token, leaseTtlMs, signal) {
      return await new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    },
    releaseOwnerLease: store.releaseOwnerLease.bind(store)
  };
  const runtime = runtimeFor(store, {
    ownerLeaseStore: leaseStore,
    locationOptions: { ownerLeaseRenewTimeoutMs: 10 }
  });

  await runtime.start(rid('node-a'));
  const keepAlive = setTimeout(() => {}, 100);
  assert.equal(await runtime.renewOwnerLeaseOnce(), false);
  clearTimeout(keepAlive);
  assert.match(runtime.lastError, /exceeded 10ms/);
  await runtime.stop();
});

for (const failClaim of [false, true]) {
  test(`first heartbeat uses the initial claim start (claim failure: ${failClaim})`, async () => {
    let monotonicMs = 0;
    const timers = [];
    let storeUnavailable = failClaim;
    const store = testInMemoryLocationStore(() => new Date(0));
    const ownerLeaseStore = {
      async claimOwnerLease(...args) {
        const result = await store.claimOwnerLease(...args);
        monotonicMs += 50;
        if (storeUnavailable) throw new Error('Store unavailable');
        return result;
      },
      async readOwnerLease(...args) {
        if (storeUnavailable) throw new Error('Store unavailable');
        return store.readOwnerLease(...args);
      },
      releaseOwnerLease: (...args) => store.releaseOwnerLease(...args),
      removeAllByOwner: (...args) => store.removeAllByOwner(...args)
    };
    const runtime = new internal.ZLinkLocationRuntime({
      stores: {
        locationStore: store,
        authorityStore: store,
        peerStore: store,
        spotStore: store,
        actorStore: store,
        routeStore: store,
        ownerLeaseStore
      },
      options: {
        ownerLeaseRenewIntervalMs: 100,
        ownerLeaseRenewTimeoutMs: 1000
      },
      monotonicNowMs: () => monotonicMs,
      setTimer(callback, delayMs) {
        timers.push({ callback, delayMs });
        return timers.length;
      },
      clearTimer() {}
    });
    try {
      await runtime.start(rid('node-a'));
      const heartbeatTimers = timers.filter((timer) => timer.delayMs === 50);
      assert.equal(heartbeatTimers.length, 1);
      assert.equal(heartbeatTimers[0].delayMs, 50);
    } finally {
      storeUnavailable = false;
      await runtime.stop();
    }
  });
}

test('location runtime schedules heartbeats from the actual monotonic start after a late renewal', async () => {
  const store = testInMemoryLocationStore();
  const timers = [];
  let wallClockMs = 0;
  let monotonicMs = 0;
  const runtime = new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      authorityStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: store
    },
    options: {
      ownerLeaseRenewIntervalMs: 100,
      ownerLeaseRenewTimeoutMs: 50
    },
    now: () => new Date(wallClockMs),
    monotonicNowMs: () => monotonicMs,
    setTimer(callback, delayMs) {
      timers.push({ callback, delayMs });
      return timers.length - 1;
    },
    clearTimer() {}
  });

  await runtime.start(rid('node-a'));
  assert.equal(timers.at(-1).delayMs, 100);

  wallClockMs = -6_000;
  monotonicMs = 150;
  timers.pop().callback();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(timers.at(-1).delayMs, 100);

  await runtime.stop();
});

test('location runtime keeps lease usable until confirmed Store time reaches expiry', async () => {
  let storeTimeMs = 0;
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(storeTimeMs));
  const store = new internal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(storeTimeMs),
    undefined,
    () => 0,
    0
  );
  const runtime = new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      authorityStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: store
    },
    options: { ownerLeaseTtlMs: 1_000, ownerLeaseFencingMarginMs: 0 },
    now: () => new Date(storeTimeMs),
    monotonicNowMs: () => 0,
    setTimer() {
      return 0;
    },
    clearTimer() {}
  });

  await runtime.start(rid('node-a'));
  assert.equal(runtime.ownerLeaseUsable, true);
  // Local monotonic clock alone does not expire the lease; confirmed Store time does (§5.1).
  storeTimeMs = 999;
  await store.readOwnerLease('other');
  assert.equal(runtime.ownerLeaseUsable, true);
  storeTimeMs = 1_000;
  await store.readOwnerLease('other');
  assert.equal(runtime.ownerLeaseUsable, false);
  await runtime.stop();
});

for (const expiresDuringRenewal of [false, true]) {
  for (const queuedResult of [false, true]) {
    test(`lease recovery observes admission at result application (stall: ${expiresDuringRenewal}, queued: ${queuedResult})`, async () => {
      const store = testInMemoryLocationStore(() => new Date(0));
      let monotonicMs = 1_000;
      let resolveResponse;
      let rejectResponse;
      const response = new Promise((resolve, reject) => {
        resolveResponse = resolve;
        rejectResponse = reject;
      });
      let resolveSubmitted;
      let rejectSubmitted;
      const submitted = new Promise((resolve, reject) => {
        resolveSubmitted = resolve;
        rejectSubmitted = reject;
      });
      const ownerLeaseStore = {
        claimOwnerLease: store.claimOwnerLease.bind(store),
        readOwnerLease: store.readOwnerLease.bind(store),
        renewOwnerLease(...args) {
          store.renewOwnerLease(...args).then(resolveSubmitted, rejectSubmitted);
          return response;
        },
        releaseOwnerLease: store.releaseOwnerLease.bind(store)
      };
      const runtime = runtimeFor(store, {
        ownerLeaseStore,
        monotonicNowMs: () => monotonicMs,
        locationOptions: {
          ownerLeaseTtlMs: 15_000,
          ownerLeaseRenewIntervalMs: 5_000,
          ownerLeaseRenewTimeoutMs: 3_000,
          ownerLeaseFencingMarginMs: 5_000
        }
      });
      let renewals = 0;
      let recoveries = 0;
      runtime.addOwnerLeaseRenewedHandler((_renewal, wasOwnerLeaseUsable) => {
        renewals += 1;
        if (!wasOwnerLeaseUsable) recoveries += 1;
        assert.equal(runtime.ownerLeaseUsable, true);
      });
      let renewal;
      try {
        await runtime.start(rid('lease-recovery'));
        runtime.confirmOwnerPublication(runtime.currentOwnerToken);
        renewals = 0;
        recoveries = 0;
        monotonicMs = 6_000;
        assert.equal(runtime.ownerAdmissionOpen, true);
        renewal = runtime.renewOwnerLeaseOnce();
        const renewed = await submitted;
        if (expiresDuringRenewal) {
          // Exceed renewInterval (5s) + renewTimeout (3s) = 8s to trigger Rule 4 stall close.
          monotonicMs = 14_001;
          assert.equal(runtime.ownerAdmissionOpen, false);
        } else {
          assert.equal(runtime.ownerAdmissionOpen, true);
        }
        if (queuedResult) {
          resolveResponse(renewed);
          await new Promise((resolve) => queueMicrotask(resolve));
        } else {
          resolveResponse(renewed);
        }
        assert.equal(await renewal, true);
        assert.equal(renewals, 1);
        assert.equal(recoveries, expiresDuringRenewal ? 1 : 0);
        assert.equal(runtime.ownerLeaseUsable, true);
        assert.equal(runtime.ownerAdmissionOpen, !expiresDuringRenewal);
      } finally {
        if (renewal !== undefined) {
          rejectResponse(new Error('test cleanup'));
          await renewal;
        }
        await runtime.stop();
      }
    });
  }
}

test('location runtime waits for an in-flight heartbeat before removing the owner lease', async () => {
  const store = testInMemoryLocationStore();
  const timers = [];
  let completeRenewal;
  const leaseStore = {
    claimOwnerLease: store.claimOwnerLease.bind(store),
    readOwnerLease: store.readOwnerLease.bind(store),
    async renewOwnerLease(token, leaseTtlMs, signal) {
      return await new Promise((resolve) => {
        completeRenewal = resolve;
      });
    },
    releaseOwnerLease: store.releaseOwnerLease.bind(store)
  };
  const runtime = new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      authorityStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: leaseStore
    },
    ownerId: 'owner-a',
    options: {
      ownerLeaseRenewIntervalMs: 100,
      ownerLeaseRenewTimeoutMs: 1_000
    },
    now: () => new Date(0),
    setTimer(callback, delayMs) {
      timers.push({ callback, delayMs });
      return timers.length - 1;
    },
    clearTimer() {}
  });

  await runtime.start(rid('node-a'));
  timers.pop().callback();
  await new Promise((resolve) => setImmediate(resolve));

  let stopped = false;
  const stopping = runtime.stop().then(() => {
    stopped = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(stopped, false);

  completeRenewal({
    kind: 'renewed',
    leaseExpiresAt: new Date(30_000),
    storeNow: new Date(0)
  });
  await stopping;
  assert.deepEqual(await store.readOwnerLease('owner-a'), { kind: 'missing' });
});

test('location runtime does not install a reclaimed lease after stop races with the claim', async () => {
  const store = testInMemoryLocationStore();
  const timers = [];
  let claimCount = 0;
  let completeFreshClaim;
  const released = [];
  const leaseStore = {
    async claimOwnerLease(ownerId, leaseTtlMs, signal) {
      claimCount += 1;
      if (claimCount === 1) {
        return await store.claimOwnerLease(ownerId, leaseTtlMs, signal);
      }
      return await new Promise((resolve) => {
        completeFreshClaim = resolve;
      });
    },
    readOwnerLease: store.readOwnerLease.bind(store),
    async renewOwnerLease(token, leaseTtlMs, signal) {
      await store.releaseOwnerLease(token, signal);
      return { kind: 'stale' };
    },
    async releaseOwnerLease(token, signal) {
      released.push(token);
      return await store.releaseOwnerLease(token, signal);
    }
  };
  const runtime = new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      authorityStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: leaseStore
    },
    ownerId: 'owner-a',
    options: {
      ownerLeaseRenewIntervalMs: 100,
      ownerLeaseRenewTimeoutMs: 1000
    },
    now: () => new Date(0),
    setTimer(callback, delayMs) {
      timers.push({ callback, delayMs });
      return timers.length - 1;
    },
    clearTimer() {}
  });

  await runtime.start(rid('node-a'));
  timers.pop().callback();
  await new Promise((resolve) => setImmediate(resolve));

  const stopping = runtime.stop();
  await new Promise((resolve) => setImmediate(resolve));
  completeFreshClaim(await store.claimOwnerLease('owner-a', 30_000));
  await stopping;

  assert.equal(runtime.isStarted, false);
  assert.equal(runtime.currentOwnerToken, undefined);
  assert.deepEqual(await store.readOwnerLease('owner-a'), { kind: 'missing' });
  assert.deepEqual(released, [{ ownerId: 'owner-a', leaseGeneration: 2n }]);
});

test('owner cleanup ends the heartbeat so stop leaves no owner lease (#4902)', async () => {
  // Host shutdown runs owner cleanup, then disposes transports, then stops the runtime.
  // A 10 ms heartbeat fires several times in that window.
  const store = testInMemoryLocationStore();
  const runtime = new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      authorityStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: store
    },
    ownerId: 'owner-4902',
    options: { ownerLeaseRenewIntervalMs: 10 }
  });

  await runtime.start(rid('node-4902'));
  await runtime.cleanupOwner();
  await new Promise((resolve) => setTimeout(resolve, 50));
  await runtime.stop();

  assert.deepEqual(await store.readOwnerLease('owner-4902'), { kind: 'missing' });
});

test('location runtime stamps owner id, reports stale ownership, and removes rows on stop', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const oldOwner = runtimeFor(store, { ownerId: 'owner-a' });
  const newOwner = runtimeFor(store, { ownerId: 'owner-b' });
  const lost = [];
  oldOwner.addOwnershipLostHandler((event) => lost.push(event));

  await oldOwner.start(rid('node-a'));
  await newOwner.start(rid('node-b'));

  const claimed = await oldOwner.writeActor(
    actor('ignored', 0n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(claimed.status, internal.ZLinkLocationWriteStatus.Stored);
  assert.equal(
    (await store.resolveActor({ meshName: 'play', actorId: 'actor-1' })).ownerId,
    'owner-a'
  );

  const takeover = await newOwner.writeActor(
    actor('ignored', 0n),
    internal.ZLinkLocationWriteIntent.Takeover
  );
  assert.equal(takeover.status, internal.ZLinkLocationWriteStatus.Stored);

  const stale = await oldOwner.writeActor(
    actor('ignored', claimed.generation),
    internal.ZLinkLocationWriteIntent.Renew
  );
  assert.equal(stale.status, internal.ZLinkLocationWriteStatus.IgnoredStale);
  assert.equal(lost.length, 1);
  assert.equal(lost[0].kind, internal.ZLinkLocationKind.Actor);

  await oldOwner.writeSpot(spot('ignored', 'spot-1'), internal.ZLinkLocationWriteIntent.NewClaim);
  await oldOwner.writeMeshNode(
    {
      ...placementDescriptor('node-a', 'Player', 100, 0, 0),
      ownerId: 'ignored',
      leaseGeneration: 0n
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  await oldOwner.stop();

  assert.deepEqual(await store.readOwnerLease('owner-a'), { kind: 'missing' });
  assert.equal((await store.listMeshNodes('play')).items.length, 1);
  assert.notEqual(await store.resolveSpot({ meshName: 'play', spotId: 'spot-1' }), undefined);
});

test('location runtime exposes owner cleanup failure instead of completing stop successfully', async () => {
  const store = testInMemoryLocationStore();
  const failingLocationStore = {
    async removeAllByOwner() {
      throw new Error('owner rows unavailable');
    }
  };
  const runtime = runtimeFor(store, { locationStore: failingLocationStore });
  await runtime.start(rid('node-a'));

  await assert.rejects(() => runtime.stop(), /owner rows unavailable/);
  assert.match(runtime.lastError, /owner rows unavailable/);
});

test('location stop joins the pending owner cleanup and a later call can retry failure', async (t) => {
  const store = testInMemoryLocationStore();
  const failure = new Error('owner sweep failed');
  let failSweep;
  const sweep = new Promise((_resolve, reject) => { failSweep = reject; });
  const removeAllByOwner = t.mock.fn(async () => {});
  removeAllByOwner.mock.mockImplementationOnce(() => sweep);
  const runtime = runtimeFor(store, { locationStore: { removeAllByOwner } });
  await runtime.start(rid('node-a'));

  const cleanup = runtime.cleanupOwner();
  const stopSignal = AbortSignal.abort(new Error('stop deadline expired'));
  assert.equal(runtime.cleanupOwner(stopSignal), cleanup);
  const stopping = runtime.stop(stopSignal);
  const terminals = Promise.allSettled([cleanup, stopping]);
  failSweep(failure);
  const [cleaned, stopped] = await terminals;
  assert.equal(cleaned.status, 'rejected');
  assert.equal(cleaned.reason.cause, failure);
  assert.equal(stopped.status, 'rejected');
  assert.equal(stopped.reason, cleaned.reason);
  assert.equal(removeAllByOwner.mock.callCount(), 1);

  await runtime.stop();
  await runtime.cleanupOwner();
  assert.equal(removeAllByOwner.mock.callCount(), 2);
  assert.equal((await store.readOwnerLease(runtime.ownerId)).kind, 'missing');
});

for (const fails of [false, true]) {
  test(`location owner cleanup removes caller listeners after ${fails ? 'failure' : 'success'}`, async () => {
    const entered = deferred();
    const settle = deferred();
    const failure = new Error('owner sweep failed');
    const runtime = runtimeFor(testInMemoryLocationStore(), {
      locationStore: {
        async removeAllByOwner(_owner, signal) {
          entered.resolve(signal);
          await settle.promise;
          if (fails) throw failure;
        }
      }
    });
    await runtime.start(rid('node-a'));
    const starter = new AbortController();
    const joining = new AbortController();
    const cancelled = new AbortController();
    const alreadyCancelled = AbortSignal.abort(createAbortError());
    const cleanup = runtime.cleanupOwner(starter.signal);
    const terminal = Promise.allSettled([cleanup]);
    const storeSignal = await entered.promise;
    let pending;
    try {
      assert.equal(runtime.cleanupOwner(joining.signal), cleanup);
      assert.equal(runtime.cleanupOwner(joining.signal), cleanup);
      assert.equal(runtime.cleanupOwner(cancelled.signal), cleanup);
      assert.equal(runtime.cleanupOwner(alreadyCancelled), cleanup);
      cancelled.abort(createAbortError());
      assert.equal(storeSignal.aborted, false);
      pending = [starter.signal, joining.signal, alreadyCancelled].map(
        signal => getEventListeners(signal, 'abort').length
      );
    } finally {
      settle.resolve();
      await terminal;
    }
    const [result] = await terminal;
    if (fails) assert.equal(result.reason.cause, failure);
    else {
      assert.equal(result.status, 'fulfilled');
      assert.equal(runtime.cleanupOwner(joining.signal), cleanup);
    }
    for (const signal of [starter.signal, joining.signal, cancelled.signal, alreadyCancelled]) {
      assert.equal(getEventListeners(signal, 'abort').length, 0);
    }
    joining.abort(createDeadlineExceededError());
    assert.equal(storeSignal.aborted, false);
    assert.deepEqual(pending, [1, 1, 0], 'one abort listener per live caller');
  });
}

test('location owner cleanup rejects an expired deadline and lets a live caller start the next attempt', async (t) => {
  const store = testInMemoryLocationStore();
  const entered = deferred();
  const settle = deferred();
  const removeAllByOwner = t.mock.fn(async () => {});
  removeAllByOwner.mock.mockImplementationOnce(async (_owner, signal) => {
    entered.resolve(signal);
    await settle.promise;
    signal.throwIfAborted();
  });
  const releaseOwnerLease = t.mock.method(store, 'releaseOwnerLease');
  const runtime = runtimeFor(store, { locationStore: { removeAllByOwner } });
  await runtime.start(rid('node-a'));
  const live = new AbortController();
  const deadline = createDeadlineExceededError('Shutdown deadline exceeded.');
  const expired = AbortSignal.abort(deadline);
  const cleanup = runtime.cleanupOwner(live.signal);
  const storeSignal = await entered.promise;
  const stopping = runtime.stop(expired);
  const terminals = Promise.allSettled([cleanup, stopping]);
  const storeAbortReason = storeSignal.reason;
  settle.resolve();
  const [cleaned, stopped] = await terminals;
  assert.equal(storeAbortReason, deadline, 'an already expired stop joins and cancels the active Store call');
  assert.equal(cleaned.reason.cause, deadline);
  assert.equal(stopped.reason, cleaned.reason);
  assert.equal(getEventListeners(expired, 'abort').length, 0);

  await assert.rejects(runtime.cleanupOwner(expired), error => error.cause === deadline);
  assert.equal(removeAllByOwner.mock.callCount(), 1);
  assert.equal(releaseOwnerLease.mock.callCount(), 0);
  assert.equal(live.signal.aborted, false);
  await runtime.cleanupOwner(live.signal);
  assert.equal(removeAllByOwner.mock.callCount(), 2);
  assert.equal(releaseOwnerLease.mock.callCount(), 1);
  assert.equal((await store.readOwnerLease(runtime.ownerId)).kind, 'missing');
});

test('location runtime emits row events and resolvers emit resolve misses', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const events = [];
  const sink = {
    peerRowUpdated(key, row) {
      events.push(['peer-updated', key, row]);
    },
    peerRowRemoved(key) {
      events.push(['peer-removed', key]);
    },
    desiredSetChanged(change) {
      events.push(['desired', change]);
    },
    spotRowUpdated(key, row) {
      events.push(['spot-updated', key, row]);
    },
    spotRowRemoved(key) {
      events.push(['spot-removed', key]);
    },
    spotResolveMiss(key) {
      events.push(['spot-miss', key]);
    },
    actorRowUpdated(key, row) {
      events.push(['actor-updated', key, row]);
    },
    actorRowRemoved(key) {
      events.push(['actor-removed', key]);
    },
    actorResolveMiss(key) {
      events.push(['actor-miss', key]);
    },
    routeRowUpdated(key, row) {
      events.push(['route-updated', key, row]);
    },
    routeRowRemoved(key) {
      events.push(['route-removed', key]);
    },
    routeResolveMiss(key) {
      events.push(['route-miss', key]);
    }
  };
  const runtime = runtimeFor(store, { ownerId: 'owner-a', events: sink });

  await runtime.start(rid('node-a'));
  const claimed = await runtime.writeActor(
    actor('', 0n),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(events[0][0], 'actor-updated');
  assert.equal(events[0][2].ownerId, 'owner-a');
  assert.equal('generation' in events[0][2], false);

  await runtime.removeActor({ meshName: 'play', actorId: 'actor-1' }, claimed.generation);
  assert.equal(events[1][0], 'actor-removed');

  const resolvers = resolversFor(store, sink);
  assert.equal(await resolvers.resolveActorSpotHandle('play', 'missing'), undefined);
  assert.equal(events[2][0], 'actor-miss');
  assert.equal(events[2][1].actorId, 'missing');
});

test('location runtime uses the contract default page size when no override is supplied', async () => {
  const store = testInMemoryLocationStore();
  const pages = [];
  for (const methodName of ['listSpots', 'listActors', 'listRoutes']) {
    store[methodName] = async (_filter, page) => {
      pages.push(page.pageSize);
      return { items: [] };
    };
  }
  const runtime = runtimeFor(store);
  await runtime.listSpotLocations({});
  await runtime.listActorLocations({});
  await runtime.listRouteLocations({});
  assert.deepEqual(pages, [100, 100, 100]);
});

test('location runtime applies listPageSize when callers omit a page size', async () => {
  const store = testInMemoryLocationStore();
  const pages = [];
  for (const methodName of ['listSpots', 'listActors', 'listRoutes']) {
    const original = store[methodName].bind(store);
    store[methodName] = (filter, page, signal) => {
      pages.push({ methodName, page });
      return original(filter, page, signal);
    };
  }
  const runtime = runtimeFor(store, { locationOptions: { listPageSize: 37 } });

  await runtime.listSpotLocations({});
  await runtime.listActorLocations({}, { continuationToken: 'next' });
  const explicitPage = { pageSize: 5 };
  await runtime.listRouteLocations({}, explicitPage);

  assert.deepEqual(pages, [
    { methodName: 'listSpots', page: { pageSize: 37 } },
    { methodName: 'listActors', page: { continuationToken: 'next', pageSize: 37 } },
    { methodName: 'listRoutes', page: { pageSize: 5 } }
  ]);
  assert.equal(pages[2].page, explicitPage);
});

test('location resolver filters exact actor capacity before weighted placement', async () => {
  const store = testInMemoryLocationStore();
  const descriptors = [
    placementDescriptor('node-z', 'Player', 1, 0, 0),
    placementDescriptor('node-a', 'Player', 1, 0, 0),
    placementDescriptor('node-full', 'Player', 10_000, 1, 0),
    placementDescriptor('node-other', 'Other', 10_000, 0, 0)
  ];
  for (const descriptor of descriptors) {
    const claimed = await store.claimOwnerLease(descriptor.ownerId, 30_000);
    descriptor.leaseGeneration = claimed.token.leaseGeneration;
  }
  const resolver = resolversFor(store, undefined, store, {
    async listMeshNodes() {
      return { items: descriptors };
    }
  });

  assert.equal(
    String(await resolver.selectActorPlacement('play', 'Player', 'node-source')),
    'node-z'
  );
  assert.equal(
    String(await resolver.selectActorPlacement('play', 'Player', 'node-source')),
    'node-a'
  );
  assert.equal(String(await resolver.selectActorPlacement('play', 'Player', 'node-z')), 'node-a');
});

test('descriptor target selection excludes an expired owner and continues with the live owner', async () => {
  let nowMs = Date.UTC(2026, 6, 3, 0, 0, 0);
  const store = testInMemoryLocationStore(() => new Date(nowMs));
  const expired = await ownedPlacementDescriptor(store, 'owner-expired', 'node-expired', 100);
  nowMs += 100;
  const live = await ownedPlacementDescriptor(store, 'owner-live', 'node-live', 100);
  const resolvers = resolversFor(store, undefined, store, {
    async listMeshNodes() {
      return { items: [expired, live] };
    }
  });

  assert.equal(
    String(await resolvers.selectActorPlacement('play', 'Player', 'node-source')),
    String(live.rid)
  );
  assert.equal(
    String((await resolvers.resolveEntrySpotNode(expired.entrySpotId, ['play'])).nodeRid),
    String(live.rid)
  );
});

test('descriptor target selection rejects a Found owner lease without expiry', async () => {
  const nowMs = Date.UTC(2026, 6, 3, 0, 0, 0);
  const store = testInMemoryLocationStore(() => new Date(nowMs));
  const descriptor = await ownedPlacementDescriptor(store, 'owner-corrupt', 'node-corrupt', 100);
  const locationStore = {
    async listMeshNodes() {
      return { items: [descriptor] };
    }
  };
  const corruptLeaseStore = {
    async readOwnerLease(ownerId, signal) {
      const found = await store.readOwnerLease(ownerId, signal);
      assert.equal(found.kind, 'found');
      return { ...found, leaseExpiresAt: undefined };
    }
  };

  await assert.rejects(() => {
    const resolvers = resolversFor(store, undefined, corruptLeaseStore, locationStore);
    return resolvers.selectActorPlacement('play', 'Player', 'node-source');
  });
  await assert.rejects(() => {
    const resolvers = resolversFor(store, undefined, corruptLeaseStore, locationStore);
    return resolvers.resolveEntrySpotNode(descriptor.entrySpotId, ['play']);
  });
});

async function ownedPlacementDescriptor(store, ownerId, nodeRid, leaseTtlMs) {
  const claimed = await store.claimOwnerLease(ownerId, leaseTtlMs);
  assert.equal(claimed.kind, 'claimed');
  if (claimed.kind !== 'claimed') throw new Error('owner lease claim failed');
  return {
    ...placementDescriptor(nodeRid, 'Player', 100, 0, 0),
    entrySpotId: 'play-entry-00000000-0000-4000-8000-000000000441',
    ownerId,
    leaseGeneration: claimed.token.leaseGeneration
  };
}

function placementDescriptor(nodeRid, stableType, placementWeight, active, reserved) {
  return {
    meshName: 'play',
    rid: rid(nodeRid),
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    endpoint: `tcp://${nodeRid}`,
    objectRole: framework.ZLinkObjectRole.Server,
    placementWeight,
    populationCapacity: {
      actors: { active, reserved, limit: 1 },
      spots: { active: 0, reserved: 0, limit: 1 },
      spotTypes: []
    },
    activationConcurrency: { active: 0, limit: 1 },
    channelWeights: {},
    applicationVersion: 1n,
    spotTypes: [],
    objectCapabilities: [
      {
        objectKind: 'actor',
        stableType,
        policy: 'disabled',
        hasSnapshotAdapter: false,
        limit: 0
      }
    ],
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'test',
    ownerId: nodeRid,
    leaseGeneration: 1n,
    updatedAt: new Date()
  };
}

test('descriptor queries require the exact owner lease generation', async () => {
  let nowMs = Date.UTC(2026, 6, 3, 0, 0, 0);
  const store = testLocationStoreRepository(
    new internal.ZLinkInMemoryProviderLocationStore(() => new Date(nowMs)),
    () => new Date(nowMs)
  );
  const first = await store.claimOwnerLease('owner-query-generation', 30_000);
  assert.equal(first.kind, 'claimed');
  nowMs += 30_001;
  const current = await store.claimOwnerLease('owner-query-generation', 30_000);
  assert.equal(current.kind, 'claimed');
  assert.notEqual(first.token.leaseGeneration, current.token.leaseGeneration);
  const stale = {
    ...placementDescriptor('stale-node', 'Player', 100, 0, 0),
    ownerId: current.token.ownerId,
    leaseGeneration: first.token.leaseGeneration
  };
  const valid = {
    ...stale,
    rid: rid('valid-node'),
    leaseGeneration: current.token.leaseGeneration
  };
  const runtime = runtimeFor(store, {
    locationStore: {
      async listMeshNodes() {
        return { items: [stale, valid] };
      }
    },
    monotonicNowMs: () => nowMs
  });

  assert.deepEqual(
    (await runtime.listLiveMeshNodes('play')).map((row) => row.rid),
    [valid.rid]
  );
  assert.deepEqual(
    (await runtime.listMeshNodeDescriptors('play')).items.map((row) => row.rid),
    [valid.rid]
  );
  const topology = await runtime.listTopology({ meshName: 'play' });
  assert.equal(
    topology.items.find((row) => row.nodeRid === stale.rid).state,
    framework.ZLinkLocationTopologyState.Lost
  );
  assert.equal(
    topology.items.find((row) => row.nodeRid === valid.rid).state,
    framework.ZLinkLocationTopologyState.Ready
  );
  const summary = (await runtime.listServiceSummaries({ meshName: 'play' })).items[0];
  assert.equal(summary.totalCount, 2);
  assert.equal(summary.readyCount, 1);
  assert.equal(summary.stoppedCount, 1);
});

test('location readiness returns false when ready state is missing or query fails', async () => {
  const ready = new internal.DefaultZLinkLocationReadiness({
    async listTopology(filter) {
      assert.equal(filter.meshName, 'play');
      assert.equal(filter.role, undefined);
      assert.equal(filter.kind, undefined);
      assert.equal(filter.state, framework.ZLinkLocationTopologyState.Ready);
      return { items: [{ nodeRid: rid('node-a') }] };
    }
  });
  assert.equal(
    await ready.isPeerReady('play', framework.ZLinkLocationRole.Router, rid('node-a')),
    true
  );

  const notReady = new internal.DefaultZLinkLocationReadiness({
    async listTopology() {
      return { items: [] };
    }
  });
  assert.equal(await notReady.isPeerReady('play', framework.ZLinkLocationRole.Router), false);

  const unknown = new internal.DefaultZLinkLocationReadiness({
    async listTopology() {
      throw new Error('store unavailable');
    }
  });
  assert.equal(await unknown.isPeerReady('play', framework.ZLinkLocationRole.Router), false);
});

test('location lifecycle claims before activation and loser never activates', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const nodeA = await lifecycleNode(store, 'owner-a', 'node-a');
  const nodeB = await lifecycleNode(store, 'owner-b', 'node-b');
  let activatedB = 0;

  const winner = await nodeA.lifecycle.executeActorClaimThenActivate(
    'player',
    'actor-1',
    rid('node-a'),
    undefined,
    async () => {
      const row = await store.resolveActor({ meshName: 'play', actorId: 'actor-1' });
      assert.equal(row.ownerId, 'owner-a');
      return 'instance-a';
    }
  );
  assert.equal(winner.activated, 'instance-a');
  assert.equal(winner.existingLocation, undefined);

  const loser = await nodeB.lifecycle.executeActorClaimThenActivate(
    'player',
    'actor-1',
    rid('node-b'),
    undefined,
    async () => {
      activatedB++;
      return 'instance-b';
    }
  );
  assert.equal(loser.activated, undefined);
  assert.equal(activatedB, 0);
  assert.equal(loser.existingLocation.ownerNodeRid.toHex(), rid('node-a').toHex());
  assert.equal(loser.existingLocation.ownerId, 'owner-a');
});

test('location lifecycle already-owned claim does not activate a second instance', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const node = await lifecycleNode(store, 'owner-a', 'node-a');

  const first = await node.lifecycle.executeActorClaimThenActivate(
    'player',
    'actor-1',
    rid('node-a'),
    undefined,
    async () => 'instance-a'
  );
  assert.equal(first.activated, 'instance-a');

  let secondActivated = 0;
  const second = await node.lifecycle.executeActorClaimThenActivate(
    'player',
    'actor-1',
    rid('node-a'),
    undefined,
    async () => {
      secondActivated += 1;
      throw new Error('duplicate activation');
    }
  );

  assert.equal(second.activated, undefined);
  assert.equal(second.existingLocation, undefined);
  assert.equal(secondActivated, 0);
  assert.equal(node.lifecycle.ownsActor('player', 'actor-1'), true);
  assert.notEqual(await store.resolveActor({ meshName: 'play', actorId: 'actor-1' }), undefined);
});

test('location lifecycle rolls failed activation back and renews the claimed Actor ref', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  await liveUserSpotAuthority(store, 'play', 'spot-1', 7n);

  const node = await lifecycleNode(store, 'owner-a', 'node-a');

  await assert.rejects(
    () =>
      node.lifecycle.executeActorClaimThenActivate(
        'player',
        'actor-1',
        rid('node-a'),
        undefined,
        async () => {
          throw new Error('factory failed');
        }
      ),
    /factory failed/
  );
  assert.equal(await store.resolveActor({ meshName: 'play', actorId: 'actor-1' }), undefined);

  const claim = await node.lifecycle.claimActor('player', 'actor-1', rid('node-a'));
  assert.equal(claim.status, internal.ZLinkActorClaimStatus.Claimed);
  const claimed = await store.resolveActor({ meshName: 'play', actorId: 'actor-1' });
  assert.ok(claimed);
  assert.equal('generation' in claimed, false);
  assert.ok(claim.generation > 0n);

  await node.lifecycle.setActorRef(
    'player',
    'actor-1',
    {
      nodeRid: rid('node-a'),
      actorId: 'actor-1',
      objectGeneration: 1n,
      meshName: 'play'
    },
    3n
  );
  const current = await store.resolveActor({ meshName: 'play', actorId: 'actor-1' });
  assert.deepEqual(current.actorRef, {
    nodeRid: rid('node-a'),
    actorId: 'actor-1',
    objectGeneration: 1n,
    meshName: 'play'
  });
  assert.equal(current.ownerNodeGeneration, 3n);
  assert.equal('generation' in current, false);
});

test('location lifecycle deactivates stale hosted actor and protects new owner row', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  await liveUserSpotAuthority(store, 'play', 'spot-1', 7n);

  const nodeA = await lifecycleNode(store, 'owner-a', 'node-a');
  const nodeB = await lifecycleNode(store, 'owner-b', 'node-b');
  let deactivated = 0;

  const claim = await nodeA.lifecycle.claimActor('player', 'actor-1', rid('node-a'), async () => {
    deactivated++;
  });
  assert.equal(claim.status, internal.ZLinkActorClaimStatus.Claimed);

  const takeover = await nodeB.runtime.writeActor(
    actor('ignored', 0n),
    internal.ZLinkLocationWriteIntent.Takeover
  );
  assert.equal(takeover.status, internal.ZLinkLocationWriteStatus.Stored);

  await assert.rejects(
    () =>
      nodeA.lifecycle.setActorRef(
        'player',
        'actor-1',
        { nodeRid: rid('node-a'), actorId: 'actor-1', objectGeneration: 1n, meshName: 'play' },
        3n
      ),
    /renewal.*rejected/i
  );
  await Promise.resolve();
  assert.equal(deactivated, 1);
  assert.equal(nodeA.lifecycle.ownsActor('player', 'actor-1'), false);

  await nodeA.lifecycle.releaseActor('player', 'actor-1');
  const row = await store.resolveActor({ meshName: 'play', actorId: 'actor-1' });
  assert.equal(row.ownerId, 'owner-b');
});

test('location lifecycle reports source actor cleanup failure without resubmitting release', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const node = await lifecycleNode(store, 'owner-a', 'node-a');
  await node.lifecycle.claimActor('player', 'actor-retry', rid('node-a'));
  const failure = new Error('store release failure');
  let attempts = 0;
  node.runtime.removeActor = async () => {
    attempts += 1;
    throw failure;
  };

  await assert.rejects(
    node.lifecycle.releaseActor('player', 'actor-retry'),
    (error) => error === failure
  );

  assert.equal(attempts, 1);
  assert.equal(node.lifecycle.ownsActor('player', 'actor-retry'), true);
  assert.equal(
    (await store.resolveActor({ meshName: 'play', actorId: 'actor-retry' })).ownerId,
    'owner-a'
  );
});

test('location lifecycle releases placement Actor authority for the exact native ref', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const runtime = runtimeFor(store, { ownerId: 'owner-a' });
  await runtime.start(rid('node-a'));
  const ownerToken = runtime.currentOwnerToken;
  assert.ok(ownerToken);
  let current = {
    kind: 'snapshot',
    storeVersion: { value: 'authority-v1' },
    payload: Buffer.alloc(0),
    objectGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: ownerToken.leaseGeneration,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'play', rid: rid('node-a') },
      descriptorLifecycleGeneration: 1n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(0)
  };
  let deletes = 0;
  const authorityStore = {
    async readAuthority() {
      return current;
    },
    async compareExchangeAuthority(_key, expectedVersion, mutation) {
      assert.equal(expectedVersion.value, 'authority-v1');
      assert.deepEqual(mutation, { kind: 'delete' });
      deletes++;
      current = { kind: 'missing', storeNow: new Date(0) };
      return { kind: 'deleted', storeVersion: { value: 'authority-v2' }, storeNow: new Date(0) };
    }
  };
  const lifecycle = new internal.ZLinkLocationLifecycle(runtime, store, 'play', authorityStore);
  await lifecycle.claimActor('player', 'actor-1', rid('node-a'));
  const actorRef = {
    actorId: 'actor-1',
    objectGeneration: 7n,
    meshName: 'play',
    nodeRid: rid('node-a')
  };
  await lifecycle.setActorRef('player', 'actor-1', actorRef, 1n);

  await lifecycle.releaseActor('player', 'actor-1', actorRef);

  assert.equal(deletes, 1);
  assert.equal(current.kind, 'missing');

  current = {
    kind: 'snapshot',
    storeVersion: { value: 'authority-v3' },
    payload: Buffer.alloc(0),
    objectGeneration: actorRef.objectGeneration,
    authorityOwnerGeneration: 12n,
    ownerId: ownerToken.ownerId,
    ownerLeaseGeneration: ownerToken.leaseGeneration + 1n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'play', rid: rid('node-a') },
      descriptorLifecycleGeneration: 1n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(0)
  };
  await lifecycle.releaseActor('player', 'actor-1', actorRef);
  assert.equal(deletes, 1);
  await runtime.stop();
});

test('location lifecycle durably closes an exact Ready Instance before deleting its authority', async () => {
  const locationStore = testInMemoryLocationStore();
  const runtime = runtimeFor(locationStore, { ownerId: 'owner-a' });
  const ownerLeaseGeneration = 5n;
  const payload = internal.encodeServiceInstanceAuthorityPayload({
    state: 'ready',
    stableType: 'Room',
    spotId: 'room-1',
    ownerId: 'owner-a',
    ownerLeaseGeneration,
    ownerMeshName: 'play',
    ownerNodeRid: 'node-a',
    ownerNodeGeneration: 3n
  });
  let current = {
    kind: 'snapshot',
    storeVersion: { value: 'authority-v1' },
    payload,
    objectGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerId: 'owner-a',
    ownerLeaseGeneration,
    allocation: {
      state: 'active',
      objectKind: 'instance_spot',
      stableType: 'Room',
      descriptor: { meshName: 'play', rid: rid('node-a') },
      descriptorLifecycleGeneration: 3n,
      capacity: { actors: 0, spots: 1 }
    },
    storeNow: new Date(0)
  };
  const mutations = [];
  let authorityVersion = 1;
  const authorityStore = {
    async readAuthority() {
      return current;
    },
    async compareExchangeAuthority(_key, expectedVersion, mutation) {
      mutations.push({ expectedVersion: expectedVersion.value, mutation });
      if (mutation.kind === 'put') {
        authorityVersion++;
        current = {
          ...current,
          storeVersion: { value: `authority-v${authorityVersion}` },
          payload: mutation.payload
        };
        return { ...current, kind: 'stored' };
      }
      authorityVersion++;
      current = { kind: 'missing', storeNow: new Date(0) };
      return {
        kind: 'deleted',
        storeVersion: { value: `authority-v${authorityVersion}` },
        storeNow: new Date(0)
      };
    }
  };
  const invalidated = [];
  const lifecycle = new internal.ZLinkLocationLifecycle(
    runtime,
    locationStore,
    'play',
    authorityStore,
    undefined,
    (spotId) => invalidated.push(String(spotId))
  );
  lifecycle.trackInstanceSpot({
    meshName: 'play',
    spotId: 'room-1',
    stableType: 'Room',
    nodeRid: rid('node-a'),
    nodeGeneration: 3n,
    objectGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerId: 'owner-a',
    ownerLeaseGeneration,
    storeVersion: 'authority-v1'
  });

  let commits = 0;
  const firstClosing = await lifecycle.beginInstanceSpotClosing('play', 'room-1', () => {
    commits++;
  });
  assert.notEqual(firstClosing, undefined);
  assert.equal(commits, 1);
  assert.equal(internal.decodeServiceInstanceAuthorityPayload(current.payload).state, 'closing');
  assert.deepEqual(invalidated, []);
  assert.equal(mutations[0].expectedVersion, 'authority-v1');
  assert.equal(mutations[0].mutation.generationTransition, 'preserve');

  // Spot messaging §7 step 3: the Close operation releases the authority through the
  // exact Closing fence it committed; a later release of the same Spot is a no-op.
  await firstClosing.release();
  assert.equal(mutations[1].expectedVersion, 'authority-v2');
  assert.deepEqual(mutations[1].mutation, { kind: 'delete' });
  assert.equal(current.kind, 'missing');
  assert.deepEqual(invalidated, ['room-1']);
  assert.equal(
    await lifecycle.beginInstanceSpotClosing('play', 'room-1', () => {
      commits++;
    }),
    undefined
  );
  assert.equal(commits, 1);
  await lifecycle.releaseSpot('play', 'room-1');
  assert.equal(mutations.length, 2);
});

test('location lifecycle ignores an old Instance generation release after authority replacement', async () => {
  const locationStore = testInMemoryLocationStore();
  const runtime = runtimeFor(locationStore, { ownerId: 'owner-a' });
  let deletes = 0;
  const authorityStore = {
    async readAuthority() {
      return {
        kind: 'snapshot',
        storeVersion: { value: 'authority-v2' },
        payload: Buffer.alloc(0),
        objectGeneration: 8n,
        authorityOwnerGeneration: 12n,
        ownerId: 'owner-b',
        ownerLeaseGeneration: 6n,
        allocation: {
          state: 'active',
          objectKind: 'instance_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', rid: rid('node-b') },
          descriptorLifecycleGeneration: 4n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date(0)
      };
    },
    async compareExchangeAuthority(_key, _expectedVersion, mutation) {
      if (mutation.kind === 'delete') {
        return {
          kind: 'conflict',
          current: await this.readAuthority(),
          storeNow: new Date(0)
        };
      }
      return { kind: 'stored', storeVersion: { value: 'authority-v3' }, storeNow: new Date(0) };
    }
  };
  const lifecycle = new internal.ZLinkLocationLifecycle(
    runtime,
    locationStore,
    'play',
    authorityStore
  );
  lifecycle.trackInstanceSpot({
    meshName: 'play',
    spotId: 'room-1',
    stableType: 'Room',
    nodeRid: rid('node-a'),
    nodeGeneration: 3n,
    objectGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    storeVersion: 'authority-v1'
  });

  await lifecycle.releaseSpot('play', 'room-1', 7n);
  assert.equal(deletes, 0);
});

test('location lifecycle claims spots and binds actor session routes with takeover', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const nodeA = await lifecycleNode(store, 'owner-a', 'node-a');
  const nodeB = await lifecycleNode(store, 'owner-b', 'node-b');

  const spotStatus = await nodeA.lifecycle.claimSpot(
    'play',
    'spot-1',
    'game',
    rid('node-a'),
    framework.ZLinkSpotKind.User,
    5n,
    2n
  );
  assert.equal(spotStatus, internal.ZLinkLocationWriteStatus.Stored);
  assert.equal(
    (await store.resolveSpot({ meshName: 'play', spotId: 'spot-1' })).ownerId,
    'owner-a'
  );

  await nodeA.lifecycle.releaseSpot('play', 'spot-1');
  assert.equal(await store.resolveSpot({ meshName: 'play', spotId: 'spot-1' }), undefined);

  const sessionRid = rid('session-1');
  const routeKey = sessionRid.toHex();
  await nodeA.lifecycle.bindActorSessionRoute(sessionRid, 'actor-1', rid('node-a'));
  assert.equal(
    (await store.resolveRoute({ routeKind: internal.ZLinkRouteKind.ActorSession, routeKey }))
      .ownerId,
    'owner-a'
  );

  await nodeB.lifecycle.bindActorSessionRoute(sessionRid, 'actor-1', rid('node-b'));
  const rebound = await store.resolveRoute({
    routeKind: internal.ZLinkRouteKind.ActorSession,
    routeKey
  });
  assert.equal(rebound.ownerId, 'owner-b');
  assert.equal(rebound.ownerNodeRid.toHex(), rid('node-b').toHex());

  await nodeB.lifecycle.removeActorSessionRoute(sessionRid);
  assert.equal(
    await store.resolveRoute({ routeKind: internal.ZLinkRouteKind.ActorSession, routeKey }),
    undefined
  );
});

test('store location resolvers seed reusable SpotHandle snapshots from live rows', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  await liveUserSpotAuthority(store, 'play', 'spot-1', 7n);

  const node = await lifecycleNode(store, 'owner-a', 'node-a', 'play');
  const resolvers = resolversFor(store);
  let spotResolveCount = 0;
  const resolveSpot = store.resolveSpot.bind(store);
  store.resolveSpot = (key, signal) => {
    spotResolveCount++;
    return resolveSpot(key, signal);
  };

  assert.equal(
    await node.lifecycle.claimSpot(
      'play',
      'spot-1',
      'game',
      rid('node-a'),
      framework.ZLinkSpotKind.User,
      7n,
      3n
    ),
    internal.ZLinkLocationWriteStatus.Stored
  );
  await node.lifecycle.claimActor('player', 'actor-1', rid('node-a'));
  let actorAddress = await resolvers.resolveActorSpotHandle('play', 'actor-1');
  assert.equal(actorAddress, undefined);

  await node.lifecycle.setActorRef(
    'player',
    'actor-1',
    {
      nodeRid: rid('node-a'),
      actorId: 'actor-1',
      objectGeneration: 1n,
      meshName: 'play'
    },
    3n
  );
  await node.lifecycle.takeoverActorJoinedSpot(
    'player',
    'actor-1',
    { nodeRid: rid('node-a'), actorId: 'actor-1', objectGeneration: 1n, meshName: 'play' },
    'play',
    'spot-1',
    7n,
    11n,
    3n
  );
  actorAddress = await resolvers.resolveActorSpotHandle('play', 'actor-1');
  assert.equal(actorAddress.spotId, 'spot-1');
  const actorTarget = await internal.resolveSpotHandle(actorAddress);
  assert.equal(actorTarget.meshName, 'play');
  assert.equal(actorTarget.spotKind, framework.ZLinkSpotKind.User);

  const firstSpotRef = await resolvers.resolveSpotHandle('play', 'spot-1');
  const secondSpotRef = await resolvers.resolveSpotHandle('play', 'spot-1');
  const firstTarget = await internal.resolveSpotHandle(firstSpotRef);
  assert.equal(firstTarget.meshName, 'play');
  assert.equal(firstTarget.nodeRid, String(rid('node-a')));
  assert.equal(firstTarget.spotKind, framework.ZLinkSpotKind.User);
  assert.equal(secondSpotRef.spotId, 'spot-1');
  assert.equal(spotResolveCount, 1);

  await node.lifecycle.releaseActor('player', 'actor-1');
  await node.lifecycle.releaseSpot('play', 'spot-1');
  await node.runtime.stop();
  resolvers.invalidateSpotRoute('spot-1', 'play');
  resolvers.invalidateActorRoute('actor-1', 'play');
  assert.equal(await resolvers.resolveSpotHandle('play', 'spot-1'), undefined);
  assert.equal(await resolvers.resolveActorSpotHandle('play', 'actor-1'), undefined);
});

test('actor resolver keeps the current Actor route while its enclosing Spot projection changes', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  await liveUserSpotAuthority(store, 'play', 'spot-1', 7n);

  const firstOwner = await lifecycleNode(store, 'owner-a', 'node-a', 'play');
  const successor = await lifecycleNode(store, 'owner-b', 'node-b', 'play');
  const spotId = 'spot-1';
  const actorId = 'actor-1';
  const resolvers = resolversFor(store);

  await firstOwner.lifecycle.claimSpot(
    'play',
    spotId,
    'game',
    rid('node-a'),
    framework.ZLinkSpotKind.User,
    7n,
    3n
  );
  await firstOwner.lifecycle.claimActor('player', actorId, rid('node-a'));
  await firstOwner.lifecycle.setActorRef('player', actorId, {
    nodeRid: rid('node-a'),
    actorId,
    objectGeneration: 5n,
    meshName: 'play'
  });
  await firstOwner.lifecycle.takeoverActorJoinedSpot(
    'player',
    actorId,
    { nodeRid: rid('node-a'), actorId, objectGeneration: 5n, meshName: 'play' },
    'play',
    spotId,
    7n,
    11n,
    3n
  );
  assert.notEqual(await resolvers.resolveActorRef(actorId), undefined);

  const key = authorityKeys.encodeAuthorityKey('user_spot', spotId);
  const currentAuthority = await store.readAuthority(key);
  const movedAuthority = await store.compareExchangeAuthority(key, currentAuthority.storeVersion, {
    kind: 'put',
    generationTransition: 'reincarnate',
    payload: currentAuthority.payload
  });
  assert.equal(movedAuthority.kind, 'stored');
  assert.equal(movedAuthority.objectGeneration, 8n);

  const previousSpot = await store.resolveSpot({ meshName: 'play', spotId });
  await successor.runtime.writeSpot(
    {
      ...previousSpot,
      spotGeneration: 8n,
      ownerNodeRid: rid('node-b'),
      ownerNodeGeneration: 4n
    },
    internal.ZLinkLocationWriteIntent.Takeover
  );
  resolvers.invalidateSpotRoute(spotId, 'play');
  resolvers.invalidateActorRoute(actorId, 'play');

  const perActorMoveResolvers = resolversFor(store);
  const actorDuringPerActorMove = await perActorMoveResolvers.resolveActorRef(actorId);
  assert.equal(String(actorDuringPerActorMove.nodeRid), 'node-a');
  assert.equal(actorDuringPerActorMove.objectGeneration, 5n);
  const actorSpotDuringPerActorMove = await perActorMoveResolvers.resolveActorSpotHandle(
    'play',
    actorId
  );
  const actorSpotTargetDuringPerActorMove = await internal.resolveSpotHandle(
    actorSpotDuringPerActorMove
  );
  assert.equal(actorSpotTargetDuringPerActorMove.nodeRid, 'node-a');
  assert.equal(actorSpotTargetDuringPerActorMove.spotGeneration, 7n);

  await successor.lifecycle.takeoverActorJoinedSpot(
    'player',
    actorId,
    {
      nodeRid: rid('node-b'),
      actorId,
      objectGeneration: 6n,
      meshName: 'play'
    },
    'play',
    spotId,
    8n,
    12n,
    4n
  );
  const current = await resolversFor(store).resolveActorRef(actorId);
  assert.equal(String(current.nodeRid), 'node-b');
  assert.equal(current.objectGeneration, 6n);
});

test('Spot Message Follow invalidates only matching Spot routes and preserves the independent Actor owner route', async () => {
  const fence = {
    spotId: 'spot-follow',
    objectGeneration: 7n,
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 11n,
    ownerLeaseGeneration: 5n
  };
  const spotRow = {
    meshName: 'play',
    spotId: fence.spotId,
    spotGeneration: fence.objectGeneration,
    spotType: 'game',
    ownerNodeRid: fence.targetNodeRid,
    ownerNodeGeneration: fence.targetNodeGeneration,
    spotKind: framework.ZLinkSpotKind.User,
    ownerId: 'owner-a',
    leaseGeneration: fence.ownerLeaseGeneration,
    updatedAt: new Date(0)
  };
  const actorRow = {
    meshName: 'play',
    actorId: 'actor-follow',
    actorType: 'player',
    actorRef: {
      nodeRid: fence.targetNodeRid,
      actorId: 'actor-follow',
      objectGeneration: 2n,
      meshName: 'play'
    },
    ownerNodeRid: fence.targetNodeRid,
    ownerNodeGeneration: fence.targetNodeGeneration,
    spotKind: framework.ZLinkSpotKind.User,
    spotId: fence.spotId,
    spotGeneration: fence.objectGeneration,
    membershipEpoch: 4n,
    ownerId: 'owner-a',
    leaseGeneration: fence.ownerLeaseGeneration,
    updatedAt: new Date(0)
  };
  const directActorRoute = {
    meshName: 'play',
    actorRef: actorRow.actorRef,
    actorType: actorRow.actorType,
    ownerNodeGeneration: fence.targetNodeGeneration,
    ownerId: 'owner-a',
    ownerLeaseGeneration: fence.ownerLeaseGeneration,
    authorityOwnerGeneration: 9n,
    authorityStoreVersion: 'actor-version'
  };
  const resolvers = await cachedFollowRoutes(spotRow, actorRow, directActorRoute);

  assert.equal(
    resolvers.invalidateSpotRouteIfMatches({
      ...fence,
      objectGeneration: 6n
    }),
    false
  );
  assert.equal(resolvers[inspectRuntime]().spotRouteKeys.length, 1);
  assert.equal(resolvers[inspectRuntime]().actorRouteKeys.length, 1);
  assert.equal(resolvers[inspectRuntime]().directActorRouteKeys.length, 1);

  assert.equal(resolvers.invalidateSpotRouteIfMatches(fence), true);
  assert.equal(resolvers[inspectRuntime]().spotRouteKeys.length, 0);
  assert.equal(resolvers[inspectRuntime]().actorRouteKeys.length, 0);
  assert.equal(resolvers[inspectRuntime]().directActorRouteKeys.length, 1);
  assert.deepEqual(
    (await resolvers.resolveDirectActorRoute(actorRow.actorId)).route.actorRef,
    actorRow.actorRef
  );
});

test('store location resolver returns a live remote ActorRef', async () => {
  const store = testInMemoryLocationStore();
  const runtime = runtimeFor(store, { ownerId: 'owner-a' });
  await runtime.start(rid('node-a'));
  const actorRef = {
    nodeRid: rid('node-b'),
    actorId: 'alice',
    objectGeneration: 9n,
    meshName: 'play'
  };
  await runtime.writeActor(
    {
      ...actor('owner-a', 0n),
      actorId: 'alice',
      actorRef,
      ownerNodeRid: rid('node-b'),
      ownerNodeGeneration: 1n,
      spotId: 'play-entry-node-b',
      spotGeneration: 1n,
      membershipEpoch: 1n
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );

  assert.deepEqual(await resolversFor(store).resolveActorRef('alice'), actorRef);
  await runtime.stop();
});

test('Actor Message Follow invalidation preserves a newer cached owner fence', async () => {
  const route = {
    meshName: 'play',
    actorRef: {
      nodeRid: rid('node-new'),
      actorId: 'alice',
      objectGeneration: 9n,
      meshName: 'play'
    },
    actorType: 'player',
    ownerNodeGeneration: 11n,
    ownerId: 'owner-new',
    ownerLeaseGeneration: 13n,
    authorityOwnerGeneration: 17n,
    authorityStoreVersion: 'v2'
  };
  const resolver = await cachedFollowRoutes(
    undefined,
    {
      ...actor('owner-new', 9n),
      actorId: 'alice',
      actorRef: route.actorRef,
      ownerNodeRid: route.actorRef.nodeRid,
      ownerNodeGeneration: 11n,
      leaseGeneration: 13n
    },
    route
  );

  assert.equal(
    resolver.invalidateActorRouteIfMatches({
      actorId: 'alice',
      objectGeneration: 8n,
      targetNodeRid: 'node-old',
      targetNodeGeneration: 7n,
      authorityOwnerGeneration: 5n,
      ownerLeaseGeneration: 3n
    }),
    false
  );
  assert.equal(resolver[inspectRuntime]().directActorRouteKeys.includes('alice'), true);
  assert.equal(resolver[inspectRuntime]().actorRouteKeys.includes('play\0alice'), true);

  assert.equal(
    resolver.invalidateActorRouteIfMatches({
      actorId: 'alice',
      objectGeneration: 9n,
      targetNodeRid: 'node-new',
      targetNodeGeneration: 11n,
      authorityOwnerGeneration: 17n,
      ownerLeaseGeneration: 13n
    }),
    true
  );
  assert.equal(resolver[inspectRuntime]().directActorRouteKeys.includes('alice'), false);
  assert.equal(resolver[inspectRuntime]().actorRouteKeys.includes('play\0alice'), false);
});

test('location spot route resolver bridges internal routed transport', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const node = await lifecycleNode(store, 'owner-a', 'node-a', 'play');
  const resolver = new internal.ZLinkLocationSpotRouteResolver(resolversFor(store), ['play']);

  await node.lifecycle.claimSpot(
    'play',
    'spot-1',
    'game',
    rid('node-a'),
    framework.ZLinkSpotKind.User,
    7n,
    3n
  );
  const address = await resolver.resolve('spot-1');
  assert.equal(address.routerChannelId, 'play');
  assert.equal(address.targetNodeRid.toHex(), rid('node-a').toHex());
  assert.equal(address.spotId, 'spot-1');
  assert.equal(address.spotKind, framework.ZLinkSpotKind.User);

  await node.lifecycle.releaseActor('player', 'actor-1');
  await node.lifecycle.releaseSpot('play', 'spot-1');
  await node.runtime.stop();
  resolver.invalidate('spot-1');
  await assert.rejects(
    () => resolver.resolve('spot-1'),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
});

test('location spot route resolver reads a local activation when the store row is not yet visible', async () => {
  const store = testInMemoryLocationStore();
  const local = {
    routerChannelId: 'play',
    targetNodeRid: rid('node-local'),
    spotId: 'spot-local',
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 8n
  };
  const resolver = new internal.ZLinkLocationSpotRouteResolver(
    resolversFor(store),
    ['play'],
    (meshName) => meshName,
    (spotId) => (spotId === local.spotId ? local : undefined)
  );

  assert.deepEqual(await resolver.resolve(local.spotId), local);
});

test('location resolvers resolve Entry Spots from live MeshNode descriptors', async () => {
  const store = testInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const runtime = runtimeFor(store, { ownerId: 'owner-a' });
  await runtime.start(rid('node-a'));
  const entrySpotId = 'play-entry-00000000-0000-4000-8000-000000000001';
  await runtime.writeMeshNode(
    {
      ...placementDescriptor('node-a', 'Player', 100, 0, 0),
      entrySpotId
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  const resolvers = resolversFor(store);
  const handle = await resolvers.resolveSpotHandle('play', entrySpotId);
  assert.notEqual(handle, undefined);
  const handleTarget = await internal.resolveSpotHandle(handle);
  assert.equal(handleTarget.meshName, 'play');
  assert.equal(handleTarget.nodeRid, String(rid('node-a')));
  assert.equal(handleTarget.spotId, entrySpotId);
  assert.equal(handleTarget.spotKind, framework.ZLinkSpotKind.Entry);

  const resolver = new internal.ZLinkLocationSpotRouteResolver(resolvers, ['play']);

  const address = await resolver.resolve(entrySpotId);
  assert.equal(address.routerChannelId, 'play');
  assert.equal(address.targetNodeRid.toHex(), rid('node-a').toHex());
  assert.equal(address.spotId, entrySpotId);
  assert.equal(address.spotKind, framework.ZLinkSpotKind.Entry);

  await runtime.stop();
});

test('location runtime recreates a missing MeshNode row after Renew conflict', async () => {
  const store = testInMemoryLocationStore();
  const runtime = runtimeFor(store, { ownerId: 'owner-a' });
  await runtime.start(rid('node-a'));
  const descriptor = placementDescriptor('node-a', 'Player', 100, 0, 0);

  assert.equal(
    (await runtime.writeMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim)).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  assert.equal(
    await store.removeMeshNode(
      { meshName: descriptor.meshName, rid: descriptor.rid },
      runtime.currentOwnerToken
    ),
    internal.ZLinkLocationWriteStatus.Stored
  );

  const renewed = await runtime.writeMeshNode(descriptor, internal.ZLinkLocationWriteIntent.Renew);
  assert.equal(renewed.status, internal.ZLinkLocationWriteStatus.Stored);
  assert.equal((await store.listMeshNodes('play')).items.length, 1);
  await runtime.stop();
});

test('Entry Spot route resolution excludes non-serving nodes during replacement', async () => {
  const store = testInMemoryLocationStore();
  const entrySpotId = 'play-entry-00000000-0000-4000-8000-000000000002';

  const draining = {
    ...placementDescriptor('node-draining', 'Player', 100, 0, 0),
    entrySpotId,
    state: framework.ZLinkFrameworkRuntimeState.Draining
  };
  const serving = {
    ...placementDescriptor('node-serving', 'Player', 100, 0, 0),
    entrySpotId
  };
  draining.leaseGeneration = (
    await store.claimOwnerLease('node-draining', 30_000)
  ).token.leaseGeneration;
  serving.leaseGeneration = (
    await store.claimOwnerLease('node-serving', 30_000)
  ).token.leaseGeneration;
  const resolvers = resolversFor(store, undefined, store, {
    async listMeshNodes() {
      return { items: [draining, serving] };
    }
  });

  const route = await resolvers.resolveEntrySpotNode(entrySpotId, ['play']);
  assert.equal(String(route.nodeRid), 'node-serving');
  assert.equal(route.targetOwnerId, 'node-serving');
});

test('production repository persists owner lease and MeshNode records through only opaque Store primitives', async () => {
  let nowMs = Date.UTC(2026, 6, 3, 0, 0, 0);
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(nowMs));
  assert.deepEqual(
    ['read', 'scan', 'write'].filter((method) => typeof provider[method] === 'function'),
    ['read', 'scan', 'write']
  );
  assert.equal(provider.claimOwnerLease, undefined);
  assert.equal(provider.updateMeshNode, undefined);

  const writer = testLocationStoreRepository(provider, () => new Date(nowMs));
  const reader = testLocationStoreRepository(provider, () => new Date(nowMs));
  const claimed = await writer.claimOwnerLease('owner-a', 30_000);
  assert.equal(claimed.kind, 'claimed');
  const descriptor = {
    ...placementDescriptor('node-a', 'Player', 100, 0, 0),
    ownerId: 'owner-a',
    leaseGeneration: claimed.token.leaseGeneration,
    entrySpotId: 'play-entry-00000000-0000-4000-8000-000000000001'
  };
  const stored = await writer.updateMeshNode(
    descriptor,
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(stored.status, internal.ZLinkLocationWriteStatus.Stored);

  const observed = await reader.listMeshNodes('play');
  assert.equal(observed.items.length, 1);
  assert.equal(observed.items[0].entrySpotId, descriptor.entrySpotId);
  assert.equal(observed.items[0].leaseGeneration, claimed.token.leaseGeneration);

  const reserved = await writer.reserve({
    key: { kind: 'actor', globalId: 'canonical-actor' },
    intent: {
      stableType: 'Player',
      requestBytes: Buffer.alloc(16, 1)
    },
    target: {
      meshName: 'play',
      nodeRid: rid('node-a'),
      nodeLifecycleGeneration: 1n,
      owner: claimed.token
    },
    capacity: { actors: 1, spots: 0 },
    creatingPayload: Buffer.from([0xde, 0xad, 0xbe, 0xef])
  });
  assert.equal(reserved.kind, 'reserved');
  const canonical = await provider.read({ value: 'authority\0actor\0canonical-actor' });
  assert.equal(canonical.kind, 'found');
  const envelope = JSON.parse(Buffer.from(canonical.value.bytes).toString('utf8'));
  assert.equal(envelope.recordVersion, 1);
  assert.equal(envelope.payload, Buffer.from([0xde, 0xad, 0xbe, 0xef]).toString('base64'));
  assert.equal(envelope.objectGeneration, '1');
  assert.equal(envelope.authorityOwnerGeneration, '1');
  const objectCounter = await provider.read({
    value: 'zlink:v12:object-counter\0actor\0canonical-actor'
  });
  const authorityOwnerCounter = await provider.read({
    value: 'zlink:v12:authority-owner-counter\0actor\0canonical-actor'
  });
  assert.equal(objectCounter.kind, 'found');
  assert.equal(authorityOwnerCounter.kind, 'found');
  assert.deepEqual(Buffer.from(objectCounter.value.bytes), Buffer.from('2'));
  assert.deepEqual(Buffer.from(authorityOwnerCounter.value.bytes), Buffer.from('2'));
  assert.deepEqual(envelope.allocation, {
    state: 'reserved',
    objectKind: 'actor',
    stableType: 'Player',
    descriptor: { meshName: 'play', routingIdHex: Buffer.from('node-a').toString('hex') },
    descriptorLifecycleGeneration: '1',
    capacity: { actors: 1, spots: 0, spotType: null }
  });
  assert.equal(
    envelope.pendingCreation.requestSha256,
    crypto.createHash('sha256').update(Buffer.alloc(16, 1)).digest('hex')
  );

  nowMs += 1_000;
  const renewed = await reader.renewOwnerLease(claimed.token, 30_000);
  assert.equal(renewed.kind, 'renewed');
  assert.equal(
    await reader.removeMeshNode({ meshName: 'play', rid: 'node-a' }, claimed.token),
    internal.ZLinkLocationWriteStatus.Stored
  );
  assert.equal((await writer.listMeshNodes('play')).items.length, 0);
});

const FENCING_MARGIN_MS = 1_100;

test('production repository lets NewClaim replace only descriptors whose owner lease is Missing', async (t) => {
  let monotonicMs = 0;
  t.mock.method(performance, 'now', () => monotonicMs);
  let nowMs = Date.UTC(2026, 8, 20, 0, 0, 0);
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => new Date(nowMs));
  const repository = new internal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(nowMs),
    undefined,
    () => monotonicMs,
    FENCING_MARGIN_MS
  );
  const expiredClaim = await repository.claimOwnerLease('expired-descriptor-owner', 30_000);
  assert.equal(expiredClaim.kind, 'claimed');
  if (expiredClaim.kind !== 'claimed') throw new Error('owner lease claim failed');
  const expiredDescriptor = {
    ...placementDescriptor('descriptor-fence-expired', 'Player', 100, 0, 0),
    ownerId: expiredClaim.token.ownerId,
    leaseGeneration: expiredClaim.token.leaseGeneration
  };
  assert.equal(
    (
      await repository.updateMeshNode(
        expiredDescriptor,
        internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )
    ).status,
    internal.ZLinkLocationWriteStatus.Stored
  );

  nowMs += 30_000;
  assert.deepEqual(await repository.readOwnerLease(expiredClaim.token.ownerId), {
    kind: 'missing'
  });
  const successorClaim = await repository.claimOwnerLease('successor-descriptor-owner', 60_000);
  assert.equal(successorClaim.kind, 'claimed');
  if (successorClaim.kind !== 'claimed') throw new Error('owner lease claim failed');
  assert.ok(successorClaim.token.leaseGeneration > expiredClaim.token.leaseGeneration);
  const replacement = {
    ...expiredDescriptor,
    lifecycleGeneration: expiredDescriptor.lifecycleGeneration + 1n,
    ownerId: successorClaim.token.ownerId,
    leaseGeneration: successorClaim.token.leaseGeneration
  };
  await assert.rejects(
    repository.updateMeshNode(
      replacement,
      internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
    ),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  // Isolation timeout (TTL + 30 s) + fencing margin - TTL.
  monotonicMs += 30_000 + FENCING_MARGIN_MS;
  nowMs += 30_000 + FENCING_MARGIN_MS;
  assert.equal(
    (
      await repository.updateMeshNode(
        replacement,
        internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )
    ).status,
    internal.ZLinkLocationWriteStatus.Stored
  );

  const liveClaim = await repository.claimOwnerLease('live-descriptor-owner', 30_000);
  assert.equal(liveClaim.kind, 'claimed');
  if (liveClaim.kind !== 'claimed') throw new Error('owner lease claim failed');
  const liveDescriptor = {
    ...placementDescriptor('descriptor-fence-live', 'Player', 100, 0, 0),
    ownerId: liveClaim.token.ownerId,
    leaseGeneration: liveClaim.token.leaseGeneration
  };
  assert.equal(
    (
      await repository.updateMeshNode(
        liveDescriptor,
        internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )
    ).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  const contenderClaim = await repository.claimOwnerLease('contending-descriptor-owner', 30_000);
  assert.equal(contenderClaim.kind, 'claimed');
  if (contenderClaim.kind !== 'claimed') throw new Error('owner lease claim failed');
  assert.notEqual(
    (
      await repository.updateMeshNode(
        {
          ...liveDescriptor,
          lifecycleGeneration: liveDescriptor.lifecycleGeneration + 1n,
          ownerId: contenderClaim.token.ownerId,
          leaseGeneration: contenderClaim.token.leaseGeneration
        },
        internal.ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
      )
    ).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
});

test('production repository reclaims a Reserved authority after the Store reports its owner lease expired', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const source = testLocationStoreRepository(inner, () => now);
  const expired = new OwnerLeaseReadOverride(inner, 'owner-expired', (storeNow) => storeNow);
  const recovery = testLocationStoreRepository(expired, () => now);
  const sourceOwner = await source.claimOwnerLease('owner-expired', 30_000);
  const targetOwner = await recovery.claimOwnerLease('owner-recovery', 30_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') {
    throw new Error('owner lease claim failed');
  }
  const sourceDescriptor = {
    ...placementDescriptor('node-expired', 'Player', 100, 0, 0),
    ownerId: sourceOwner.token.ownerId,
    leaseGeneration: sourceOwner.token.leaseGeneration
  };
  const targetDescriptor = {
    ...placementDescriptor('node-recovery', 'Player', 100, 0, 0),
    ownerId: targetOwner.token.ownerId,
    leaseGeneration: targetOwner.token.leaseGeneration
  };
  assert.equal(
    (await source.updateMeshNode(sourceDescriptor, internal.ZLinkLocationWriteIntent.NewClaim))
      .status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  assert.equal(
    (await source.updateMeshNode(targetDescriptor, internal.ZLinkLocationWriteIntent.NewClaim))
      .status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  const first = await source.reserve(
    authorityReserveRequest('expired-owner-authority', sourceDescriptor, sourceOwner.token)
  );
  assert.equal(first.kind, 'reserved');
  if (first.kind !== 'reserved') throw new Error('initial reservation failed');

  const replacement = await recovery.reserve(
    authorityReserveRequest('expired-owner-authority', targetDescriptor, targetOwner.token)
  );
  assert.equal(replacement.kind, 'reserved');
  if (replacement.kind !== 'reserved') throw new Error('expired reservation was not reclaimed');
  assert.ok(replacement.creating.objectGeneration > first.creating.objectGeneration);
  assert.equal(replacement.creating.ownerId, targetOwner.token.ownerId);
});

test('production repository does not reclaim a live owner Reserved authority', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const repository = testLocationStoreRepository(provider, () => now);
  const sourceOwner = await repository.claimOwnerLease('owner-live-source', 30_000);
  const targetOwner = await repository.claimOwnerLease('owner-live-target', 30_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') {
    throw new Error('owner lease claim failed');
  }
  const sourceDescriptor = {
    ...placementDescriptor('node-live-source', 'Player', 100, 0, 0),
    ownerId: sourceOwner.token.ownerId,
    leaseGeneration: sourceOwner.token.leaseGeneration
  };
  const targetDescriptor = {
    ...placementDescriptor('node-live-target', 'Player', 100, 0, 0),
    ownerId: targetOwner.token.ownerId,
    leaseGeneration: targetOwner.token.leaseGeneration
  };
  await repository.updateMeshNode(sourceDescriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  await repository.updateMeshNode(targetDescriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  assert.equal(
    (
      await repository.reserve(
        authorityReserveRequest('live-owner-authority', sourceDescriptor, sourceOwner.token)
      )
    ).kind,
    'reserved'
  );
  assert.equal(
    (
      await repository.reserve(
        authorityReserveRequest('live-owner-authority', targetDescriptor, targetOwner.token)
      )
    ).kind,
    'conflict'
  );
});

test('production repository rejects a Reserved authority whose owner lease omits expiry', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const source = testLocationStoreRepository(inner, () => now);
  const corrupt = new OwnerLeaseReadOverride(inner, 'owner-corrupt', () => undefined);
  const recovery = testLocationStoreRepository(corrupt, () => now);
  const sourceOwner = await source.claimOwnerLease('owner-corrupt', 30_000);
  const targetOwner = await source.claimOwnerLease('owner-corrupt-target', 30_000);
  assert.equal(sourceOwner.kind, 'claimed');
  assert.equal(targetOwner.kind, 'claimed');
  if (sourceOwner.kind !== 'claimed' || targetOwner.kind !== 'claimed') {
    throw new Error('owner lease claim failed');
  }
  const sourceDescriptor = {
    ...placementDescriptor('node-corrupt-source', 'Player', 100, 0, 0),
    ownerId: sourceOwner.token.ownerId,
    leaseGeneration: sourceOwner.token.leaseGeneration
  };
  const targetDescriptor = {
    ...placementDescriptor('node-corrupt-target', 'Player', 100, 0, 0),
    ownerId: targetOwner.token.ownerId,
    leaseGeneration: targetOwner.token.leaseGeneration
  };
  await source.updateMeshNode(sourceDescriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  await source.updateMeshNode(targetDescriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  assert.equal(
    (
      await source.reserve(
        authorityReserveRequest('corrupt-owner-authority', sourceDescriptor, sourceOwner.token)
      )
    ).kind,
    'reserved'
  );
  await assert.rejects(
    recovery.reserve(
      authorityReserveRequest('corrupt-owner-authority', targetDescriptor, targetOwner.token)
    ),
    /owner lease record is invalid/
  );
});

test('production repository accepts descriptor renew after same-owner lease heartbeat', async () => {
  const scenario = await descriptorConflictScenario('heartbeat');

  const result = await scenario.repository.updateMeshNode(
    scenario.serving,
    internal.ZLinkLocationWriteIntent.Renew
  );

  assert.equal(result.status, internal.ZLinkLocationWriteStatus.Stored);
  assert.equal(scenario.provider.descriptorWriteAttempts, 1);
  assert.equal(
    (await scenario.repository.listMeshNodes('play')).items[0].state,
    framework.ZLinkFrameworkRuntimeState.Serving
  );
});

for (const mutation of ['replaceOwner', 'replaceRow', 'deleteRow', 'regressRevision']) {
  test(`production repository classifies descriptor renew as stale after ${mutation}`, async () => {
    const scenario = await descriptorConflictScenario(mutation);

    const result = await scenario.repository.updateMeshNode(
      scenario.serving,
      internal.ZLinkLocationWriteIntent.Renew
    );

    assert.equal(result.status, internal.ZLinkLocationWriteStatus.IgnoredStale);
    assert.equal(scenario.provider.descriptorWriteAttempts, 1);
  });
}

async function descriptorConflictScenario(mutation) {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const provider = new DescriptorCasConflictLocationStore(inner, mutation);
  const repository = testLocationStoreRepository(provider, () => now);
  const claimed = await repository.claimOwnerLease(`descriptor-${mutation}`, 30_000);
  assert.equal(claimed.kind, 'claimed');
  if (claimed.kind !== 'claimed') throw new Error('owner lease claim failed');
  const preparing = {
    ...placementDescriptor(`descriptor-${mutation}`, 'Player', 100, 0, 0),
    descriptorRevision: 2n,
    state: framework.ZLinkFrameworkRuntimeState.Preparing,
    ownerId: claimed.token.ownerId,
    leaseGeneration: claimed.token.leaseGeneration,
    updatedAt: now
  };
  assert.equal(
    (await repository.updateMeshNode(preparing, internal.ZLinkLocationWriteIntent.NewClaim)).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  provider.arm();
  return {
    provider,
    repository,
    serving: {
      ...preparing,
      descriptorRevision: 3n,
      state: framework.ZLinkFrameworkRuntimeState.Serving
    }
  };
}

class DescriptorCasConflictLocationStore {
  descriptorWriteAttempts = 0;
  armed = false;
  mutated = false;

  constructor(inner, mutation) {
    this.inner = inner;
    this.mutation = mutation;
  }

  arm() {
    this.armed = true;
  }

  read(key, signal) {
    return this.inner.read(key, signal);
  }

  scan(request, signal) {
    return this.inner.scan(request, signal);
  }

  async write(request, signal) {
    const descriptorPut = request.mutations.find(
      (mutation) => mutation.kind === 'put' && mutation.key.value.startsWith('mesh-node\0')
    );
    if (!this.armed || descriptorPut === undefined) {
      return await this.inner.write(request, signal);
    }

    this.descriptorWriteAttempts += 1;
    if (!this.mutated) {
      this.mutated = true;
      await this.mutatePredecessor(request, descriptorPut, signal);
    }
    return await this.inner.write(request, signal);
  }

  async mutatePredecessor(request, descriptorPut, signal) {
    const ownerCondition = request.conditions.find(
      (condition) => condition.kind === 'value' && condition.key.value.startsWith('owner-lease\0')
    );
    assert.notEqual(ownerCondition, undefined);
    const owner = await this.inner.read(ownerCondition.key, signal);
    assert.equal(owner.kind, 'found');
    if (owner.kind !== 'found' || owner.value.expiresAt === undefined) {
      throw new Error('owner lease is missing');
    }
    const retentionMs = owner.value.expiresAt.getTime() - owner.value.storeNow.getTime();

    switch (this.mutation) {
      case 'heartbeat':
        await this.apply(
          { kind: 'version', key: ownerCondition.key, expected: owner.value.version },
          {
            kind: 'put',
            key: ownerCondition.key,
            bytes: owner.value.bytes,
            retentionMs
          },
          signal
        );
        return;
      case 'replaceOwner': {
        const replacement = JSON.parse(Buffer.from(owner.value.bytes).toString('utf8'));
        replacement.ownerId = 'replacement-owner';
        replacement.leaseGeneration = '999';
        await this.apply(
          { kind: 'version', key: ownerCondition.key, expected: owner.value.version },
          {
            kind: 'put',
            key: ownerCondition.key,
            bytes: Buffer.from(JSON.stringify(replacement)),
            retentionMs
          },
          signal
        );
        return;
      }
      case 'deleteRow': {
        const current = await this.requireDescriptor(descriptorPut.key, signal);
        await this.apply(
          { kind: 'version', key: descriptorPut.key, expected: current.value.version },
          { kind: 'delete', key: descriptorPut.key },
          signal
        );
        return;
      }
      case 'replaceRow': {
        const current = await this.requireDescriptor(descriptorPut.key, signal);
        const replacement = JSON.parse(Buffer.from(current.value.bytes).toString('utf8'));
        replacement.descriptor.endpoint = 'tcp://127.0.0.1:7999';
        await this.apply(
          { kind: 'version', key: descriptorPut.key, expected: current.value.version },
          {
            kind: 'put',
            key: descriptorPut.key,
            bytes: Buffer.from(JSON.stringify(replacement))
          },
          signal
        );
        return;
      }
      case 'regressRevision': {
        const current = await this.requireDescriptor(descriptorPut.key, signal);
        const regressed = JSON.parse(Buffer.from(current.value.bytes).toString('utf8'));
        regressed.descriptorRevision = '1';
        regressed.descriptor.descriptorRevision = '1';
        await this.apply(
          { kind: 'version', key: descriptorPut.key, expected: current.value.version },
          {
            kind: 'put',
            key: descriptorPut.key,
            bytes: Buffer.from(JSON.stringify(regressed))
          },
          signal
        );
        return;
      }
      default:
        throw new Error(`Unsupported descriptor conflict mutation: ${this.mutation}`);
    }
  }

  async requireDescriptor(key, signal) {
    const current = await this.inner.read(key, signal);
    assert.equal(current.kind, 'found');
    if (current.kind !== 'found') throw new Error('descriptor is missing');
    return current;
  }

  async apply(condition, mutation, signal) {
    assert.equal(
      (
        await this.inner.write(
          {
            conditions: [condition],
            mutations: [mutation]
          },
          signal
        )
      ).kind,
      'applied'
    );
  }
}

test('production repository leaves authority record and next-to-issue counters unchanged at generation exhaustion', async () => {
  const provider = new internal.ZLinkInMemoryProviderLocationStore();
  const repository = testLocationStoreRepository(provider);
  const owner = await repository.claimOwnerLease('owner-generation-ceiling', 30_000);
  assert.equal(owner.kind, 'claimed');
  if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
  const target = {
    meshName: 'play',
    nodeRid: rid('node-generation-ceiling'),
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  assert.equal(
    (
      await repository.updateMeshNode(
        {
          ...placementDescriptor('node-generation-ceiling', 'Player', 1, 0, 0),
          ownerId: owner.token.ownerId,
          leaseGeneration: owner.token.leaseGeneration
        },
        internal.ZLinkLocationWriteIntent.NewClaim
      )
    ).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  const ceiling = Buffer.from('9223372036854775807');
  const seeded = await provider.write({
    conditions: [
      { kind: 'missing', key: { value: 'zlink:v12:object-counter\0actor\0generation-ceiling' } },
      {
        kind: 'missing',
        key: { value: 'zlink:v12:authority-owner-counter\0actor\0generation-ceiling' }
      }
    ],
    mutations: [
      {
        kind: 'put',
        key: { value: 'zlink:v12:object-counter\0actor\0generation-ceiling' },
        bytes: ceiling
      },
      {
        kind: 'put',
        key: { value: 'zlink:v12:authority-owner-counter\0actor\0generation-ceiling' },
        bytes: Buffer.from('1')
      }
    ]
  });
  assert.equal(seeded.kind, 'applied');

  const exhausted = await repository.reserve({
    key: { kind: 'actor', globalId: 'generation-ceiling' },
    intent: {
      stableType: 'Player',
      requestBytes: Buffer.alloc(16, 1)
    },
    target,
    capacity: { actors: 1, spots: 0 },
    creatingPayload: Buffer.from('creating')
  });
  assert.deepEqual(exhausted, { kind: 'generationExhausted' });
  const objectCounter = await provider.read({
    value: 'zlink:v12:object-counter\0actor\0generation-ceiling'
  });
  const authorityOwnerCounter = await provider.read({
    value: 'zlink:v12:authority-owner-counter\0actor\0generation-ceiling'
  });
  assert.equal(objectCounter.kind, 'found');
  assert.equal(authorityOwnerCounter.kind, 'found');
  assert.deepEqual(Buffer.from(objectCounter.value.bytes), ceiling);
  assert.deepEqual(Buffer.from(authorityOwnerCounter.value.bytes), Buffer.from('1'));
  assert.equal(
    (await provider.read({ value: 'authority\0actor\0generation-ceiling' })).kind,
    'missing'
  );

  const ownerCounter = await provider.read({ value: 'zlink:v11:owner-counter' });
  assert.equal(ownerCounter.kind, 'found');
  const ownerCounterSeeded = await provider.write({
    conditions: [
      {
        kind: 'version',
        key: { value: 'zlink:v11:owner-counter' },
        expected: ownerCounter.value.version
      }
    ],
    mutations: [
      {
        kind: 'put',
        key: { value: 'zlink:v11:owner-counter' },
        bytes: ceiling
      }
    ]
  });
  assert.equal(ownerCounterSeeded.kind, 'applied');

  assert.deepEqual(await repository.claimOwnerLease('owner-generation-ceiling-exhausted', 30_000), {
    kind: 'generationExhausted'
  });
  const exhaustedOwnerCounter = await provider.read({ value: 'zlink:v11:owner-counter' });
  assert.equal(exhaustedOwnerCounter.kind, 'found');
  assert.deepEqual(Buffer.from(exhaustedOwnerCounter.value.bytes), ceiling);
  assert.equal(
    (await provider.read({ value: 'owner\0owner-generation-ceiling-exhausted' })).kind,
    'missing'
  );
});

test('production repository rejects non-canonical decimal bytes for every counter row', async () => {
  for (const malformed of ['0', '01', '+1', ' 1', '1 ']) {
    for (const counter of ['object-counter', 'authority-owner-counter']) {
      const globalId = `counter-${counter}-${malformed}`;
      const counterKey = `zlink:v12:${counter}\0actor\0${globalId}`;
      const provider = new internal.ZLinkInMemoryProviderLocationStore();
      const repository = testLocationStoreRepository(provider);
      const owner = await repository.claimOwnerLease(globalId, 30_000);
      assert.equal(owner.kind, 'claimed');
      if (owner.kind !== 'claimed') throw new Error('owner lease claim failed');
      const nodeRid = `counter-node-${counter}-${malformed}`;
      assert.equal(
        (
          await repository.updateMeshNode(
            {
              ...placementDescriptor(nodeRid, 'Player', 1, 0, 0),
              ownerId: owner.token.ownerId,
              leaseGeneration: owner.token.leaseGeneration
            },
            internal.ZLinkLocationWriteIntent.NewClaim
          )
        ).status,
        internal.ZLinkLocationWriteStatus.Stored
      );
      assert.equal(
        (
          await provider.write({
            conditions: [{ kind: 'missing', key: { value: counterKey } }],
            mutations: [{ kind: 'put', key: { value: counterKey }, bytes: Buffer.from(malformed) }]
          })
        ).kind,
        'applied'
      );
      await assert.rejects(
        repository.reserve({
          key: { kind: 'actor', globalId: globalId },
          intent: {
            stableType: 'Player',
            requestBytes: Buffer.alloc(1, 1)
          },
          target: {
            meshName: 'play',
            nodeRid: rid(nodeRid),
            nodeLifecycleGeneration: 1n,
            owner: owner.token
          },
          capacity: { actors: 1, spots: 0 },
          creatingPayload: Buffer.from('counter')
        }),
        { kind: internal.ZLinkFrameworkErrorKind.DataLost }
      );
    }

    const provider = new internal.ZLinkInMemoryProviderLocationStore();
    assert.equal(
      (
        await provider.write({
          conditions: [{ kind: 'missing', key: { value: 'zlink:v11:owner-counter' } }],
          mutations: [
            {
              kind: 'put',
              key: { value: 'zlink:v11:owner-counter' },
              bytes: Buffer.from(malformed)
            }
          ]
        })
      ).kind,
      'applied'
    );
    await assert.rejects(
      testLocationStoreRepository(provider).claimOwnerLease(`owner-${malformed}`, 30_000),
      { kind: internal.ZLinkFrameworkErrorKind.DataLost }
    );
  }
});

test('production repository rejects legacy public records without recordVersion', async () => {
  const provider = new internal.ZLinkInMemoryProviderLocationStore();
  const authorityKey = authorityKeys.encodeAuthorityKey('actor', 'legacy-record');
  const written = await provider.write({
    conditions: [{ kind: 'missing', key: { value: `authority\0actor\0legacy-record` } }],
    mutations: [
      {
        kind: 'put',
        key: { value: `authority\0actor\0legacy-record` },
        bytes: Buffer.from(JSON.stringify({ snapshot: {} }))
      }
    ]
  });
  assert.equal(written.kind, 'applied');
  const repository = testLocationStoreRepository(provider);
  await assert.rejects(repository.readAuthority(authorityKey), (error) => {
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.DataLost);
    assert.match(error.cause.message, /unrecognized recordVersion/);
    return true;
  });
});

test('production owner sweep preserves descriptors without issuing delete writes', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const writes = [];
  const provider = {
    read: inner.read.bind(inner),
    scan: inner.scan.bind(inner),
    async write(request, signal) {
      writes.push(request);
      return await inner.write(request, signal);
    }
  };
  const repository = testLocationStoreRepository(provider, () => now);
  const claimed = await repository.claimOwnerLease('owner-batch', 30_000);
  assert.equal(claimed.kind, 'claimed');

  await repository.updateMeshNode(
    {
      ...placementDescriptor('node-batch', 'Player', 100, 0, 0),
      ownerId: 'owner-batch',
      leaseGeneration: claimed.token.leaseGeneration
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  await repository.updateClientServer(
    {
      channelName: 'orders',
      serverRid: rid('server-batch'),
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      endpoint: 'tcp://127.0.0.1:43001',
      weight: 100,
      state: framework.ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: 'server-batch',
      ownerId: 'owner-batch',
      leaseGeneration: claimed.token.leaseGeneration,
      updatedAt: now
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  await repository.updateFanoutPublisher(
    {
      channelName: 'events',
      publisherRid: rid('publisher-batch'),
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      endpoint: 'tcp://127.0.0.1:43002',
      state: framework.ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: 'publisher-batch',
      ownerId: 'owner-batch',
      leaseGeneration: claimed.token.leaseGeneration,
      updatedAt: now
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  writes.length = 0;
  assert.equal(await repository.removeAllByOwner(claimed.token), 0n);
  assert.equal(writes.length, 0);
  assert.equal((await repository.listMeshNodes('play')).items.length, 1);
  assert.equal((await repository.listClientServers('orders')).items.length, 1);
  assert.equal((await repository.listFanoutPublishers('events')).items.length, 1);
});

test('production repository restarts an expired owner cleanup scan from its first page', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  let expireNextScan = false;
  let scanCalls = 0;
  const provider = {
    read: inner.read.bind(inner),
    async scan(request, signal) {
      scanCalls += 1;
      if (expireNextScan && request.cursor === undefined) {
        expireNextScan = false;
        return { kind: 'expired' };
      }
      return await inner.scan(request, signal);
    },
    write: inner.write.bind(inner)
  };
  const repository = testLocationStoreRepository(provider, () => now);
  const claimed = await repository.claimOwnerLease('owner-expired-scan', 30_000);
  assert.equal(claimed.kind, 'claimed');
  await repository.updateMeshNode(
    {
      ...placementDescriptor('node-expired-scan', 'Player', 100, 0, 0),
      ownerId: 'owner-expired-scan',
      leaseGeneration: claimed.token.leaseGeneration
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );

  const descriptor = (await repository.listMeshNodes('play')).items[0];
  assert.equal(
    (
      await repository.reserve(
        authorityReserveRequest('expired-scan-actor', descriptor, claimed.token)
      )
    ).kind,
    'reserved'
  );
  expireNextScan = true;
  scanCalls = 0;
  assert.equal(await repository.removeAllByOwner(claimed.token), 1n);
  assert.equal(scanCalls >= 2, true);
  assert.equal((await repository.listMeshNodes('play')).items.length, 1);
});

test('production repository release retries after a renewal of the same token lands first (#4902)', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const leaseRepository = testLocationStoreRepository(inner, () => now);
  const claimed = await leaseRepository.claimOwnerLease('owner-renewed', 30_000);
  assert.equal(claimed.kind, 'claimed');
  let renewed = false;
  const provider = {
    read: inner.read.bind(inner),
    scan: inner.scan.bind(inner),
    async write(request, signal) {
      if (!renewed && request.mutations.some((mutation) => mutation.kind === 'delete')) {
        renewed = true;
        assert.equal(
          (await leaseRepository.renewOwnerLease(claimed.token, 30_000)).kind,
          'renewed'
        );
      }
      return await inner.write(request, signal);
    }
  };
  const repository = testLocationStoreRepository(provider, () => now);

  assert.equal(await repository.releaseOwnerLease(claimed.token), 'released');
  assert.equal(renewed, true);
  assert.deepEqual(await repository.readOwnerLease('owner-renewed'), { kind: 'missing' });
  // A token that no longer holds the lease is still reported as stale.
  assert.equal(await repository.releaseOwnerLease(claimed.token), 'stale');
});

test('production repository does not delete a row after its owner lease is replaced', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const leaseRepository = testLocationStoreRepository(inner, () => now);
  let ownerToken;
  let replaced = false;
  const provider = {
    read: inner.read.bind(inner),
    scan: inner.scan.bind(inner),
    async write(request, signal) {
      if (!replaced && request.mutations.some((mutation) => mutation.kind === 'delete')) {
        replaced = true;
        assert.equal(await leaseRepository.releaseOwnerLease(ownerToken), 'released');
        assert.equal(
          (await leaseRepository.claimOwnerLease('owner-fenced', 30_000)).kind,
          'claimed'
        );
      }
      return await inner.write(request, signal);
    }
  };
  const repository = testLocationStoreRepository(provider, () => now);
  const claimed = await repository.claimOwnerLease('owner-fenced', 30_000);
  assert.equal(claimed.kind, 'claimed');
  ownerToken = claimed.token;
  await repository.updateMeshNode(
    {
      ...placementDescriptor('node-fenced', 'Player', 100, 0, 0),
      ownerId: 'owner-fenced',
      leaseGeneration: ownerToken.leaseGeneration
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );

  const descriptor = (await repository.listMeshNodes('play')).items[0];
  assert.equal(
    (await repository.reserve(authorityReserveRequest('replacement-actor', descriptor, ownerToken)))
      .kind,
    'reserved'
  );
  assert.equal(await repository.removeAllByOwner(ownerToken), 0n);
  assert.equal(replaced, true);
  assert.equal((await repository.listMeshNodes('play')).items.length, 1);
});

test('location runtime reconciles an opaque write applied before its response is lost', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const provider = new ReplyLossLocationStore(inner);
  const repository = testLocationStoreRepository(provider, () => now);
  const runtime = runtimeFor(repository, {
    ownerId: 'owner-ambiguous',
    locationOptions: { ownerLeaseTtlMs: 30_000 }
  });

  provider.loseNextResponse = true;
  await runtime.start(rid('node-ambiguous'));

  assert.equal((await runtime.getStatus()).ownerLeaseHealthy, true);
  assert.equal(provider.observedWrites, 1);
  assert.deepEqual(await repository.readOwnerLease('owner-ambiguous'), {
    kind: 'found',
    token: { ownerId: 'owner-ambiguous', leaseGeneration: 1n },
    leaseExpiresAt: new Date(now.getTime() + 30_000),
    storeNow: now
  });
  await runtime.stop();
});

test('location runtime preserves a corrupt owner lease error during claim confirmation', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const provider = new ReplyLossLocationStore(inner);
  const repository = testLocationStoreRepository(provider, () => now);
  const runtime = runtimeFor(repository, { ownerId: 'owner-corrupt' });

  provider.loseNextResponse = true;
  provider.replaceFirstMutationBeforeFailure = true;
  await runtime.start(rid('node-corrupt'));

  const status = await runtime.getStatus();
  assert.equal(status.ownerLeaseHealthy, false);
  assert.match(status.lastError, /Location Store owner lease record is invalid/);
  assert.equal(provider.observedWrites, 2);
  await assert.rejects(repository.readOwnerLease('owner-corrupt'), /invalid/);
  await runtime.stop();
  assert.match(runtime.lastError, /Location Store owner lease record is invalid/);
});

test('production repository rejects an ambiguous owner lease without an expiry as corrupt', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const provider = new ReplyLossLocationStore(inner);
  const repository = testLocationStoreRepository(provider, () => now);

  provider.loseNextResponse = true;
  provider.replaceFirstMutationBeforeFailure = true;
  await assert.rejects(
    repository.claimOwnerLease('owner-conflict', 30_000),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.Unavailable &&
      error.cause.name === 'TimeoutError'
  );

  await assert.rejects(repository.readOwnerLease('owner-conflict'), /invalid/);
  assert.equal(provider.observedWrites, 2);
});

test('production repository reports conflict for a live owner lease with an expiry', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const repository = testLocationStoreRepository(provider, () => now);
  const claimed = await repository.claimOwnerLease('owner-conflict', 30_000);

  assert.equal(claimed.kind, 'claimed');
  assert.deepEqual(await repository.readOwnerLease('owner-conflict'), {
    kind: 'found',
    token: claimed.token,
    leaseExpiresAt: new Date(now.getTime() + 30_000),
    storeNow: now
  });
  assert.deepEqual(await repository.claimOwnerLease('owner-conflict', 30_000), {
    kind: 'conflict'
  });
});

test('production repository shares ClientServer and fanout discovery through only opaque Store primitives', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const writer = testLocationStoreRepository(provider, () => now);
  const reader = testLocationStoreRepository(provider, () => now);
  const claimed = await writer.claimOwnerLease('owner-a', 30_000);
  assert.equal(claimed.kind, 'claimed');

  const server = {
    channelName: 'orders',
    serverRid: rid('server-a'),
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    endpoint: 'tcp://127.0.0.1:43001',
    weight: 100,
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'server-a',
    ownerId: 'owner-a',
    leaseGeneration: claimed.token.leaseGeneration,
    updatedAt: now
  };
  const publisher = {
    channelName: 'events',
    publisherRid: rid('publisher-a'),
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    endpoint: 'tcp://127.0.0.1:43002',
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'publisher-a',
    ownerId: 'owner-a',
    leaseGeneration: claimed.token.leaseGeneration,
    updatedAt: now
  };

  assert.equal(
    (await writer.updateClientServer(server, internal.ZLinkLocationWriteIntent.NewClaim)).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  assert.equal(
    (await writer.updateFanoutPublisher(publisher, internal.ZLinkLocationWriteIntent.NewClaim))
      .status,
    internal.ZLinkLocationWriteStatus.Stored
  );

  const observedServers = await reader.listClientServers('orders');
  const observedPublishers = await reader.listFanoutPublishers('events');
  assert.equal(observedServers.items.length, 1);
  assert.equal(String(observedServers.items[0].serverRid), String(server.serverRid));
  assert.equal(observedPublishers.items.length, 1);
  assert.equal(String(observedPublishers.items[0].publisherRid), String(publisher.publisherRid));

  const renewed = await reader.updateClientServer(
    { ...server, descriptorRevision: 2n, weight: 250 },
    internal.ZLinkLocationWriteIntent.Renew
  );
  assert.equal(renewed.status, internal.ZLinkLocationWriteStatus.Stored);
  assert.equal((await writer.listClientServers('orders')).items[0].weight, 250);

  // The binding's RoutingId object and the canonical row's routing-id hex
  // describe the same opaque identity.  A fresh renew must not be demoted to
  // stale merely because the row was round-tripped through the canonical codec.
  const renewedPublisher = await reader.updateFanoutPublisher(
    { ...publisher, descriptorRevision: 2n },
    internal.ZLinkLocationWriteIntent.Renew
  );
  assert.equal(renewedPublisher.status, internal.ZLinkLocationWriteStatus.Stored);
  assert.equal((await writer.listFanoutPublishers('events')).items[0].descriptorRevision, 2n);

  assert.equal(await reader.removeAllByOwner(claimed.token), 0n);
  assert.equal((await writer.listClientServers('orders')).items.length, 1);
  assert.equal((await writer.listFanoutPublishers('events')).items.length, 1);
});

class ReplyLossLocationStore {
  loseNextResponse = false;
  replaceFirstMutationBeforeFailure = false;
  observedWrites = 0;

  constructor(inner) {
    this.inner = inner;
  }

  read(key, signal) {
    return this.inner.read(key, signal);
  }

  scan(request, signal) {
    return this.inner.scan(request, signal);
  }

  async write(request, signal) {
    const mutation = ownerLeaseClaimMutation(request);
    if (mutation === undefined) return await this.inner.write(request, signal);
    this.observedWrites += 1;
    const result = await this.inner.write(request, signal);
    if (!this.loseNextResponse || result.kind !== 'applied') return result;

    this.loseNextResponse = false;
    if (this.replaceFirstMutationBeforeFailure) {
      assert.equal(mutation.kind, 'put');
      const version = result.putVersions.find(
        (candidate) => candidate.key.value === mutation.key.value
      )?.version;
      assert.notEqual(version, undefined);
      await this.inner.write({
        conditions: [{ kind: 'version', key: mutation.key, expected: version }],
        mutations: [{ kind: 'put', key: mutation.key, bytes: mutation.bytes }]
      });
      this.observedWrites += 1;
    }
    throw new DOMException('provider applied the write but its response timed out', 'TimeoutError');
  }
}

class OwnerLeaseReadOverride {
  constructor(inner, ownerId, expiry) {
    this.inner = inner;
    this.ownerKey = `owner-lease\0${ownerId}`;
    this.expiry = expiry;
  }

  async read(key, signal) {
    const result = await this.inner.read(key, signal);
    if (key.value !== this.ownerKey || result.kind !== 'found') return result;
    return {
      kind: 'found',
      value: {
        ...result.value,
        expiresAt: this.expiry(result.value.storeNow)
      }
    };
  }

  scan(request, signal) {
    return this.inner.scan(request, signal);
  }

  write(request, signal) {
    return this.inner.write(request, signal);
  }
}

test('production repository shares Spot Actor and route ownership through only opaque Store primitives', async () => {
  const now = new Date(Date.UTC(2026, 6, 3, 0, 0, 0));
  const provider = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  const writer = testLocationStoreRepository(provider, () => now);
  const reader = testLocationStoreRepository(provider, () => now);
  const claimed = await writer.claimOwnerLease('owner-a', 30_000);
  assert.equal(claimed.kind, 'claimed');

  await liveUserSpotAuthority(writer, 'play', 'room-1', 1n);

  const spotRow = {
    ...spot('owner-a', 'room-1'),
    leaseGeneration: claimed.token.leaseGeneration
  };
  const actorRow = {
    ...actor('owner-a', 1n),
    spotId: 'room-1',
    spotKind: framework.ZLinkSpotKind.User,
    leaseGeneration: claimed.token.leaseGeneration
  };
  const routeRow = {
    routeKind: internal.ZLinkRouteKind.ActorSession,
    routeKey: 'actor-1',
    ownerNodeRid: rid('node-1'),
    ownerId: 'owner-a',
    generation: claimed.token.leaseGeneration,
    value: Buffer.from([0, 1, 127, 255]),
    updatedAt: now
  };

  assert.equal(
    (await writer.updateSpot(spotRow, internal.ZLinkLocationWriteIntent.NewClaim)).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  assert.equal(
    (await writer.updateActor(actorRow, internal.ZLinkLocationWriteIntent.NewClaim)).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  const routeStored = await writer.updateRoute(
    routeRow,
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(routeStored.status, internal.ZLinkLocationWriteStatus.Stored);

  assert.equal((await reader.resolveSpot({ meshName: 'play', spotId: 'room-1' })).spotType, 'game');
  assert.equal(
    (await reader.resolveActor({ meshName: 'play', actorId: 'actor-1' })).actorType,
    'player'
  );
  const observedRoute = await reader.resolveRoute({
    routeKind: internal.ZLinkRouteKind.ActorSession,
    routeKey: 'actor-1'
  });
  assert.deepEqual([...observedRoute.value], [0, 1, 127, 255]);
  assert.equal((await reader.listSpots({ meshName: 'play' })).items.length, 1);
  assert.equal((await reader.listActors({ spotId: 'room-1' })).items.length, 1);
  assert.equal((await reader.listRoutes({ ownerId: 'owner-a' })).items.length, 1);

  assert.equal(await reader.removeAllByOwner(claimed.token), 0n);
  assert.notEqual(await writer.resolveSpot({ meshName: 'play', spotId: 'room-1' }), undefined);
  assert.notEqual(await writer.resolveActor({ meshName: 'play', actorId: 'actor-1' }), undefined);
  assert.notEqual(
    await writer.resolveRoute({
      routeKind: internal.ZLinkRouteKind.ActorSession,
      routeKey: 'actor-1'
    }),
    undefined
  );
});

async function lifecycleNode(store, ownerId, nodeRid, entryMeshName = 'play') {
  const runtime = runtimeFor(store, { ownerId });
  await runtime.start(rid(nodeRid));
  return {
    runtime,
    lifecycle: new internal.ZLinkLocationLifecycle(runtime, store, entryMeshName)
  };
}

// Populate resolver caches through their normal store-backed resolution paths.
async function cachedFollowRoutes(spotRow, actorRow, route) {
  const {
    encodeActorAuthorityIdentity
  } = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
  const snapshot = (kind, generation, ownerGeneration, payload) => ({
    kind: 'snapshot',
    objectGeneration: generation,
    authorityOwnerGeneration: ownerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration,
    ownerId: route.ownerId,
    storeVersion: { value: route.authorityStoreVersion },
    allocation: {
      objectKind: kind,
      state: 'active',
      stableType: kind === 'actor' ? route.actorType : 'game',
      descriptor: { meshName: route.meshName, rid: route.actorRef.nodeRid },
      descriptorLifecycleGeneration: route.ownerNodeGeneration
    },
    payload
  });
  const stores = {
    async resolveSpot() {
      return spotRow;
    },
    async resolveActor() {
      return actorRow;
    },
    async readAuthority(key) {
      if (key.value === authorityKeys.encodeAuthorityKey('actor', route.actorRef.actorId).value)
        return snapshot(
          'actor',
          route.actorRef.objectGeneration,
          route.authorityOwnerGeneration,
          encodeActorAuthorityIdentity({
            actorType: route.actorType,
            actor: route.actorRef,
            meshName: route.meshName,
            ownerNodeGeneration: route.ownerNodeGeneration,
            owner: { ownerId: route.ownerId, leaseGeneration: route.ownerLeaseGeneration },
            spotId: actorRow.spotId,
            spotGeneration: actorRow.spotGeneration,
            spotKind: actorRow.spotKind
          })
        );
      assert.fail('An Actor direct route must read only the Actor authority record.');
    }
  };
  const resolver = new internal.ZLinkStoreLocationResolvers({
    stores: { authorityStore: stores, spotStore: stores, actorStore: stores },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      },
      async ownerTokenLeaseDeadlineMs() {
        return performance.now() + 60_000;
      }
    },
    spotMeshNames: ['play']
  });
  if (spotRow)
    assert.deepEqual(
      await resolver.resolveSpotRow({ meshName: 'play', spotId: spotRow.spotId }),
      spotRow
    );
  assert.deepEqual(
    await resolver.resolveActorRow({ meshName: 'play', actorId: route.actorRef.actorId }),
    actorRow
  );
  const direct = await resolver.resolveDirectActorRoute(route.actorRef.actorId);
  assert.equal(direct.kind, 'ready');
  assert.deepEqual(direct.route.actorRef, route.actorRef);
  const observed = resolver[inspectRuntime]();
  assert.ok(Object.isFrozen(observed));
  for (const keys of Object.values(observed)) assert.ok(Object.isFrozen(keys));
  return resolver;
}

function resolversFor(store, events, ownerLeaseStore = store, locationStore = store) {
  return new internal.ZLinkStoreLocationResolvers({
    stores: {
      locationStore,
      authorityStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: store
    },
    leaseTracker: new internal.ZLinkOwnerLeaseTracker({ store: ownerLeaseStore }),
    events,
    spotMeshNames: ['play']
  });
}

function testInMemoryLocationStore(now = () => new Date()) {
  return new internal.ZLinkInMemoryLocationStore(now, () => performance.now(), 0);
}

test('provider authority scans narrow the requested kind without changing results', async (t) => {
  for (const kind of ['actor', 'user_spot']) {
    const fixture = await creationDescriptorFixture(kind);
    const key = authorityKeys.encodeAuthorityKey(kind, fixture.request.key.globalId);
    const expected = await fixture.repository.readAuthority(key);
    const scan = t.mock.method(fixture.provider, 'scan');
    for (const [prefix, preimage, matches] of [
      ['', 'authority\0', true],
      ['zla1:a:', 'authority\0actor\0', kind === 'actor'],
      ['zla1:s:', 'authority\0spot\0', kind === 'user_spot']
    ]) {
      const page = await fixture.repository.listAuthorities(prefix, undefined, 10);
      assert.equal(page.kind, 'page');
      assert.equal(page.items.length, matches ? 1 : 0);
      if (matches) {
        assert.equal(page.items[0].key.value, key.value);
        assert.deepEqual(page.items[0].snapshot.allocation, expected.allocation);
        assert.equal(page.items[0].snapshot.objectGeneration, expected.objectGeneration);
        assert.deepEqual(page.items[0].snapshot.payload, expected.payload);
      }
      assert.equal(page.nextCursor, undefined);
      assert.equal(scan.mock.calls.at(-1).arguments[0].prefix, preimage);
    }
    await assert.rejects(
      fixture.repository.listAuthorities('unsupported', undefined, 10),
      /unsupported authority scan prefix/
    );
    scan.mock.restore();
  }
});

function testLocationStoreRepository(provider, now = () => new Date()) {
  return new internal.ZLinkLocationStoreRepository(
    provider,
    now,
    undefined,
    () => performance.now(),
    0
  );
}

function runtimeFor(store, options = {}) {
  const timers = options.timers ?? [];
  return new internal.ZLinkLocationRuntime({
    stores: {
      locationStore: options.locationStore ?? store,
      authorityStore: options.authorityStore ?? store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: options.ownerLeaseStore ?? store
    },
    ownerId: options.ownerId,
    events: options.events,
    options: options.locationOptions,
    monotonicNowMs: options.monotonicNowMs,
    now: () => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)),
    setTimer:
      options.setTimer ??
      ((callback, delayMs) => {
        timers.push({ callback, delayMs });
        return timers.length - 1;
      }),
    clearTimer: options.clearTimer ?? (() => {})
  });
}

async function waitForCondition(predicate, timeoutMs = 200) {
  const deadline = performance.now() + timeoutMs;
  while (!(await predicate())) {
    if (performance.now() >= deadline) {
      throw new Error('condition was not met before timeout');
    }
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
}

test('creation Store calculations follow authority and owner qualification', async (t) => {
  const now = new Date();
  const inner = new internal.ZLinkInMemoryProviderLocationStore(() => now);
  let armed = false;
  let unblock;
  let reached;
  let blockedPrefix;
  let conflictPending;
  let operationIndex = 0n;
  const reads = [];
  const provider = {
    scan: inner.scan.bind(inner),
    async read(key, signal) {
      if (armed) {
        reads.push(key.value);
        if (!conflictPending && key.value.startsWith(blockedPrefix)) {
          reached();
          await new Promise((resolve) => {
            unblock = resolve;
          });
        }
      }
      return inner.read(key, signal);
    },
    write: (request, signal) => {
      if (armed && conflictPending) {
        conflictPending = false;
        reads.length = 0;
        return Promise.resolve({ kind: 'conflict', storeNow: now });
      }
      return inner.write(request, signal);
    }
  };
  const repository = testLocationStoreRepository(provider, () => now);
  const descriptor = await ownedPlacementDescriptor(
    repository,
    'read-boundary',
    'read-boundary',
    30_000
  );
  descriptor.populationCapacity.actors.limit = 0;
  assert.equal(
    (await repository.updateMeshNode(descriptor)).status,
    internal.ZLinkLocationWriteStatus.Stored
  );
  for (const kind of ['reserve', 'completion']) {
    for (const prefix of ['authority\0', 'owner-lease\0']) {
      for (const rebuild of [false, true]) {
        await t.test(`${kind} waits for ${prefix.slice(0, -1)}, rebuild=${rebuild}`, async () => {
          const request = authorityReserveRequest(
            `read-boundary-${kind}-${prefix.slice(0, -1)}-${rebuild}`,
            descriptor,
            { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration }
          );
          let completion;
          if (kind === 'completion') {
            const reserved = await repository.reserve(request);
            assert.equal(reserved.kind, 'reserved');
            completion = {
              key: request.key,
              reservationId: reserved.reservationId,
              expectedStoreVersion: reserved.creating.storeVersion.value,
              target: request.target,
              completion: {
                kind: 'created',
                readyPayload: fixtureAuthorityPayload(request, 'ready'),
                terminal: {
                  operation: {
                    sourceNodeRid: descriptor.rid,
                    sourceNodeGeneration: descriptor.lifecycleGeneration,
                    operationId: { high: ++operationIndex, low: 1n }
                  },
                  terminalEnvelope: Buffer.from('terminal'),
                  operationDeadline: new Date(now.getTime() + 60_000)
                }
              }
            };
          }
          const arrived = new Promise((resolve) => {
            reached = resolve;
          });
          blockedPrefix = prefix;
          conflictPending = rebuild;
          reads.length = 0;
          armed = true;
          const operation =
            completion === undefined
              ? repository.reserve(request)
              : repository.completeCreation(completion);
          try {
            await arrived;
            await new Promise((resolve) => setImmediate(resolve));
            assert.equal(
              reads.some(
                (key) => key.startsWith('zlink:v12:capacity\0') || key.includes('counter')
              ),
              false,
              'Unqualified creation must not read shared calculation records.'
            );
          } finally {
            armed = false;
            unblock();
            assert.equal((await operation).kind, kind === 'reserve' ? 'reserved' : 'created');
          }
        });
      }
    }
  }
});

function authorityReserveRequest(globalId, descriptor, owner) {
  const request = {
    key: { kind: 'actor', globalId },
    intent: {
      stableType: 'Player',
      requestBytes: Buffer.alloc(16, 1)
    },
    target: {
      meshName: descriptor.meshName,
      nodeRid: descriptor.rid,
      nodeLifecycleGeneration: descriptor.lifecycleGeneration,
      owner
    },
    capacity: { actors: 1, spots: 0 }
  };
  return { ...request, creatingPayload: fixtureAuthorityPayload(request, 'creating') };
}

function fixtureAuthorityPayload(request, state) {
  const { key, intent, target } = request;
  return key.kind === 'actor'
    ? actorAuthorityPayload(key.globalId, target, state, intent.stableType)
    : encodeServiceUserSpotAuthorityPayload({
        state,
        stableType: intent.stableType,
        spotId: key.globalId,
        ownerId: target.owner.ownerId,
        ownerLeaseGeneration: target.owner.leaseGeneration,
        ownerMeshName: target.meshName,
        ownerNodeRid: String(target.nodeRid),
        ownerNodeGeneration: target.nodeLifecycleGeneration
      });
}

function rid(value) {
  return zlink.RoutingId.from(value);
}

function actor(ownerId, _generation) {
  return {
    meshName: 'play',
    actorType: 'player',
    actorId: 'actor-1',
    actorRef: {
      nodeRid: rid('node-1'),
      actorId: 'actor-1',
      objectGeneration: 1n,
      meshName: 'play'
    },
    ownerNodeRid: rid('node-1'),
    ownerNodeGeneration: 1n,
    spotId: 'play-entry-node-1',
    spotGeneration: 1n,
    spotKind: framework.ZLinkSpotKind.Entry,
    membershipEpoch: 1n,
    ownerId,
    updatedAt: new Date(0)
  };
}

function spot(ownerId, spotId) {
  return {
    meshName: 'play',
    spotId,
    spotType: 'game',
    spotGeneration: 1n,
    ownerNodeRid: rid('node-a'),
    ownerNodeGeneration: 1n,
    spotKind: framework.ZLinkSpotKind.User,
    ownerId,
    updatedAt: new Date(0)
  };
}

class FlakyOwnerLeaseStore {
  constructor(inner) {
    this.inner = inner;
    this.fail = false;
  }

  claimOwnerLease(ownerId, leaseTtlMs, signal) {
    return this.inner.claimOwnerLease(ownerId, leaseTtlMs, signal);
  }

  readOwnerLease(ownerId, signal) {
    return this.inner.readOwnerLease(ownerId, signal);
  }

  renewOwnerLease(token, leaseTtlMs, signal) {
    if (this.fail) {
      throw new Error('store unreachable');
    }
    return this.inner.renewOwnerLease(token, leaseTtlMs, signal);
  }

  releaseOwnerLease(token, signal) {
    return this.inner.releaseOwnerLease(token, signal);
  }
}

async function creationDescriptorFixture(objectKind = 'actor') {
  const inner = new internal.ZLinkInMemoryProviderLocationStore();
  const writes = [];
  let beforeWrite;
  const provider = {
    read: inner.read.bind(inner),
    scan: inner.scan.bind(inner),
    async write(request, signal) {
      writes.push(request);
      const action = beforeWrite;
      beforeWrite = undefined;
      if (action !== undefined) await action();
      return inner.write(request, signal);
    }
  };
  const repository = testLocationStoreRepository(provider);
  const owner = (await repository.claimOwnerLease('creation-owner', 30_000)).token;
  const descriptor = {
    ...placementDescriptor('creation-node', 'Player', 1, 0, 0),
    ownerId: owner.ownerId,
    leaseGeneration: owner.leaseGeneration
  };
  if (objectKind === 'user_spot') {
    descriptor.objectCapabilities[0].objectKind = objectKind;
    descriptor.objectCapabilities[0].limit = 1;
    descriptor.populationCapacity.spotTypes = [
      { objectKind, stableType: 'Player', active: 0, reserved: 0, limit: 1 }
    ];
  }
  await repository.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  const descriptorKey = writes
    .at(-1)
    .mutations.find(
      (m) =>
        m.kind === 'put' && JSON.parse(Buffer.from(m.bytes).toString()).descriptor !== undefined
    ).key;
  const request = authorityReserveRequest('creation-actor', descriptor, owner);
  const payload = Buffer.from('{}');
  request.intent = {
    ...request.intent,
    requestBytes: payload
  };

  request.key.kind = objectKind;
  request.creatingPayload = fixtureAuthorityPayload(request, 'creating');
  if (objectKind === 'user_spot')
    request.capacity = {
      actors: 0,
      spots: 1,
      spotType: { objectKind, stableType: 'Player', count: 1 }
    };
  const reserved = await repository.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  const transition = {
    key: request.key,
    target: request.target,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value
  };
  writes.length = 0;
  return {
    inner,
    provider,
    repository,
    writes,
    request,
    transition,
    descriptorKey,
    reserved,
    beforeWrite(action) {
      beforeWrite = action;
    },
    async republish(change = {}) {
      const read = await inner.read(descriptorKey);
      const record = JSON.parse(Buffer.from(read.value.bytes).toString());
      Object.assign(record.descriptor, change);
      assert.equal(
        (
          await inner.write({
            conditions: [],
            mutations: [
              { kind: 'put', key: descriptorKey, bytes: Buffer.from(JSON.stringify(record)) }
            ]
          })
        ).kind,
        'applied'
      );
    }
  };
}

async function applyCreationTransition(fixture, transition) {
  const result =
    transition === 'Reserve'
      ? await fixture.repository.reserve(fixture.request)
      : transition === 'Commit'
        ? await fixture.repository.commit({
            ...fixture.transition,
            readyPayload: fixtureAuthorityPayload(fixture.request, 'ready')
          })
        : await fixture.repository.abort(fixture.transition);
  assert.equal(
    result.kind,
    { Reserve: 'reserved', Commit: 'committed', Abort: 'aborted' }[transition]
  );
}

for (const objectKind of ['actor', 'user_spot']) {
  for (const transition of ['Reserve', 'Commit', 'Abort']) {
    test(`creationTransitionsFenceOwnerLeaseAndDescriptorVersion:${transition}:${objectKind}`, async () => {
      const fixture = await creationDescriptorFixture(objectKind);
      if (transition === 'Reserve') await fixture.repository.abort(fixture.transition);
      fixture.writes.length = 0;
      const descriptor = await fixture.inner.read(fixture.descriptorKey);
      await applyCreationTransition(fixture, transition);
      const conditions = fixture.writes[0].conditions;
      const expectedLimits = objectKind === 'actor' ? 1 : 2;
      const marker =
        'authority-isolation\0' +
        (objectKind === 'actor' ? 'actor' : 'spot') +
        '\0' +
        fixture.request.key.globalId;
      assert.equal(conditions.length, transition === 'Reserve' ? 7 + expectedLimits : 4);
      assert.equal(
        conditions.filter((c) => c.kind === 'missing' && c.key.value === marker).length,
        1
      );
      assert.equal(
        conditions.filter((condition) => condition.kind === 'sumAtMost').length,
        transition === 'Reserve' ? expectedLimits : 0
      );
      assert.ok(fixture.writes[0].mutations.some((mutation) => mutation.kind === 'add'));
      assert.ok(
        conditions.some((c) => c.kind === 'value' && c.key.value === 'owner-lease\0creation-owner')
      );
      assert.ok(
        conditions.some(
          (c) =>
            c.kind === 'version' &&
            c.key.value === fixture.descriptorKey.value &&
            c.expected.value === descriptor.value.version.value
        )
      );
    });
    test(`sameLifecycleDescriptorRepublishRebuildsQualifiedConflict:${transition}:${objectKind}`, async () => {
      const fixture = await creationDescriptorFixture(objectKind);
      if (transition === 'Reserve') await fixture.repository.abort(fixture.transition);
      fixture.writes.length = 0;
      fixture.beforeWrite(() => fixture.republish());
      await applyCreationTransition(fixture, transition);
      assert.equal(fixture.writes.length, transition === 'Reserve' ? 3 : 2);
      if (transition === 'Reserve') {
        assert.deepEqual(fixture.writes[1].mutations, []);
        assert.ok(
          fixture.writes[1].conditions.every((condition) => condition.kind === 'sumAtMost')
        );
      }
    });
  }
}

test('ownerSweepReleasesEndedLifecycleReservation', async () => {
  const fixture = await creationDescriptorFixture();
  await fixture.republish({ lifecycleGeneration: '2' });
  assert.equal(
    (await fixture.repository.listMeshNodes('play')).items[0].populationCapacity.actors.reserved,
    1
  );
  assert.equal(await fixture.repository.removeAllByOwner(fixture.request.target.owner), 1n);
  const key = authorityKeys.encodeAuthorityKey('actor', fixture.request.key.globalId);
  assert.equal((await fixture.repository.readAuthority(key)).kind, 'missing');
  const after = (await fixture.repository.listMeshNodes('play')).items;
  assert.equal(after.length, 1);
  assert.equal(after[0].lifecycleGeneration, 2n);
  assert.equal(after[0].populationCapacity.actors.reserved, 0);
  assert.equal(await fixture.repository.removeAllByOwner(fixture.request.target.owner), 0n);
});

test('ownerSweepRetainsReservationWhenLeaseChangesDuringEndedRelease', async () => {
  const fixture = await creationDescriptorFixture();
  const owner = fixture.request.target.owner;
  await fixture.republish({ lifecycleGeneration: '2' });
  fixture.beforeWrite(async () => {
    assert.equal(await fixture.repository.releaseOwnerLease(owner), 'released');
    assert.equal((await fixture.repository.claimOwnerLease(owner.ownerId, 30_000)).kind, 'claimed');
  });
  assert.equal(await fixture.repository.removeAllByOwner(owner), 0n);
  const key = authorityKeys.encodeAuthorityKey('actor', fixture.request.key.globalId);
  assert.equal((await fixture.repository.readAuthority(key)).kind, 'snapshot');
});

test('previousLifecycleCommitIsRejected', async () => {
  const fixture = await creationDescriptorFixture();
  fixture.beforeWrite(() => fixture.republish({ lifecycleGeneration: '2' }));
  assert.equal(
    (await fixture.repository.commit({ ...fixture.transition, readyPayload: fixtureAuthorityPayload(fixture.request, 'ready') }))
      .kind,
    'stale'
  );
  assert.equal(fixture.writes.length, 1);
});

test('acceptedCreationCompletesWhileTargetDraining', async () => {
  const fixture = await creationDescriptorFixture();
  await fixture.republish({ state: 'draining' });
  await applyCreationTransition(fixture, 'Commit');
});

test('sameLifecycleDescriptorRepublishRebuildsQualifiedConflictWithoutRepeatingFactory', async () => {
  const fixture = await creationDescriptorFixture();
  const {
    ZLinkActorPlacementCoordinator
  } = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
  const coordinator = new ZLinkActorPlacementCoordinator({ store: fixture.repository });
  const current = fixture.reserved.creating;
  const target = fixture.request.target;
  const record = {
    actorId: fixture.request.key.globalId,
    stableType: 'Player',
    correlation: 1n,
    operation: { high: 1n, low: 2n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    deadlineUnixMs: BigInt(Date.now() + 1000),
    reservation: {
      reservationId: fixture.reserved.reservationId,
      expectedStoreVersion: current.storeVersion.value,
      objectGeneration: current.objectGeneration,
      authorityOwnerGeneration: current.authorityOwnerGeneration,
      targetNodeRid: String(target.nodeRid),
      targetNodeGeneration: target.nodeLifecycleGeneration,
      targetOwnerId: target.owner.ownerId,
      targetOwnerLeaseGeneration: target.owner.leaseGeneration,
      pendingCapacityDelta: 1
    }
  };
  let factoryCalls = 0;
  let callbackCalls = 0;
  const factory = {
    async create() {
      factoryCalls++;
      return {
        result: 'created',
        actor: {
          actorId: record.actorId,
          nodeRid: target.nodeRid,
          objectGeneration: current.objectGeneration,
          meshName: target.meshName
        },
        entrySpotId: 'play-entry-00000000-0000-4000-8000-000000000001',
        entrySpotGeneration: 1n,
        onPublished() {
          callbackCalls++;
        }
      };
    }
  };
  fixture.beforeWrite(() => fixture.republish());
  assert.equal(
    (await coordinator.handleRemoteCreate(record, factory.create, new AbortController().signal))
      .tail.createResult,
    'created'
  );
  assert.equal(fixture.writes.length, 2);
  assert.equal(factoryCalls, 1);
  assert.equal(callbackCalls, 1);
});

test('#2646 owner sweep preserves publisher descriptors in both stores', async () => {
  for (const store of [
    testInMemoryLocationStore(),
    testLocationStoreRepository(new internal.ZLinkInMemoryProviderLocationStore())
  ]) {
    const owner = await store.claimOwnerLease('cleanup-owner', 30_000);
    assert.equal(owner.kind, 'claimed');
    await store.updateMeshNode(
      {
        ...placementDescriptor('cleanup-node', 'Player', 100, 0, 0),
        ownerId: owner.token.ownerId,
        leaseGeneration: owner.token.leaseGeneration
      },
      internal.ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(await store.removeAllByOwner(owner.token), 0n);
    assert.equal((await store.listMeshNodes('play')).items.length, 1);
    assert.equal((await store.readOwnerLease(owner.token.ownerId)).kind, 'found');
  }
});

test('#2646 stop observes an in-flight cleanup and starts no release after deadline', async () => {
  let finish;
  let entered;
  const started = new Promise((resolve) => {
    entered = resolve;
  });
  const pending = new Promise((resolve) => {
    finish = resolve;
  });
  const store = testInMemoryLocationStore();
  const runtime = runtimeFor(store, {
    locationStore: {
      async removeAllByOwner(_owner, signal) {
        entered();
        await pending;
        signal.throwIfAborted();
        return 0n;
      }
    }
  });
  await runtime.start(rid('cleanup-node'));
  const controller = new AbortController();
  let settled = false;
  const stop = runtime.stop(controller.signal).finally(() => {
    settled = true;
  });
  const deadline = createDeadlineExceededError('Stop deadline exceeded.');
  const failure = assert.rejects(stop, { cause: deadline });
  await started;
  controller.abort(deadline);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, false);
  finish();
  await failure;
  assert.equal((await store.readOwnerLease(runtime.ownerId)).kind, 'found');
});

test('#2646 stop preserves replacement leases before and after deadline', async () => {
  const store = testInMemoryLocationStore();
  let sweeps = 0;
  const runtime = runtimeFor(store, {
    ownerId: 'deadline-owner',
    locationStore: {
      async removeAllByOwner() {
        sweeps++;
        return 0n;
      }
    }
  });
  await runtime.start(rid('deadline-node'));
  const old = runtime.currentOwnerToken;
  await store.releaseOwnerLease(old);
  const replacement = await store.claimOwnerLease(old.ownerId, 30_000);
  const controller = new AbortController();
  const deadline = createDeadlineExceededError('Stop deadline exceeded.');
  controller.abort(deadline);
  await assert.rejects(runtime.stop(controller.signal), { cause: deadline });
  assert.equal(sweeps, 0);
  assert.deepEqual((await store.readOwnerLease(old.ownerId)).token, replacement.token);

  const replacedRuntime = runtimeFor(store, { ownerId: 'replaced-live-owner' });
  await replacedRuntime.start(rid('replaced-live-node'));
  const previous = replacedRuntime.currentOwnerToken;
  await store.releaseOwnerLease(previous);
  const liveReplacement = await store.claimOwnerLease(previous.ownerId, 30_000);
  await replacedRuntime.stop();
  assert.deepEqual((await store.readOwnerLease(previous.ownerId)).token, liveReplacement.token);
});

test('#2646 owner sweep deletes matching authority and preserves another owner', async () => {
  for (const store of [
    testInMemoryLocationStore(),
    testLocationStoreRepository(new internal.ZLinkInMemoryProviderLocationStore())
  ]) {
    const owner = await store.claimOwnerLease('authority-cleanup-owner', 30_000);
    const other = await store.claimOwnerLease('authority-other-owner', 30_000);
    for (const token of [owner.token, other.token]) {
      const descriptor = {
        ...placementDescriptor(token.ownerId, 'Player', 100, 0, 0),
        ownerId: token.ownerId,
        leaseGeneration: token.leaseGeneration
      };
      await store.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim);
      assert.equal(
        (await store.reserve(authorityReserveRequest(token.ownerId, descriptor, token))).kind,
        'reserved'
      );
    }
    assert.equal(await store.removeAllByOwner({ ...owner.token, leaseGeneration: 999n }), 0n);
    assert.equal(await store.removeAllByOwner(owner.token), 1n);
    assert.equal(
      (await store.readAuthority(authorityKeys.encodeAuthorityKey('actor', owner.token.ownerId)))
        .kind,
      'missing'
    );
    assert.equal(
      (await store.readAuthority(authorityKeys.encodeAuthorityKey('actor', other.token.ownerId)))
        .kind,
      'snapshot'
    );
    assert.equal((await store.listMeshNodes('play')).items.length, 2);
  }
});
