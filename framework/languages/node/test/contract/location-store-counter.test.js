const assert = require('node:assert/strict');
const test = require('node:test');
const { redisFixture, etcdFixture } = require('./helpers/redis-etcd-fixture');
const { postgresqlFixture } = require('./helpers/postgresql-fixture');
const { key, read, put } = require('./helpers/provider-spi-contract');
const {
  ZLINK_PROVIDER_MAX_WRITE_KEYS,
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/internal');

const memory = async () => {
  const store = new ZLinkInMemoryProviderLocationStore();
  return [store, store];
};

const pair = (fixture) => async (t) => {
  const stores = await fixture(t);
  if (stores) return [stores.location, stores.createLocation()];
};

const add = (key, delta) => ({ kind: 'add', key, delta });
const sumAtMost = (keys, delta, limit) => ({ kind: 'sumAtMost', keys, delta, limit });
const max = (1n << 63n) - 1n;
// At load ≤16 with direct connections, all 30 runs per provider met the deadline.
// PostgreSQL, etcd and Redis maxima were 384, 156 and 4 ms (/mnt/nas/work/logs/start/pgm3/logs/).
const concurrentAdds = 16;

async function value(store, key) {
  const result = await read(store, key.value);
  assert.equal(result.kind, 'found');
  return [Buffer.from(result.value.bytes).toString(), result.value.version];
}

for (const [name, fixture] of Object.entries({
  memory,
  redis: pair(redisFixture),
  etcd: pair(etcdFixture),
  postgresql: pair(postgresqlFixture)
})) {
  test(`${name} counter condition uses an exact sum and observes missing keys as zero`, async (t) => {
    const stores = await fixture(t);
    if (stores === undefined) return;
    const [store] = stores;
    const active = key('active');
    const pending = key('pending');
    const opaque = key('opaque');
    const large = 9_007_199_254_740_993n;
    await store.write({
      conditions: [],
      mutations: [put(active.value, String(large)), put(opaque.value, 'binary\0data')]
    });

    const reserved = await store.write({
      conditions: [sumAtMost([active, pending], 1n, large + 1n)],
      mutations: [add(pending, 1n)]
    });
    assert.equal(reserved.kind, 'applied');
    const [pendingValue, version] = await value(store, pending);
    assert.equal(pendingValue, '1');
    assert.deepEqual(reserved.putVersions, [{ key: pending, version }]);
    const rejected = await store.write({
      conditions: [sumAtMost([active, pending], 1n, large + 1n)],
      mutations: [add(pending, 1n)]
    });
    assert.equal(rejected.kind, 'conflict');
    assert.deepEqual(await value(store, pending), ['1', version]);
    assert.equal((await value(store, opaque))[0], 'binary\0data');

    await store.write({
      conditions: [],
      mutations: [put(active.value, String(max)), put(pending.value, String(max))]
    });
    assert.equal(
      (
        await store.write({
          conditions: [sumAtMost([active, pending], -max, max)],
          mutations: [add(active, -max)]
        })
      ).kind,
      'applied'
    );
    assert.equal((await value(store, active))[0], '0');

    const marker = key('marker');
    const mixed = await store.write({
      conditions: [
        sumAtMost([active], max + 1n, max + 1n),
        { kind: 'value', key: opaque, expected: Buffer.from('binary\0data') }
      ],
      mutations: [put(marker.value, 'created'), add(active, max), put(opaque.value, 'updated')]
    });
    assert.equal(mixed.kind, 'applied');
    assert.deepEqual(
      mixed.putVersions.map(({ key }) => key),
      [marker, active, opaque]
    );
    assert.equal((await value(store, active))[0], String(max));
    assert.equal((await value(store, marker))[0], 'created');
    assert.equal((await value(store, opaque))[0], 'updated');
  });

  test(`${name} rejects invalid counters without applying any mutation`, async (t) => {
    const stores = await fixture(t);
    if (stores === undefined) return;
    const [store] = stores;
    const counter = key('counter');
    const marker = key('marker');
    const missing = key('missing');
    await store.write({
      conditions: [],
      mutations: [put(counter.value, String(max)), put(marker.value, 'original')]
    });
    const original = await value(store, marker);
    const originalCounter = await value(store, counter);
    for (const mutation of [add(missing, -1n), add(counter, 1n), add(missing, max + 1n)]) {
      const result = await store.write({
        conditions: [],
        mutations: [put(marker.value, 'changed'), mutation]
      });
      assert.equal(result.kind, 'corrupt');
      assert.deepEqual(result.putVersions, []);
      assert.deepEqual(await value(store, marker), original);
      assert.deepEqual(await value(store, counter), originalCounter);
      assert.equal((await store.read(missing)).kind, 'missing');
    }

    for (const invalid of [
      'x',
      '+1',
      '-1',
      '01',
      '',
      '1\n',
      String(max + 1n),
      Buffer.from([0xb1])
    ]) {
      await store.write({ conditions: [], mutations: [put(counter.value, invalid)] });
      const before = await value(store, counter);
      for (const batch of [
        { conditions: [sumAtMost([counter], 0n, max)], mutations: [put(marker.value, 'changed')] },
        { conditions: [], mutations: [put(marker.value, 'changed'), add(counter, 1n)] }
      ]) {
        assert.equal((await store.write(batch)).kind, 'corrupt');
        assert.deepEqual(await value(store, counter), before);
        assert.deepEqual(await value(store, marker), original);
      }
    }
  });

  // Location SPI §2:147–166 (counter.atomicity).
  test(`${name} counter.atomicity`, async (t) => {
    const stores = await fixture(t);
    if (stores === undefined) return;
    const counter = key('counter');
    const results = await Promise.all(
      Array.from({ length: concurrentAdds }, (_, index) =>
        stores[index % stores.length].write({ conditions: [], mutations: [add(counter, 1n)] })
      )
    );
    assert.equal(results.filter(({ kind }) => kind === 'applied').length, concurrentAdds);
    assert.equal(results.filter(({ kind }) => kind === 'conflict').length, 0);
    assert.equal((await value(stores[0], counter))[0], String(concurrentAdds));

    const capacity = key('capacity');
    const reservations = await Promise.all(
      stores.map((store) =>
        store.write({
          conditions: [sumAtMost([capacity], 1n, 1n)],
          mutations: [add(capacity, 1n)]
        })
      )
    );
    assert.deepEqual(reservations.map(({ kind }) => kind).sort(), ['applied', 'conflict']);
    assert.equal((await value(stores[0], capacity))[0], '1');
  });

  test(`${name} includes counter keys in the write bound and rejects duplicates`, async (t) => {
    const stores = await fixture(t);
    if (stores === undefined) return;
    const [store] = stores;
    const keys = Array.from({ length: ZLINK_PROVIDER_MAX_WRITE_KEYS }, (_, index) =>
      key(`bound-${index}`)
    );
    const request = { conditions: [sumAtMost(keys, 1n, 1n)], mutations: [add(keys[0], 1n)] };
    assert.equal((await store.write(request)).kind, 'applied');
    await assert.rejects(
      store.write({ ...request, mutations: [add(key('extra'), 1n)] }),
      RangeError
    );
    await assert.rejects(
      store.write({
        conditions: [sumAtMost([keys[0], keys[0]], 0n, 1n)],
        mutations: []
      }),
      RangeError
    );
    await assert.rejects(
      store.write({
        conditions: [sumAtMost([keys[0]], 0n, 1n), { kind: 'missing', key: keys[0] }],
        mutations: []
      }),
      RangeError
    );
    await assert.rejects(
      store.write({
        conditions: [],
        mutations: [add(keys[0], 1n), put(keys[0].value, '0')]
      }),
      RangeError
    );
  });
}
