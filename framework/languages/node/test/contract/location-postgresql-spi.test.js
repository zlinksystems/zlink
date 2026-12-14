const assert = require('node:assert/strict');
const test = require('node:test');
const { MAX_TIME_MS } = require('../../packages/framework/dist/internal');
const {
  key,
  locationContract,
  put,
  read,
  relocationContract,
  write
} = require('./helpers/provider-spi-contract');
const { postgresqlFixture } = require('./helpers/postgresql-fixture');

locationContract('postgresql', postgresqlFixture);
relocationContract('postgresql', postgresqlFixture);

const liveRetentionMs = 10000;
const maximumStoreTime = Number(MAX_TIME_MS);
const upperBoundClock = maximumStoreTime - liveRetentionMs;

function check(name, body) {
  test(name, async (t) => {
    const fixture = await postgresqlFixture(t);
    if (fixture) await body(fixture);
  });
}

check(
  'PostgreSQL rejects Location expiry above Store time bound (08 §3.2:112-115)',
  ({ atStoreTime }) =>
    atStoreTime(upperBoundClock, async ({ location }) => {
      const applied = await write(location, [put('at-limit', 'value', liveRetentionMs)]);
      assert.equal(applied.kind, 'applied');
      assert.equal(applied.storeNow.getTime(), upperBoundClock);
      const found = await read(location, 'at-limit');
      assert.equal(found.kind, 'found');
      assert.equal(found.value.expiresAt.getTime(), maximumStoreTime);

      await assert.rejects(
        write(location, [put('over-limit', 'value', liveRetentionMs + 1)]),
        RangeError
      );
      const retained = await read(location, 'at-limit');
      await assert.rejects(
        write(
          location,
          [
            { kind: 'delete', key: key('at-limit') },
            put('valid-put'),
            put('over-limit', 'value', liveRetentionMs + 1)
          ],
          [{ kind: 'missing', key: key('at-limit') }]
        ),
        RangeError
      );
      assert.deepEqual(await read(location, 'at-limit'), retained);
      assert.equal((await read(location, 'valid-put')).kind, 'missing');

      await write(location, [put('corrupt-counter', 'invalid')]);
      const counter = await read(location, 'corrupt-counter');
      await assert.rejects(
        write(location, [
          { kind: 'add', key: key('corrupt-counter'), delta: 1n },
          put('over-limit', 'value', liveRetentionMs + 1)
        ]),
        RangeError
      );
      assert.deepEqual(await read(location, 'corrupt-counter'), counter);
      assert.equal((await read(location, 'over-limit')).kind, 'missing');
    })
);

check(
  'PostgreSQL rejects Relocation expiry above Store time bound (08 §3.2:112-115)',
  ({ atStoreTime }) =>
    atStoreTime(upperBoundClock, async ({ relocation }) => {
      const reference = key('blob');
      const payload = Buffer.from([0, 255, 17]);
      const stored = await relocation.put(reference, payload, liveRetentionMs);
      assert.equal(stored.kind, 'stored');
      assert.equal(stored.storeNow.getTime(), upperBoundClock);
      assert.equal(stored.expiresAt.getTime(), maximumStoreTime);

      const renewed = await relocation.renew(reference, liveRetentionMs);
      assert.equal(renewed.kind, 'renewed');
      assert.equal(renewed.storeNow.getTime(), upperBoundClock);
      assert.equal(renewed.expiresAt.getTime(), maximumStoreTime);

      const absent = key('over-limit');
      const tooLong = liveRetentionMs + 1;
      await assert.rejects(relocation.put(absent, payload, tooLong), RangeError);
      assert.equal((await relocation.read(absent)).kind, 'missing');

      await assert.rejects(relocation.renew(reference, tooLong), RangeError);
      const unchanged = await relocation.read(reference);
      assert.equal(unchanged.kind, 'found');
      assert.deepEqual(Buffer.from(unchanged.bytes), payload);
      assert.deepEqual(unchanged.expiresAt, renewed.expiresAt);
    })
);

check(
  'PostgreSQL Location Store rejects invalid retention and rounds fractions up',
  async ({ location }) => {
    for (const retentionMs of [0, -1, Infinity, NaN]) {
      await assert.rejects(
        write(location, [put(`invalid-retention-${String(retentionMs)}`, 'value', retentionMs)]),
        RangeError
      );
    }
    const fractional = await write(location, [put('fractional-retention', 'value', 1.5)]);
    assert.equal(fractional.kind, 'applied');
    assert.equal(
      (await read(location, 'fractional-retention')).value.expiresAt.getTime(),
      fractional.storeNow.getTime() + 2
    );
    const accepted = await write(location, [put('integer-retention', 'value', 2)]);
    assert.equal(accepted.kind, 'applied');
  }
);

check(
  'PostgreSQL Relocation Store rejects invalid retention and rounds fractions up',
  async ({ relocation }) => {
    for (const retentionMs of [0, -1, Infinity, NaN]) {
      await assert.rejects(
        relocation.put(
          key(`invalid-retention-${String(retentionMs)}`),
          Buffer.from('value'),
          retentionMs
        ),
        RangeError
      );
      await assert.rejects(
        relocation.renew(key(`invalid-retention-${String(retentionMs)}`), retentionMs),
        RangeError
      );
    }
    const fractional = await relocation.put(key('fractional-retention'), Buffer.from('value'), 1.5);
    assert.equal(fractional.kind, 'stored');
    assert.equal(fractional.expiresAt.getTime(), fractional.storeNow.getTime() + 2);
    const fractionalRenewal = await relocation.renew(key('fractional-retention'), 1.5);
    assert.equal(fractionalRenewal.kind, 'renewed');
    assert.equal(
      fractionalRenewal.expiresAt.getTime(),
      fractionalRenewal.storeNow.getTime() + 2
    );
    const stored = await relocation.put(key('integer-retention'), Buffer.from('value'), 2);
    assert.equal(stored.kind, 'stored');
    const renewed = await relocation.renew(key('integer-retention'), 3);
    assert.equal(renewed.kind, 'renewed');
  }
);

// PostgreSQL provider 08 §9:297,302-305 defines the expiry update for identical bytes.
check(
  'PostgreSQL identical Relocation Put updates expiry (08 §9:297,302-305)',
  async ({ relocation }) => {
    const reference = key('same-bytes');
    const payload = Buffer.from('payload');
    const first = await relocation.put(reference, payload, 1000);
    const repeated = await relocation.put(reference, payload, 2000);
    assert.equal(repeated.kind, 'alreadyStored');
    assert.equal(repeated.expiresAt.getTime(), repeated.storeNow.getTime() + 2000);
    assert.ok(repeated.expiresAt > first.expiresAt);
    assert.deepEqual((await relocation.read(reference)).expiresAt, repeated.expiresAt);
  }
);

// PostgreSQL provider 08 §9:297-304 uses expires_ms <= Store time for all blob operations.
check(
  'PostgreSQL Relocation expiry boundary (08 §9:297-304)',
  async ({ relocation, atRelocationExpiry }) => {
    const payload = Buffer.from('payload');
    async function atExpiry(operation, apply) {
      const reference = key(`boundary-${operation}`);
      const { expiresAt } = await relocation.put(reference, payload, 1000);
      return atRelocationExpiry(expiresAt, apply, reference);
    }
    assert.equal((await atExpiry('read', (store, ref) => store.read(ref))).kind, 'missing');
    assert.equal((await atExpiry('renew', (store, ref) => store.renew(ref, 1000))).kind, 'missing');
    assert.equal(
      (await atExpiry('put', (store, ref) => store.put(ref, payload, 1000))).kind,
      'stored'
    );
  }
);
