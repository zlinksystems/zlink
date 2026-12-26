const assert = require('node:assert/strict');
const test = require('node:test');
const { MAX_TIME_MS } = require('../../packages/framework/dist/internal');
const {
  key,
  locationContract,
  put,
  read,
  write
} = require('./helpers/provider-spi-contract');
const { postgresqlFixture } = require('./helpers/postgresql-fixture');

locationContract('postgresql', postgresqlFixture);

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
