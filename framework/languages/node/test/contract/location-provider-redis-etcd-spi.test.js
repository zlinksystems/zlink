const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const { locationContract } = require('./helpers/provider-spi-contract');
const { etcdFixture } = require('./helpers/etcd-fixture');

function inMemoryFixture() {
  let now = 1_700_000_000_000;
  const location = createEmptyInMemoryLocationStoreForTesting(() => new Date(now));
  return {
    location,
    atStoreTime(target, apply) {
      now = Number(target);
      return apply({ location });
    }
  };
}

locationContract('in-memory', inMemoryFixture, {
  // The fixture uses hold-proxy transport infrastructure, which in-memory does not have.
  supportsResponseLoss: false
});

locationContract('etcd', etcdFixture);
