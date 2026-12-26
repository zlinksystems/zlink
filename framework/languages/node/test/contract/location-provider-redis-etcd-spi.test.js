const { locationContract } = require('./helpers/provider-spi-contract');
const { etcdFixture } = require('./helpers/etcd-fixture');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

function inMemoryFixture() {
  let now = 1_700_000_000_000;
  const location = new ZLinkInMemoryProviderLocationStore(() => new Date(now));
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
