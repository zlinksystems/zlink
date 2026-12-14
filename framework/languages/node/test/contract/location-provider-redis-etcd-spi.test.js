const { locationContract, relocationContract } = require('./helpers/provider-spi-contract');
const { redisFixture, etcdFixture } = require('./helpers/redis-etcd-fixture');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

function inMemoryFixture() {
  let now = 1_700_000_000_000;
  const location = new ZLinkInMemoryProviderLocationStore(() => new Date(now));
  return {
    location,
    advanceClockTo(target) {
      now = Number(target);
    },
    atStoreTime(target, apply) {
      now = Number(target);
      return apply({ location });
    }
  };
}

locationContract('in-memory', inMemoryFixture, {
  // The fixture uses hold-proxy transport infrastructure, which in-memory does not have.
  supportsResponseLoss: false,
  // #28: in-memory does not satisfy fixture spi.snapshot-clock.
  excludedIds: new Set(['spi.snapshot-clock'])
});

locationContract('redis', redisFixture);
relocationContract('redis', redisFixture);
locationContract('etcd', etcdFixture);
