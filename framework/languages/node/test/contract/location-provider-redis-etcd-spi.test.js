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
  supportsResponseLoss: false,
  knownDefects: new Map([
    ['spi.snapshot-clock', '#28 fixture spi.snapshot-clock: later pages report the current clock.']
  ])
});

locationContract('redis', redisFixture);
relocationContract('redis', redisFixture);
locationContract('etcd', etcdFixture, {
  knownDefects: new Map([
    [
      'spi.unknown-commit-reconstruction',
      '#28 fixture spi.unknown-commit-reconstruction: etcd returns its stopped error on abort.'
    ]
  ])
});
