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
  skipIds: new Map([
    ['spi.unknown-commit-reconstruction', 'In-memory writes have no transport response to lose.'],
    ['spi.retention-upper-bound', 'Base in-memory provider does not enforce the proposed expiry bound.'],
    ['spi.snapshot-clock', 'Base in-memory provider reports the current clock on later pages.'],
    ['store.close-drains', 'In-memory Store has no I/O or disposal method.'],
    ['store.close-from-completion', 'In-memory Store has no I/O or disposal method.']
  ])
});

const baseLocationSkips = new Map([
  ['spi.retention-upper-bound', 'Base providers do not enforce the proposed expiry bound.'],
  ['store.close-drains', 'Base Redis disposal does not drain a held operation.']
]);
locationContract('redis', redisFixture, { skipIds: baseLocationSkips });
relocationContract('redis', redisFixture, {
  skipIds: new Map([
    ['put-identity', 'Base Redis keeps the first expiry for an identical blob.'],
    ['renew-delete-expiry', 'Base Redis follows its existing expiry boundary.'],
    ['retention-upper-bound', 'Base Redis does not enforce the proposed expiry bound.'],
    ['reference-bounds', 'Base Redis accepts an unpaired surrogate reference.'],
    ['store.close-drains', 'Base Redis disposal does not drain a held operation.']
  ])
});
locationContract('etcd', etcdFixture, {
  skipIds: new Map([
    ['spi.retention-upper-bound', 'Base etcd does not enforce the proposed expiry bound.'],
    ['spi.unknown-commit-reconstruction', 'Base etcd returns its stopped error on abort.']
  ])
});
