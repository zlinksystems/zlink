const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { etcdFixture } = require('./helpers/etcd-fixture');

test('in-memory Store provider rounds 1.5 ms retention up to 2 ms', async () => {
  const now = new Date(1000);
  const key = { value: 'fractional-retention' };
  const memory = new ZLinkInMemoryProviderLocationStore(() => now);
  await memory.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Uint8Array.of(1), retentionMs: 1.5 }]
  });
  assert.equal((await memory.read(key)).value.expiresAt.getTime(), 1002);
});

test('etcd Store provider rounds 1.5 ms retention up to 2 ms', async (t) => {
  const fixture = await etcdFixture(t, { namespacePrefix: 'retention', clockMs: 1000n });
  if (fixture === undefined) return;
  const key = { value: 'fractional-retention' };
  await fixture.location.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Uint8Array.of(1), retentionMs: 1.5 }]
  });
  assert.equal((await fixture.location.read(key)).value.expiresAt.getTime(), 1002);
});
