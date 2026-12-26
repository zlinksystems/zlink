const assert = require('node:assert/strict');
const { test } = require('node:test');
const frameworkInternal = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const { etcdFixture } = require('./helpers/etcd-fixture');

function version(value) {
  return { value };
}

test('etcd Location Store persists and validates a 10,100-participant inventory as bounded pages', async (t) => {
  const fixture = await etcdFixture(t, { namespacePrefix: 'aggregate-inventory-pages' });
  if (fixture === undefined) return;
  const store = fixture.location;
  const inventory = new frameworkInternal.ZLinkAggregateInventoryStore(store);
  const aggregateId = '33333333-3333-4333-8333-333333333333';
  const request = {
    aggregateId: { value: aggregateId },
    aggregateGeneration: 1n,
    participants: Array.from({ length: 10_100 }, (_, index) => ({
      authorityKey: encodeAuthorityKey('actor', index.toString().padStart(5, '0')),
      expectedStoreVersion: version(`version-${index}`),
      ownerTransition: 'newOwner',
      authorityPayload: Buffer.from(`authority-${index}`),
      membershipMutation: Buffer.from(`membership-${index}`)
    })),
    targetDescriptor: { meshName: 'play', rid: 'node-b' },
    targetDescriptorLifecycleGeneration: 2n,
    capacity: {
      actors: 10_099,
      spots: 1,
      spotType: { objectKind: 'user_spot', stableType: 'lobby', count: 1 }
    },
    targetOwner: { ownerId: 'owner-b', leaseGeneration: 2n }
  };

  const digest = Buffer.from(await inventory.store(request), 'hex');
  const restored = await inventory.read(
    { aggregateId: request.aggregateId, aggregateGeneration: request.aggregateGeneration },
    digest
  );
  assert.equal(restored.length, 10_100);
  assert.equal(restored[0].authorityKey, 'zla1:a:5:00000');
  assert.equal(restored[10_099].authorityKey, 'zla1:a:5:10099');

  const logicalPrefix = `zlink:v11:aggregate-inventory:${aggregateId}:1:`;
  const values = [];
  let cursor;
  do {
    const page = await store.scan({
      prefix: logicalPrefix,
      ...(cursor === undefined ? {} : { cursor }),
      limit: 1_000
    });
    assert.equal(page.kind, 'page');
    values.push(...page.value.items);
    cursor = page.value.nextCursor;
  } while (cursor !== undefined);

  assert.equal(values.filter((item) => item.key.value.endsWith('root')).length, 1);
  const pages = values.filter((item) => item.key.value.includes(':page:'));
  assert.ok(pages.length > 1);
  for (const item of pages) {
    assert.ok(item.value.bytes.byteLength <= frameworkInternal.ZLINK_PROVIDER_MAX_VALUE_BYTES);
    const decoded = JSON.parse(Buffer.from(item.value.bytes).toString('utf8'));
    assert.ok(decoded.entries.length <= 1_024);
    assert.ok(decoded.children.length <= 1_024);
  }

  const damaged = pages[0];
  await store.write({
    conditions: [{ kind: 'version', key: damaged.key, expected: damaged.value.version }],
    mutations: [{ kind: 'put', key: damaged.key, bytes: Buffer.from('damaged') }]
  });
  await assert.rejects(
    inventory.read(
      { aggregateId: request.aggregateId, aggregateGeneration: request.aggregateGeneration },
      digest
    ),
    /checksum|Invalid inventory page/
  );
});
