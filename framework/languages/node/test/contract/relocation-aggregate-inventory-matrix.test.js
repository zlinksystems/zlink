'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const {
  ZLinkAggregateInventoryStore
} = require('../../packages/framework/dist/runtime/locations/aggregate-inventory-store');
const {
  storeKey
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { ZLinkEtcdLocationStore } = require('../../packages/framework-locations-etcd/dist');
const { prepareEtcdNamespace, testEtcdEndpoint } = require('./helpers/etcd-fixture');
const { fixtureInventory, providerKey } = require('./helpers/aggregate-inventory-golden');

const rejectedInventoryErrors = {
  'missing-page': /inventory.*missing.*:page:/i,
  'missing-participant': /inventory.*missing.*:membershipMutation/i,
  'damaged-participant': /inventory participant checksum/i,
  'damaged-page': /inventory page checksum/i,
  'reordered-leaf-entries': /inventory.*order/i,
  'reordered-page-index': /inventory.*order/i
};

const matrixMode = process.env.ZLINK_INVENTORY_MATRIX_MODE;
const endpoint = testEtcdEndpoint();
if (!matrixMode) {
  test(
    'etcd inventory matrix',
    { skip: 'Set ZLINK_INVENTORY_MATRIX_MODE to run the matrix' },
    () => {}
  );
} else if (!endpoint) {
  test(
    'etcd inventory matrix',
    { skip: 'ZLINK_ETCD_TEST_ENDPOINT is required to run the matrix' },
    () => {}
  );
} else {
  assert(['write', 'mutate', 'read'].includes(matrixMode));
  const golden = require(process.env.ZLINK_INVENTORY_MATRIX_GOLDEN);
  const accepted = [...golden.cases.filter(({ name }) => name !== 'empty-0'), golden.directJoin];
  const vectors = matrixMode === 'mutate' ? golden.rejected : [...accepted, ...golden.rejected];
  for (const vector of vectors) {
    test(`etcd inventory matrix: ${vector.name}`, async () => {
      const prefix = process.env.ZLINK_INVENTORY_MATRIX_PREFIX;
      assert(prefix);
      const namespace = `${prefix}:${vector.name}`;
      const namespaceHandle = await prepareEtcdNamespace(endpoint, namespace);
      const provider = new ZLinkEtcdLocationStore({
        endpoints: [endpoint],
        namespace
      });
      try {
        const base = vector.base ? accepted.find(({ name }) => name === vector.base) : vector;
        const { fence, records, entries, participants, digest } = fixtureInventory(base);
        const inventory = new ZLinkAggregateInventoryStore(provider);
        if (matrixMode === 'write') {
          assert.equal(await inventory.store({ ...fence, participants }), digest);
          for (const [key, bytes] of records) {
            const record = await provider.read(storeKey(key));
            assert.equal(record.kind, 'found', key);
            assert.deepEqual(Buffer.from(record.value.bytes), bytes, key);
          }
        } else if (matrixMode === 'mutate') {
          const keys = [
            ...[...records.keys()].filter((key) => key.endsWith(':root')),
            ...(vector.removeKeys ?? []).map(providerKey),
            ...(vector.replaceRecords ?? []).map(({ key }) => providerKey(key))
          ];
          for (const key of keys) {
            const current = await provider.read(storeKey(key));
            assert.equal(current.kind, 'found', key);
            assert.deepEqual(Buffer.from(current.value.bytes), records.get(key), key);
          }
          const reply = await provider.write({
            conditions: [],
            mutations: [
              ...(vector.removeKeys ?? []).map((key) => ({
                kind: 'delete',
                key: storeKey(providerKey(key))
              })),
              ...(vector.replaceRecords ?? []).map(({ key, hex }) => ({
                kind: 'put',
                key: storeKey(providerKey(key)),
                bytes: Buffer.from(hex, 'hex')
              }))
            ]
          });
          assert.equal(reply.kind, 'applied');
        } else {
          const expectedDigest = Buffer.from(vector.rootDigestSha256 ?? digest, 'hex');
          if (vector.base) {
            const error = rejectedInventoryErrors[vector.name];
            assert(error instanceof RegExp, `Missing expected error for ${vector.name}`);
            await assert.rejects(() => inventory.read(fence, expectedDigest), error);
          } else {
            const restored = await inventory.read(fence, expectedDigest);
            assert.equal(restored.length, entries.length);
            for (const [
              index,
              { authorityPayload, membershipMutation, ...entry }
            ] of restored.entries()) {
              assert.deepEqual(entry, entries[index]);
              assert.deepEqual(Buffer.from(authorityPayload), participants[index].authorityPayload);
              assert.deepEqual(
                Buffer.from(membershipMutation),
                participants[index].membershipMutation
              );
            }
          }
        }
      } finally {
        try {
          await provider.dispose();
        } finally {
          if (matrixMode === 'read') await namespaceHandle.dispose();
          else await namespaceHandle.close();
        }
      }
    });
  }
}
