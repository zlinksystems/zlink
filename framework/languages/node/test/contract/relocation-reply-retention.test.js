const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { storeKey } = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  RelocationReplyStore
} = require('../../packages/framework/dist/runtime/locations/relocation-reply-store');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');

test('writer heartbeat preserves a corrupt reply row and renews the healthy row after it', async () => {
  const hourMs = 60 * 60 * 1000;
  let storeNow = new Date(0);
  const provider = createEmptyInMemoryLocationStoreForTesting(() => storeNow);
  const writer = { ownerId: 'writer', leaseGeneration: 1n };
  const lease = { kind: 'value', key: storeKey('writer-lease'), expected: Buffer.from('active') };
  const replies = new RelocationReplyStore(provider, () => lease);
  const relocationId = '11111111-1111-1111-1111-111111111111';
  const keyPrefix = `$zlink/relocation-reply/${relocationId}/source.1.41.1/`;
  const corruptOperationId = '00000000000000010000000000000001';
  const corruptKey = storeKey(keyPrefix + corruptOperationId);
  const healthyOperationId = '00000000000000010000000000000002';
  const healthyKey = storeKey(keyPrefix + healthyOperationId);
  const corruptBytes = Buffer.from('{');
  const healthyBytes = Buffer.from(
    `{"formatVersion":"1","objectKey":"zla1:a:5:actor","operationId":"${healthyOperationId}",` +
    `"relocationId":"${relocationId}","replyRouteId":"2",` +
    '"source":{"leaseGeneration":"1","nodeGeneration":"1","nodeRid":"41","ownerId":"source"},' +
    '"state":"accepted","writer":{"leaseGeneration":"1","ownerId":"writer"}}'
  );
  const seeded = await provider.write({
    conditions: [],
    mutations: [
      { kind: 'put', key: lease.key, bytes: lease.expected },
      { kind: 'put', key: corruptKey, bytes: corruptBytes, retentionMs: 24 * hourMs },
      { kind: 'put', key: healthyKey, bytes: healthyBytes, retentionMs: 24 * hourMs }
    ]
  });
  assert.equal(seeded.kind, 'applied');
  const before = await provider.read(corruptKey);
  const healthyBefore = await provider.read(healthyKey);
  assert.equal(before.kind, 'found');
  assert.equal(healthyBefore.kind, 'found');

  storeNow = new Date(12 * hourMs);
  await assert.rejects(
    replies.retain({
      relocationId,
      objectKey: 'zla1:a:5:actor',
      source: { ownerId: 'source', leaseGeneration: '1', nodeRid: '41', nodeGeneration: '1' },
      operationId: corruptOperationId,
      replyRouteId: '1'
    }, writer),
    (error) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost
  );
  const maintain = replies.acceptedRetentionAtHeartbeat(writer, new Date(11 * hourMs), storeNow);
  assert.equal(typeof maintain, 'function');
  await maintain();

  const after = await provider.read(corruptKey);
  assert.equal(after.kind, 'found');
  assert.deepEqual(after.value.bytes, corruptBytes);
  assert.deepEqual(after.value.version, before.value.version);
  assert.deepEqual(after.value.expiresAt, before.value.expiresAt);
  const healthyAfter = await provider.read(healthyKey);
  assert.equal(healthyAfter.kind, 'found');
  assert.deepEqual(healthyAfter.value.bytes, healthyBytes);
  assert.notDeepEqual(healthyAfter.value.version, healthyBefore.value.version);
  assert.deepEqual(healthyAfter.value.expiresAt, new Date(36 * hourMs));

  const scanned = [];
  for await (const row of replies.scan(relocationId)) scanned.push(row.operationId);
  assert.deepEqual(scanned, [healthyOperationId]);
});
