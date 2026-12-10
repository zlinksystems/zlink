'use strict';

const assert = require('node:assert/strict');
const { createHash, randomFillSync } = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const { testRedisUrl, connectTestRedis } = require('./helpers/test-redis');
const { aggregateDescriptor } = require('./helpers/location-aggregate-fixture');
const frameworkInternal = require('../../packages/framework/dist/internal');
const redisLocations = require('../../packages/framework-locations-redis/dist');
const etcdLocations = require('../../packages/framework-locations-etcd/dist');
const { encodeAuthorityKey } = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const etcdAdmin = require('../../packages/framework-locations-etcd/dist/admin');
const {
  ZLinkInMemoryLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-location-store');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

const { ZLINK_PROVIDER_MAX_VALUE_BYTES } = frameworkInternal;

function maxRequestFixture() {
  const bytes = Buffer.alloc(ZLINK_PROVIDER_MAX_VALUE_BYTES);
  randomFillSync(bytes);
  assert.equal(bytes.byteLength, ZLINK_PROVIDER_MAX_VALUE_BYTES);
  return {
    bytes,
    reference: `inline-v1:${bytes.toString('base64url')}`,
    sha256: createHash('sha256').update(bytes).digest(),
    size: BigInt(bytes.byteLength)
  };
}

function repositoryOver(provider) {
  return new frameworkInternal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(),
    undefined,
    () => performance.now(),
    0
  );
}

async function reserveMaxRequestActor(store) {
  const request = maxRequestFixture();
  const owner = await store.claimOwnerLease('owner-a', 60_000);
  assert.equal(owner.kind, 'claimed');
  const target = {
    meshName: 'main',
    nodeRid: 'actor-node',
    nodeLifecycleGeneration: 1n,
    owner: owner.token
  };
  const descriptor = aggregateDescriptor(target, 1);
  descriptor.populationCapacity.actors.limit = 1;
  descriptor.objectCapabilities = [
    { objectKind: 'actor', stableType: 'player', policy: 'snapshot', hasSnapshotAdapter: true, limit: 0 }
  ];
  assert.equal(
    (await store.updateMeshNode(descriptor, frameworkInternal.ZLinkLocationWriteIntent.NewClaim))
      .status,
    frameworkInternal.ZLinkLocationWriteStatus.Stored
  );
  const key = { kind: 'actor', globalId: 'actor-1mib-request' };
  const reserved = await store.reserve({
    key,
    intent: {
      stableType: 'player',
      requestContentReference: request.reference,
      requestSha256: request.sha256,
      requestEncodedSize: request.size
    },
    target,
    creatingPayload: Buffer.from('creating'),
    capacity: { actors: 1, spots: 0 }
  });
  // The 1 MiB request must be storable: reserve is expected to succeed.
  assert.equal(reserved.kind, 'reserved');
  const snapshot = await store.readAuthority(encodeAuthorityKey(key.kind, key.globalId));
  assert.equal(snapshot.kind, 'snapshot');
  assert.equal(snapshot.pendingCreation.reservationId, reserved.reservationId);
  assert.equal(snapshot.pendingCreation.requestContentReference, 'record-v1');
  assert.equal(snapshot.pendingCreation.requestEncodedSize, BigInt(ZLINK_PROVIDER_MAX_VALUE_BYTES));
  assert.deepEqual(Buffer.from(snapshot.pendingCreation.requestSha256), request.sha256);
  const stored = Buffer.from(await store.readCreationRequest(reserved.reservationId));
  assert.deepEqual(stored, request.bytes);
  assert.equal(BigInt(stored.byteLength), snapshot.pendingCreation.requestEncodedSize);
  assert.deepEqual(createHash('sha256').update(stored).digest(), request.sha256);
  // Actor creation completes through completeCreation (commit is rejected for Actors).
  const terminalEnvelope = Buffer.from(
    fs.readFileSync(path.resolve(__dirname, 'fixtures/creation-terminal-node.hex'), 'utf8').trim(),
    'hex'
  );
  const committed = await store.completeCreation({
    key,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    completion: {
      kind: 'created',
      readyPayload: Buffer.from('ready'),
      terminal: {
        operation: {
          sourceNodeRid: { toHex: () => '00ff10', toString: () => 'source-node' },
          sourceNodeGeneration: 7n,
          operationId: { high: 0x1n, low: 0xabcdefn }
        },
        terminalEnvelope,
        operationDeadline: new Date(Date.now() + 60_000)
      }
    }
  });
  assert.equal(committed.kind, 'created');
  const ready = await store.readAuthority(encodeAuthorityKey(key.kind, key.globalId));
  assert.equal(ready.kind, 'snapshot');
  assert.equal(ready.allocation.state, 'active');
  assert.equal(ready.pendingCreation, undefined);
}

test('1 MiB creation request authority record: in-memory authority store', async () => {
  await reserveMaxRequestActor(new ZLinkInMemoryLocationStore(() => new Date()));
});

test('1 MiB creation request authority record: in-memory provider', async () => {
  await reserveMaxRequestActor(repositoryOver(new ZLinkInMemoryProviderLocationStore()));
});

test('1 MiB creation request authority record: redis provider', async (t) => {
  const client = await connectTestRedis(t);
  if (client === undefined) return;
  const prefix = `zlink:opaque:creation-1mib:${process.pid}:${Date.now()}`;
  const provider = new redisLocations.ZLinkRedisLocationStore({
    url: testRedisUrl,
    keyPrefix: prefix
  });
  try {
    await reserveMaxRequestActor(repositoryOver(provider));
  } finally {
    await provider.dispose();
    let cursor = '0';
    do {
      const page = await client.scan(cursor, { MATCH: `${prefix}:*`, COUNT: 100 });
      cursor = String(page.cursor);
      if (page.keys.length > 0) await client.del(page.keys);
    } while (cursor !== '0');
    await client.quit();
  }
});

test(
  '1 MiB creation request authority record: etcd provider',
  { skip: process.env.ZLINK_ETCD_TEST_ENDPOINT === undefined },
  async () => {
    const endpoint = `http://${process.env.ZLINK_ETCD_TEST_ENDPOINT}`;
    const namespace = `creation-1mib-${process.pid}-${Date.now()}`;
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'zlink-etcd-1mib-'));
    const config = path.join(directory, 'etcd.json');
    fs.writeFileSync(config, JSON.stringify({ endpoints: [endpoint], namespace }));
    let provider;
    try {
      assert.equal(await etcdAdmin.main(['init', '--config', config]), 0);
      provider = new etcdLocations.ZLinkEtcdLocationStore({
        endpoints: [endpoint],
        namespace,
        operationTimeoutMs: 10_000
      });
      await reserveMaxRequestActor(repositoryOver(provider));
    } finally {
      if (provider !== undefined) await provider.dispose();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  }
);
