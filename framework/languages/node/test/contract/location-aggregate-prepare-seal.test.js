const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationStoreRepository,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} = require('../../packages/framework/dist/internal');
const {
  aggregateDescriptor,
  aggregateRequest,
  createReadyUserSpot
} = require('./helpers/location-aggregate-fixture');

const aggregateId = { value: 'dddddddd-dddd-4ddd-8ddd-dddddddddddd' };
const fence = { aggregateId, aggregateGeneration: 1n };
const inventoryPrefix = `zlink:v11:aggregate-inventory:${aggregateId.value}:1:`;
const aggregateKey = { value: `zlink:v11:aggregate:${aggregateId.value}:1` };
const inventoryRootKey = { value: `${inventoryPrefix}root` };

for (const boundary of ['first page', 'inventory root', 'preparing claim']) {
  test(`aggregate prepare seals inventory before interruption after ${boundary}`, async (t) => {
    const store = new ZLinkInMemoryProviderLocationStore();
    const repository = new ZLinkLocationStoreRepository(store);
    const [sourceLease, targetLease] = await Promise.all([
      repository.claimOwnerLease('seal-source', 60_000),
      repository.claimOwnerLease('seal-target', 60_000)
    ]);
    assert.equal(sourceLease.kind, 'claimed');
    assert.equal(targetLease.kind, 'claimed');
    const source = {
      meshName: 'play',
      nodeRid: 'seal-source',
      nodeLifecycleGeneration: 1n,
      owner: sourceLease.token
    };
    const target = { ...source, nodeRid: 'seal-target', owner: targetLease.token };
    for (const descriptor of [source, target]) {
      assert.equal(
        (
          await repository.updateMeshNode(
            aggregateDescriptor(descriptor, 2),
            ZLinkLocationWriteIntent.NewClaim
          )
        ).status,
        ZLinkLocationWriteStatus.Stored
      );
    }
    const spot = await createReadyUserSpot(repository, `room-seal-${boundary}`, source);
    const request = aggregateRequest(aggregateId, fence.aggregateGeneration, [spot], target, [
      `room-seal-${boundary}`
    ]);
    const write = store.write.bind(store);
    let interrupted = false;
    t.mock.method(store, 'write', async (batch, signal) => {
      const result = await write(batch, signal);
      if (interrupted || result.kind !== 'applied') return result;
      const injectedBoundary = batch.mutations.some((mutation) => {
        if (mutation.kind !== 'put') return false;
        if (boundary === 'first page') return mutation.key.value.includes(':page:0:0');
        if (boundary === 'inventory root') return mutation.key.value === inventoryRootKey.value;
        return (
          mutation.key.value === aggregateKey.value &&
          JSON.parse(Buffer.from(mutation.bytes).toString()).state === 'preparing'
        );
      });
      if (injectedBoundary) {
        interrupted = true;
        throw new Error(`simulated interruption after ${boundary}`);
      }
      return result;
    });

    await assert.rejects(
      repository.prepareAggregate(request),
      (error) =>
        error.kind === ZLinkFrameworkErrorKind.Unavailable &&
        error.cause?.message === `simulated interruption after ${boundary}`
    );
    assert.equal(interrupted, true);
    const aggregate = await store.read(aggregateKey);
    const root = await store.read(inventoryRootKey);
    if (boundary === 'first page') {
      assert.equal(aggregate.kind, 'missing');
      assert.equal(root.kind, 'missing');
    } else if (boundary === 'inventory root') {
      assert.equal(aggregate.kind, 'missing');
      assert.equal(root.kind, 'found');
    } else {
      assert.equal(aggregate.kind, 'found');
      assert.equal(JSON.parse(Buffer.from(aggregate.value.bytes).toString()).state, 'preparing');
      assert.equal(root.kind, 'found');
    }

    t.mock.reset();
    assert.equal((await repository.prepareAggregate(request)).kind, 'prepared');
  });
}

test('concurrent different inventories conflict before claiming one aggregate fence', async () => {
  const store = new ZLinkInMemoryProviderLocationStore();
  const aggregateId = { value: 'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee' };
  const aggregateKey = { value: `zlink:v11:aggregate:${aggregateId.value}:1` };
  let armed = false;
  let aggregateReads = 0;
  let releaseReads;
  const bothInitialReads = new Promise((resolve) => {
    releaseReads = resolve;
  });
  const provider = {
    async read(key, signal) {
      const result = await store.read(key, signal);
      if (armed && key.value === aggregateKey.value && aggregateReads < 2) {
        aggregateReads++;
        if (aggregateReads === 2) releaseReads();
        await bothInitialReads;
      }
      return result;
    },
    scan: (request, signal) => store.scan(request, signal),
    write: (request, signal) => store.write(request, signal)
  };
  const repository = new ZLinkLocationStoreRepository(provider);
  const [sourceLease, targetLease] = await Promise.all([
    repository.claimOwnerLease('race-source', 60_000),
    repository.claimOwnerLease('race-target', 60_000)
  ]);
  const source = {
    meshName: 'play',
    nodeRid: 'race-source',
    nodeLifecycleGeneration: 1n,
    owner: sourceLease.token
  };
  const target = {
    ...source,
    nodeRid: 'race-target',
    owner: targetLease.token
  };
  for (const descriptor of [source, target]) {
    assert.equal(
      (
        await repository.updateMeshNode(
          aggregateDescriptor(descriptor, 2),
          ZLinkLocationWriteIntent.NewClaim
        )
      ).status,
      ZLinkLocationWriteStatus.Stored
    );
  }
  const requests = [];
  for (const spotId of ['room-race-first', 'room-race-second']) {
    const spot = await createReadyUserSpot(repository, spotId, source);
    requests.push(aggregateRequest(aggregateId, 1n, [spot], target, [spotId]));
  }
  armed = true;
  const results = await Promise.all(
    requests.map((request) => repository.prepareAggregate(request))
  );
  assert.deepEqual(results.map(({ kind }) => kind).sort(), ['conflict', 'prepared']);
  assert.equal(aggregateReads, 2);
  assert.equal((await store.read(aggregateKey)).kind, 'found');
  assert.equal(
    (await store.read({ value: `zlink:v11:aggregate-inventory:${aggregateId.value}:1:root` })).kind,
    'found'
  );
});
