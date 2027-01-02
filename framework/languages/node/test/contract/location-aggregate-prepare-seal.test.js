const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind, ZLinkFrameworkException, ZLinkAggregateInventoryStore, ZLinkAggregateInventoryConflictError, ZLinkLocationStoreRepository, ZLinkLocationWriteIntent, ZLinkLocationWriteStatus } = require('../../packages/framework/dist/internal');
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

function inventoryRequest(count, payloadBytes = 8) {
  const keyWidth = Math.max(4, String(count - 1).length);
  return {
    aggregateId,
    aggregateGeneration: 1n,
    participants: Array.from({ length: count }, (_, index) => ({
      authorityKey: { value: `zla1:a:${keyWidth}:${String(index).padStart(keyWidth, '0')}` },
      expectedStoreVersion: { value: '1' },
      ownerTransition: 'preserve',
      authorityPayload: Buffer.alloc(payloadBytes, index % 251),
      membershipMutation: Buffer.alloc(payloadBytes, 1)
    }))
  };
}

test('sealed inventory retry leaves partially cleaned records missing', async () => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const plan = new ZLinkAggregateInventoryStore(store).plan(inventoryRequest(2));
  await plan.write();
  const deleted = [
    { value: `${inventoryPrefix}participant:0:authorityPayload` },
    { value: `${inventoryPrefix}page:0:0` }
  ];
  for (const key of deleted) {
    assert.equal((await store.read(key)).kind, 'found');
    const result = await store.write({ conditions: [], mutations: [{ kind: 'delete', key }] });
    assert.equal(result.kind, 'applied');
  }
  assert.equal((await store.read(inventoryRootKey)).kind, 'found');
  await plan.write();
  for (const key of deleted) assert.equal((await store.read(key)).kind, 'missing');
});

test('aggregate inventory participant writes split at 2,048 keys', async () => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const writes = [];
  const write = store.write.bind(store);
  store.write = async (request, signal) => {
    const participantMutations = request.mutations.filter((item) =>
      item.key.value.includes(':participant:')
    );
    if (participantMutations.length) {
      const keys = new Set(
        [...request.conditions, ...request.mutations].map(({ key }) => key.value)
      );
      assert.ok(keys.size <= 2048);
      writes.push(participantMutations.length);
    }
    return write(request, signal);
  };
  await new ZLinkAggregateInventoryStore(store).plan(inventoryRequest(1025)).write();
  assert.deepEqual(writes, [2046, 4]);
});

test('aggregate inventory participant writes split at the 4 MiB encoded request bound', async () => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const writes = [];
  const write = store.write.bind(store);
  store.write = async (request, signal) => {
    const participantMutations = request.mutations.filter((item) =>
      item.key.value.includes(':participant:')
    );
    if (participantMutations.length) writes.push(participantMutations.length);
    return write(request, signal);
  };
  await new ZLinkAggregateInventoryStore(store).plan(inventoryRequest(3, 1024 * 1024 - 50)).write();
  assert.deepEqual(writes, [2, 2, 2]);
});

test('aggregate inventory writes 10,100 participants in 22 requests', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const write = store.write.bind(store);
  const writes = t.mock.method(store, 'write', write);
  await new ZLinkAggregateInventoryStore(store).store(inventoryRequest(10_100));
  assert.equal(writes.mock.callCount(), 22);
  assert.deepEqual(
    writes.mock.calls.map(
      ({ arguments: [batch] }) =>
        batch.mutations[0].key.value.slice(inventoryPrefix.length).split(':')[0]
    ),
    [...Array(10).fill('participant'), ...Array(11).fill('page'), 'root']
  );
});

test('aggregate inventory scans again after a second identical conflict', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const write = store.write.bind(store);
  const scan = t.mock.method(store, 'scan', store.scan.bind(store));
  const counts = [];
  t.mock.method(store, 'write', async (batch, signal) => {
    if (batch.mutations[0].key.value.includes(':participant:')) {
      assert.deepEqual(
        batch.conditions.filter(({ key }) => key.value === inventoryRootKey.value),
        [{ kind: 'missing', key: inventoryRootKey }]
      );
      counts.push(batch.mutations.length);
      if (counts.length <= 2) {
        await write({ conditions: [], mutations: [batch.mutations[0]] }, signal);
      }
    }
    return write(batch, signal);
  });
  await new ZLinkAggregateInventoryStore(store).store(inventoryRequest(3));
  assert.deepEqual(counts, [6, 5, 4]);
  assert.equal(scan.mock.callCount(), 2);
});

test('aggregate inventory restarts an expired scan and rejects a corrupt write', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const request = inventoryRequest(2);
  const key = { value: `${inventoryPrefix}participant:0:authorityPayload` };
  await store.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: request.participants[0].authorityPayload }]
  });
  const scan = store.scan.bind(store);
  const scans = t.mock.method(store, 'scan', (scanRequest, signal) =>
    scans.mock.callCount() === 0 ? Promise.resolve({ kind: 'expired' }) : scan(scanRequest, signal)
  );
  await new ZLinkAggregateInventoryStore(store).store(request);
  assert.equal(scans.mock.callCount(), 2);
  assert.equal(scans.mock.calls[1].arguments[0].cursor, undefined);

  const corrupt = createEmptyInMemoryLocationStoreForTesting();
  t.mock.method(corrupt, 'write', async () => ({ kind: 'corrupt' }));
  const corruptScans = t.mock.method(corrupt, 'scan');
  await assert.rejects(new ZLinkAggregateInventoryStore(corrupt).store(request), (error) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal(error.kind, ZLinkFrameworkErrorKind.DataLost);
    return true;
  });
  assert.equal(corruptScans.mock.callCount(), 0);
});

test('aggregate inventory retry preserves immutable conflict after a partial batch write', async () => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const write = store.write.bind(store);
  let interrupted = false;
  store.write = async (request, signal) => {
    const result = await write(request, signal);
    if (
      !interrupted &&
      result.kind === 'applied' &&
      request.mutations.some((item) => item.key.value.includes(':participant:'))
    ) {
      interrupted = true;
      throw new Error('simulated interruption after first participant batch');
    }
    return result;
  };
  const plan = new ZLinkAggregateInventoryStore(store).plan(inventoryRequest(1025));
  await assert.rejects(plan.write(), /simulated interruption/);
  const conflictingKey = { value: `${inventoryPrefix}participant:1024:authorityPayload` };
  await write({
    conditions: [{ kind: 'missing', key: conflictingKey }],
    mutations: [{ kind: 'put', key: conflictingKey, bytes: Buffer.from('different') }]
  });
  await assert.rejects(plan.write(), (error) => {
    assert.ok(error instanceof ZLinkAggregateInventoryConflictError);
    assert.equal(error.kind, 'conflict');
    return true;
  });
});

for (const boundary of ['first page', 'inventory root', 'preparing claim']) {
  test(`aggregate prepare seals inventory before interruption after ${boundary}`, async (t) => {
    const store = createEmptyInMemoryLocationStoreForTesting();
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
  const store = createEmptyInMemoryLocationStoreForTesting();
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
