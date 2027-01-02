'use strict';
const { EmptyLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkLocationStoreRepository, ZLinkLocationWriteIntent, ZLinkLocationWriteStatus } = require('../../packages/framework/dist/internal');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist');
const {
  actorAuthorityPayload,
  aggregateDescriptor
} = require('./helpers/location-aggregate-fixture');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  fenceAuthorityWrites
} = require('../../packages/framework/dist/runtime/locations/authority-isolation');
const {
  validateStoreWriteRequest
} = require('../../packages/framework/dist/runtime/locations/provider-store-input');

class RecordingProvider extends EmptyLocationStoreForTesting {
  recordedWrites = [];
  recordedReads = [];
  recordedScans = [];
  onBeforeWrite = undefined;
  onAfterWrite = undefined;

  async read(key, signal) {
    this.recordedReads.push(key.value);
    return super.read(key, signal);
  }

  async scan(request, signal) {
    this.recordedScans.push(request);
    return super.scan(request, signal);
  }

  async write(request, signal) {
    validateStoreWriteRequest(request);
    this.recordedWrites.push(request);
    if (this.onBeforeWrite) await this.onBeforeWrite(request, this.recordedWrites.length);
    const result = await super.write(request, signal);
    if (this.onAfterWrite) await this.onAfterWrite(request, result, this.recordedWrites.length);
    return result;
  }

  resetCounts() {
    this.recordedWrites.length = 0;
    this.recordedReads.length = 0;
    this.recordedScans.length = 0;
  }
}

async function setupOwnerAndNode(
  store,
  ownerId = 'owner-1',
  actorLimit = 2000,
  nodeRid = 'node-1'
) {
  const lease = await store.claimOwnerLease(ownerId, 60_000);
  assert.equal(lease.kind, 'claimed');
  const target = {
    meshName: 'mesh',
    nodeRid,
    nodeLifecycleGeneration: 1n,
    owner: lease.token
  };
  const descriptor = aggregateDescriptor(target, actorLimit);
  descriptor.populationCapacity.actors.limit = actorLimit;
  descriptor.objectCapabilities.push({
    objectKind: 'actor',
    stableType: 'player',
    policy: 'disabled',
    hasSnapshotAdapter: false,
    limit: 0
  });
  const stored = await store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
  assert.equal(stored.status, ZLinkLocationWriteStatus.Stored);
  return { owner: lease.token, target };
}

async function createActiveActor(store, target, id) {
  const key = { kind: 'actor', globalId: id };
  const res = await store.reserve({
    key,
    intent: { stableType: 'player', requestBytes: Buffer.alloc(1, 1) },
    target,
    capacity: { actors: 1, spots: 0 },
    creatingPayload: actorAuthorityPayload(id, target, 'creating', 'player')
  });
  assert.equal(res.kind, 'reserved');
  const committed = await store.commit({
    key,
    reservationId: res.reservationId,
    expectedStoreVersion: res.creating.storeVersion.value,
    target,
    readyPayload: actorAuthorityPayload(id, target, 'ready', 'player')
  });
  assert.equal(committed.kind, 'committed');
  return committed.ready;
}

test('removeAllByOwner batches active rows up to 512 with aggregated capacity Add and zero extra reads', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-batch', 1000);

  for (let i = 0; i < 515; i++) {
    await createActiveActor(store, target, `actor-${String(i).padStart(4, '0')}`);
  }
  provider.resetCounts();

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 515n);
  assert.equal(
    provider.recordedWrites.length,
    2,
    'expected 515 active actors to be deleted in 2 batches (512 + 3)'
  );
  assert.equal(
    provider.recordedReads.filter((k) => k.startsWith('authority\0')).length,
    0,
    'healthy scan rows must not trigger per-row provider.read'
  );

  const first = provider.recordedWrites[0];
  const firstDeletes = first.mutations.filter((m) => m.kind === 'delete');
  const firstAdds = first.mutations.filter((m) => m.kind === 'add');
  const firstOwnerConds = first.conditions.filter(
    (c) => c.kind === 'value' && c.key.value.startsWith('owner-lease\0')
  );
  const firstDescConds = first.conditions.filter(
    (c) => c.kind !== 'sumAtMost' && c.key.value.startsWith('mesh-node\0')
  );
  assert.equal(firstDeletes.length, 512);
  assert.equal(firstAdds.length, 1);
  assert.equal(firstAdds[0].delta, -512n);
  assert.equal(firstOwnerConds.length, 1);
  assert.equal(firstDescConds.length, 0);

  const second = provider.recordedWrites[1];
  const secondDeletes = second.mutations.filter((m) => m.kind === 'delete');
  const secondAdds = second.mutations.filter((m) => m.kind === 'add');
  assert.equal(secondDeletes.length, 3);
  assert.equal(secondAdds.length, 1);
  assert.equal(secondAdds[0].delta, -3n);

  const nodes = await store.listMeshNodes('mesh');
  assert.equal(nodes.items[0].populationCapacity.actors.active, 0);
});

test('removeAllByOwner bisects on single-item conflict and deletes all other rows', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-conflict', 100);

  const versions = [];
  for (let i = 0; i < 10; i++) {
    versions.push(await createActiveActor(store, target, `actor-${i}`));
  }
  provider.resetCounts();

  let mutated = false;
  provider.onBeforeWrite = async () => {
    if (mutated) return;
    mutated = true;
    const key = encodeAuthorityKey('actor', 'actor-6');
    const updated = await store.compareExchangeAuthority(key, versions[6].storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: actorAuthorityPayload('actor-6', target, 'ready', 'player')
    });
    assert.equal(updated.kind, 'stored');
  };

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 9n);
  const kept = await store.readAuthority(encodeAuthorityKey('actor', 'actor-6'));
  assert.equal(kept.kind, 'snapshot');
  for (let i = 0; i < 10; i++) {
    if (i === 6) continue;
    const gone = await store.readAuthority(encodeAuthorityKey('actor', `actor-${i}`));
    assert.equal(gone.kind, 'missing');
  }
  const nodes = await store.listMeshNodes('mesh');
  assert.equal(nodes.items[0].populationCapacity.actors.active, 1);
});

test('removeAllByOwner stops immediately when owner lease becomes invalid on conflict', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-lost', 100);

  for (let i = 0; i < 10; i++) {
    await createActiveActor(store, target, `actor-${i}`);
  }
  provider.resetCounts();

  let released = false;
  provider.onBeforeWrite = async () => {
    if (released) return;
    released = true;
    await store.releaseOwnerLease(owner);
  };

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 0n);
  const batchWrites = provider.recordedWrites.filter((w) =>
    w.mutations.some((m) => m.kind === 'delete' && m.key.value.startsWith('authority\0'))
  );
  assert.equal(
    batchWrites.length,
    1,
    'must stop immediately without bisecting once owner lease is invalid'
  );
});

test('removeAllByOwner stops before starting new Store calls when AbortSignal is aborted', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-abort', 1000);

  for (let i = 0; i < 515; i++) {
    await createActiveActor(store, target, `actor-${String(i).padStart(4, '0')}`);
  }
  provider.resetCounts();

  const preAborted = new AbortController();
  preAborted.abort();
  await assert.rejects(() => store.removeAllByOwner(owner, preAborted.signal));
  assert.equal(provider.recordedScans.length, 0);
  assert.equal(provider.recordedWrites.length, 0);

  const midAbort = new AbortController();
  provider.onAfterWrite = async () => {
    midAbort.abort();
  };
  await assert.rejects(() => store.removeAllByOwner(owner, midAbort.signal));
  assert.equal(provider.recordedWrites.length, 1, 'must not start second batch write after abort');
});

test('removeAllByOwner deletes non-isolated rows when one row in batch is isolated', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-iso', 100);

  for (let i = 0; i < 10; i++) {
    await createActiveActor(store, target, `actor-${i}`);
  }
  // Write an isolation marker for actor-4 directly in the provider.
  const markerKey = { value: 'authority-isolation\0actor\0actor-4' };
  const markerBytes = Buffer.from(
    JSON.stringify({
      recordVersion: 1,
      kind: 'actor',
      id: 'actor-4',
      isolationGeneration: '0123456789abcdef0123456789abcdef',
      brokenRawVersion: '1'
    })
  );
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: markerKey, bytes: markerBytes }]
  });
  provider.resetCounts();

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 9n);
  const nodes = await store.listMeshNodes('mesh');
  assert.equal(nodes.items[0].populationCapacity.actors.active, 1);
});

test('removeAllByOwner lost response does not double-decrement capacity counter on retry', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-lost-resp', 100);

  for (let i = 0; i < 5; i++) {
    await createActiveActor(store, target, `actor-${i}`);
  }
  provider.resetCounts();

  let capturedBatch;
  let dropped = false;
  provider.onAfterWrite = async (request) => {
    if (dropped) return;
    dropped = true;
    capturedBatch = request;
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Unavailable,
      'simulated lost write response'
    );
  };

  await assert.rejects(
    () => store.removeAllByOwner(owner),
    (err) =>
      err instanceof ZLinkFrameworkException && err.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.ok(capturedBatch, 'expected batch write to have been submitted');

  // Replaying the exact same batch must conflict and not decrement capacity twice.
  provider.onAfterWrite = undefined;
  const replay = await provider.write(capturedBatch);
  assert.equal(replay.kind, 'conflict');

  // Retrying removeAllByOwner sees 0 remaining rows and leaves active at 0.
  const retryRemoved = await store.removeAllByOwner(owner);
  assert.equal(retryRemoved, 0n);
  const nodes = await store.listMeshNodes('mesh');
  assert.equal(nodes.items[0].populationCapacity.actors.active, 0);
});

test('removeAllByOwner still exact-reads and isolates corrupt scan rows while batching healthy rows', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-corrupt', 100);

  for (let i = 0; i < 5; i++) {
    await createActiveActor(store, target, `actor-${i}`);
  }
  const corruptKey = { value: 'authority\0actor\0corrupt-1' };
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: corruptKey, bytes: Buffer.from('{not-valid-json') }]
  });
  provider.resetCounts();

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 5n);
  assert.ok(provider.recordedReads.includes(corruptKey.value), 'corrupt row must be exact-read');
  for (let i = 0; i < 5; i++) {
    assert.ok(
      !provider.recordedReads.includes(`authority\0actor\0actor-${i}`),
      'healthy rows must not be exact-read'
    );
  }
  const markerRead = await provider.read({ value: 'authority-isolation\0actor\0corrupt-1' });
  assert.equal(markerRead.kind, 'found', 'corrupt row must be isolated');
});

test('removeAllByOwner keeps Reserved path intact and leaves other owners untouched', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const { owner, target } = await setupOwnerAndNode(store, 'owner-mix-a', 100);
  const other = await setupOwnerAndNode(store, 'owner-mix-b', 100, 'node-2');

  for (let i = 0; i < 3; i++) {
    await createActiveActor(store, target, `actor-a-${i}`);
  }
  const res = await store.reserve({
    key: { kind: 'actor', globalId: 'actor-a-reserved' },
    intent: { stableType: 'player', requestBytes: Buffer.alloc(1, 1) },
    target,
    capacity: { actors: 1, spots: 0 },
    creatingPayload: actorAuthorityPayload('actor-a-reserved', target, 'creating', 'player')
  });
  assert.equal(res.kind, 'reserved');
  await createActiveActor(store, other.target, 'actor-b-0');
  provider.resetCounts();

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 4n);
  const otherStillThere = await store.readAuthority(encodeAuthorityKey('actor', 'actor-b-0'));
  assert.equal(otherStillThere.kind, 'snapshot');
  const nodes = await store.listMeshNodes('mesh');
  const nodeA = nodes.items.find((n) => n.rid === 'node-1');
  assert.equal(nodeA.populationCapacity.actors.active, 0);
  assert.equal(nodeA.populationCapacity.actors.reserved, 0);
});

test('removeAllByOwner splits batches before exceeding 2048 unique keys including fenceAuthorityWrites markers', async () => {
  const provider = new RecordingProvider();
  const store = new ZLinkLocationStoreRepository(provider);
  const lease = await store.claimOwnerLease('owner-key-limit', 60_000);
  assert.equal(lease.kind, 'claimed');
  const owner = lease.token;

  // Each item on its own MeshNode with a unique UserSpot type touches:
  // 1 authority row + 1 fence marker + 2 capacity counters (spots + spot-type) = 4 unique keys.
  // 512 * 4 + 1 (owner lease) = 2049 > 2048, so the batch MUST split cleanly without exceeding 2048 keys.
  const {
    userSpotReserveRequest,
    userSpotAuthorityPayload
  } = require('./helpers/location-aggregate-fixture');
  for (let i = 0; i < 512; i++) {
    const rid = 'node-' + String(i).padStart(4, '0');
    const spotType = 'room-' + i;
    const target = { meshName: 'mesh', nodeRid: rid, nodeLifecycleGeneration: 1n, owner };
    const descriptor = aggregateDescriptor(target, 10);
    descriptor.populationCapacity.spots.limit = 10;
    descriptor.objectCapabilities.push({
      objectKind: 'user_spot',
      stableType: spotType,
      policy: 'disabled',
      hasSnapshotAdapter: false,
      limit: 10
    });
    const stored = await store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
    assert.equal(stored.status, ZLinkLocationWriteStatus.Stored);
    const id = 'spot-' + String(i).padStart(4, '0');
    const key = { kind: 'user_spot', globalId: id };
    const req = userSpotReserveRequest(id, target, spotType);
    const res = await store.reserve(req);
    assert.equal(res.kind, 'reserved');
    const committed = await store.commit({
      key,
      reservationId: res.reservationId,
      expectedStoreVersion: res.creating.storeVersion.value,
      target,
      readyPayload: userSpotAuthorityPayload(id, target, 'ready', spotType)
    });
    assert.equal(committed.kind, 'committed');
  }
  provider.resetCounts();

  const removed = await store.removeAllByOwner(owner);
  assert.equal(removed, 512n);
  assert.equal(
    provider.recordedWrites.length,
    2,
    '512 items * 4 unique keys + 1 owner = 2049 > 2048 must split into 2 batches'
  );
});
