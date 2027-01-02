const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind, ZLinkInMemoryLocationRepository, ZLinkLocationStoreRepository, ZLinkLocationWriteIntent, ZLinkLocationWriteStatus } = require('../../packages/framework/dist/internal');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  aggregateDescriptor,
  aggregateRequest,
  createReadyUserSpot,
  userSpotCapacity
} = require('./helpers/location-aggregate-fixture');

const aggregateId = { value: '4d2e1a08-5430-439a-bf02-ca706f70f1e6' };
const fence = { aggregateId, aggregateGeneration: 1n };
const now = () => new Date(0);

async function preparePreservedSpots(store, nodeGenerationOffset) {
  const lease = await store.claimOwnerLease('preserved-owner', 60_000);
  const sourceLease = await store.claimOwnerLease('source-owner', 60_000);
  assert.equal(lease.kind, 'claimed');
  assert.equal(sourceLease.kind, 'claimed');
  const target = {
    meshName: 'play',
    nodeRid: 'preserved-node',
    nodeLifecycleGeneration: 7n,
    owner: lease.token
  };
  const source = { ...target, nodeRid: 'source-node', owner: sourceLease.token };
  for (const location of [source, target]) {
    const descriptor = await store.updateMeshNode(
      aggregateDescriptor(location, 2),
      ZLinkLocationWriteIntent.NewClaim
    );
    assert.equal(descriptor.status, ZLinkLocationWriteStatus.Stored);
  }
  const readyPayload = {
    state: 'ready',
    stableType: 'lobby',
    spotId: 'room-b',
    ownerId: target.owner.ownerId,
    ownerLeaseGeneration: target.owner.leaseGeneration,
    ownerMeshName: target.meshName,
    ownerNodeRid: target.nodeRid,
    ownerNodeGeneration: target.nodeLifecycleGeneration
  };
  const spots = [
    await createReadyUserSpot(store, 'room-a', source),
    await createReadyUserSpot(
      store,
      'room-b',
      target,
      encodeServiceUserSpotAuthorityPayload(readyPayload)
    )
  ];
  const request = aggregateRequest(aggregateId, fence.aggregateGeneration, spots, target, [
    'room-a',
    'room-b'
  ]);
  request.participants[1].ownerTransition = 'preserve';
  request.participants[1].authorityPayload = encodeServiceUserSpotAuthorityPayload({
    ...readyPayload,
    ownerNodeGeneration: readyPayload.ownerNodeGeneration + nodeGenerationOffset
  });
  request.capacity = userSpotCapacity(1);
  assert.equal((await store.prepareAggregate(request)).kind, 'prepared');
  return request.participants;
}

test('aggregate abort leaves the prepared participants in place during isolation', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting(now);
  const store = new ZLinkLocationStoreRepository(provider);
  const participants = await preparePreservedSpots(store, 0n);
  const key = { value: 'authority\0spot\0room-b' };
  const untouched = { value: 'authority\0spot\0room-a' };
  const before = await provider.read(untouched);
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Buffer.from('{') }]
  });
  await assert.rejects(store.readAuthority(participants[1].authorityKey), {
    kind: ZLinkFrameworkErrorKind.DataLost
  });
  assert.equal((await store.abortAggregate(fence)).kind, 'stale');
  assert.deepEqual((await provider.read(untouched)).value.version, before.value.version);
});

test('aggregate commit rejects a mismatched preserve owner with DataLost and leaves the Store unchanged', async (t) => {
  const provider = createEmptyInMemoryLocationStoreForTesting(now);
  for (const { store, writeTarget } of [
    { store: new ZLinkLocationStoreRepository(provider), writeTarget: provider },
    { store: new ZLinkInMemoryLocationRepository(now) }
  ]) {
    const participants = await preparePreservedSpots(store, 1n);
    const readParticipants = () =>
      Promise.all(participants.map(({ authorityKey }) => store.readAuthority(authorityKey)));
    const before = await readParticipants();
    const write = writeTarget && t.mock.method(writeTarget, 'write');

    await assert.rejects(
      store.commitAggregate(fence),
      (error) => error.kind === ZLinkFrameworkErrorKind.DataLost
    );

    if (write) assert.equal(write.mock.callCount(), 0);
    assert.deepEqual(await readParticipants(), before);
    write?.mock.restore();
    assert.equal((await store.abortAggregate(fence)).kind, 'aborted');
  }
});

test('aggregate commit keeps the exact payload bytes when the preserve owner matches', async () => {
  for (const store of [
    new ZLinkLocationStoreRepository(createEmptyInMemoryLocationStoreForTesting(now)),
    new ZLinkInMemoryLocationRepository(now)
  ]) {
    const participants = await preparePreservedSpots(store, 0n);

    assert.equal((await store.commitAggregate(fence)).kind, 'committed');
    const participant = participants[1];
    const authority = await store.readAuthority(participant.authorityKey);
    assert.deepEqual(authority.payload, participant.authorityPayload);
  }
});
