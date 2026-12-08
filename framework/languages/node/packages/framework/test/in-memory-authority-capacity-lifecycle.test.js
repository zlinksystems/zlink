const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const internal = require('../dist/internal');

test('capacity reservations survive descriptor lifecycle changes and release on the shared counter', async () => {
  let lifecycleGeneration = 1n;
  const descriptor = { meshName: 'play', rid: zlink.RoutingId.from('node-a') };
  const capacityDescriptor = {
    ...descriptor,
    populationCapacity: {
      actors: { limit: 1, active: 0, reserved: 0 },
      spots: { limit: 0, active: 0, reserved: 0 },
      spotTypes: []
    }
  };
  const owner = { ownerId: 'owner-a', leaseGeneration: 1n };
  const store = new internal.ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    readMeshNode: () => capacityDescriptor,
    isTargetLive: (_descriptor, generation) => generation === lifecycleGeneration
  });
  const request = (globalId, generation) => ({
    key: { kind: 'actor', globalId },
    intent: {
      stableType: 'Player',
      requestContentReference: `request:${globalId}`,
      requestSha256: Buffer.alloc(32),
      requestEncodedSize: 1n
    },
    target: {
      meshName: descriptor.meshName,
      nodeRid: descriptor.rid,
      nodeLifecycleGeneration: generation,
      owner
    },
    capacity: { actors: 1, spots: 0 },
    creatingPayload: Buffer.from(globalId)
  });

  const firstRequest = request('first', 1n);
  const first = await store.reserve(firstRequest);
  assert.equal(first.kind, 'reserved');

  lifecycleGeneration = 2n;
  const second = await store.reserve(request('second', 2n));
  assert.equal(second.kind, 'placementCapacityExhausted');
  assert.equal(store.projectCapacity(capacityDescriptor).actors.reserved, 1);

  const released = await store.abort({
    key: firstRequest.key,
    reservationId: first.reservationId,
    expectedStoreVersion: first.creating.storeVersion.value,
    target: firstRequest.target
  });
  assert.equal(released.kind, 'aborted');
  assert.equal(store.projectCapacity(capacityDescriptor).actors.reserved, 0);
});

test('capacity underflow leaves earlier counters and the reservation unchanged', async () => {
  const lifecycleGeneration = 1n;
  const descriptor = { meshName: 'play', rid: zlink.RoutingId.from('node-b') };
  const capacityDescriptor = {
    ...descriptor,
    populationCapacity: {
      actors: { limit: 0, active: 0, reserved: 0 },
      spots: { limit: 0, active: 0, reserved: 0 },
      spotTypes: []
    }
  };
  const owner = { ownerId: 'owner-b', leaseGeneration: 1n };
  const store = new internal.ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    readMeshNode: () => capacityDescriptor,
    isTargetLive: (_descriptor, generation) => generation === lifecycleGeneration
  });
  const request = {
    key: { kind: 'actor', globalId: 'underflow' },
    intent: {
      stableType: 'Player',
      requestContentReference: 'request:underflow',
      requestSha256: Buffer.alloc(32),
      requestEncodedSize: 1n
    },
    target: {
      meshName: descriptor.meshName,
      nodeRid: descriptor.rid,
      nodeLifecycleGeneration: lifecycleGeneration,
      owner
    },
    capacity: { actors: 1, spots: 1 },
    creatingPayload: Buffer.from('underflow')
  };
  const reservation = await store.reserve(request);
  assert.equal(reservation.kind, 'reserved');

  const capacityKey = [...store.capacities.keys()][0];
  const capacity = store.capacities.get(capacityKey);
  store.capacities.set(capacityKey, {
    ...capacity,
    pending: { ...capacity.pending, spots: 0 }
  });
  const abort = {
    key: request.key,
    reservationId: reservation.reservationId,
    expectedStoreVersion: reservation.creating.storeVersion.value,
    target: request.target
  };
  await assert.rejects(store.abort(abort), /counter underflow/u);
  assert.equal(
    store.projectCapacity({
      ...descriptor,
      populationCapacity: capacityDescriptor.populationCapacity
    }).actors.reserved,
    1
  );

  store.capacities.set(capacityKey, capacity);
  assert.equal((await store.abort(abort)).kind, 'aborted');
  const projected = store.projectCapacity({
    ...descriptor,
    populationCapacity: capacityDescriptor.populationCapacity
  });
  assert.equal(projected.actors.reserved, 0);
  assert.equal(projected.spots.reserved, 0);
});
