const assert = require('node:assert/strict');
const framework = require('../../../packages/framework/dist');
const {
  encodeAuthorityKey
} = require('../../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  SHA256_DIGEST_BYTES
} = require('../../../packages/framework/dist/runtime/foundation/actor-join-recovery-codec');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  encodeActorAuthorityPayload
} = require('../../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');

function aggregateDescriptor(target, limit) {
  return {
    meshName: target.meshName,
    rid: target.nodeRid,
    lifecycleGeneration: target.nodeLifecycleGeneration,
    descriptorRevision: 1n,
    endpoint: `tcp://${target.nodeRid}`,
    objectRole: framework.ZLinkObjectRole.Server,
    placementWeight: 100,
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: 0 },
      spots: { active: 0, reserved: 0, limit },
      spotTypes: [
        {
          objectKind: 'user_spot',
          stableType: 'lobby',
          active: 0,
          reserved: 0,
          limit
        }
      ]
    },
    activationConcurrency: { active: 0, limit },
    channelWeights: {},
    applicationVersion: 1n,
    spotTypes: ['lobby'],
    objectCapabilities: [
      {
        objectKind: 'user_spot',
        stableType: 'lobby',
        policy: 'snapshot',
        hasSnapshotAdapter: true,
        limit
      }
    ],
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: String(target.nodeRid),
    ownerId: target.owner.ownerId,
    leaseGeneration: target.owner.leaseGeneration,
    updatedAt: new Date()
  };
}

async function createReadyUserSpot(
  repository,
  spotId,
  target,
  readyPayload = userSpotAuthorityPayload(spotId, target, 'ready')
) {
  const reserved = await repository.reserve(userSpotReserveRequest(spotId, target));
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') throw new Error('reservation failed');
  const committed = await repository.commit({
    key: { kind: 'user_spot', globalId: spotId },
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    readyPayload
  });
  assert.equal(committed.kind, 'committed');
  if (committed.kind !== 'committed') throw new Error('commit failed');
  return committed.ready;
}

function userSpotReserveRequest(spotId, target) {
  return {
    key: { kind: 'user_spot', globalId: spotId },
    intent: {
      stableType: 'lobby',
      requestContentReference: 'inline-v1:' + Buffer.from(`request:${spotId}`).toString('base64url'),
      requestSha256: Buffer.alloc(SHA256_DIGEST_BYTES, 1),
      requestEncodedSize: 16n
    },
    target,
    creatingPayload: userSpotAuthorityPayload(spotId, target, 'creating'),
    capacity: userSpotCapacity(1)
  };
}

function userSpotAuthorityPayload(spotId, target, state, stableType = 'lobby') {
  return encodeServiceUserSpotAuthorityPayload({
    state,
    stableType,
    spotId,
    ownerId: target.owner.ownerId,
    ownerLeaseGeneration: target.owner.leaseGeneration,
    ownerMeshName: target.meshName,
    ownerNodeRid: String(target.nodeRid),
    ownerNodeGeneration: target.nodeLifecycleGeneration
  });
}

function actorAuthorityPayload(actorId, target, state, stableType = 'player') {
  return encodeActorAuthorityPayload({
    state,
    stableType,
    actorId,
    currentSpotId: 'entry',
    currentSpotGeneration: 1n,
    currentSpotKind: framework.ZLinkSpotKind.Entry,
    ownerId: target.owner.ownerId,
    ownerLeaseGeneration: target.owner.leaseGeneration,
    meshName: target.meshName,
    nodeRid: target.nodeRid,
    nodeGeneration: target.nodeLifecycleGeneration
  });
}

function aggregateRequest(
  aggregateId,
  generation,
  snapshots,
  target,
  spotIds = snapshots.map((_, index) =>
    snapshots.length === 1 ? 'room-abort' : `room-${index.toString().padStart(2, '0')}`
  )
) {
  const participants = snapshots
    .map((snapshot, index) => {
      const spotId = spotIds[index];
      return {
        authorityKey: encodeAuthorityKey('user_spot', spotId),
        expectedStoreVersion: snapshot.storeVersion,
        ownerTransition: 'newOwner',
        authorityPayload: encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: snapshot.allocation.stableType,
          spotId,
          ownerId: snapshot.ownerId,
          ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
          ownerMeshName: snapshot.allocation.descriptor.meshName,
          ownerNodeRid: snapshot.allocation.descriptor.rid,
          ownerNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration
        }),
        membershipMutation: Buffer.from(`membership-${spotId}`)
      };
    })
    .sort((left, right) => left.authorityKey.value.localeCompare(right.authorityKey.value));
  return {
    aggregateId,
    aggregateGeneration: generation,
    participants,
    targetDescriptor: {
      meshName: target.meshName,
      rid: target.nodeRid
    },
    targetDescriptorLifecycleGeneration: target.nodeLifecycleGeneration,
    capacity: userSpotCapacity(snapshots.length),
    targetOwner: target.owner
  };
}

function userSpotCapacity(count) {
  return {
    actors: 0,
    spots: count,
    spotType: {
      objectKind: 'user_spot',
      stableType: 'lobby',
      count
    }
  };
}

module.exports = {
  aggregateDescriptor,
  actorAuthorityPayload,
  userSpotAuthorityPayload,
  userSpotReserveRequest,
  aggregateRequest,
  createReadyUserSpot,
  userSpotCapacity
};
