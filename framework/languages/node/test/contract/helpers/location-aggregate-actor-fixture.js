const assert = require('node:assert/strict');
const {
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} = require('../../../packages/framework/dist/internal');
const {
  encodeCreationOperationTerminal
} = require('../../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const { RequestResult } = require('../../../packages/framework/dist/runtime/backend/runtime-values');
const {
  aggregateDescriptor,
  actorAuthorityPayload,
  userSpotAuthorityPayload
} = require('./location-aggregate-fixture');
let nextActorCreationOperation = 1n;

async function registerAggregateActorNode(repository, node, ownerId, stableType, ttl = 60_000) {
  const claimed = await repository.claimOwnerLease(ownerId, ttl);
  assert.equal(claimed.kind, 'claimed');
  const allocation = { ...node, owner: claimed.token };
  const limit = 4;
  const descriptor = aggregateDescriptor(allocation, limit);
  descriptor.populationCapacity.actors.limit = limit;
  descriptor.objectCapabilities.push({
    objectKind: 'actor',
    stableType,
    policy: 'recreate',
    hasSnapshotAdapter: false,
    limit: 0
  });
  descriptor.entrySpotId = node.nodeRid + '-entry';
  const status = await repository.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
  assert.equal(status.status, ZLinkLocationWriteStatus.Stored);
  return { allocation, descriptor };
}

function readyUserSpotPayload(spotId, target) {
  return userSpotAuthorityPayload(spotId, target, 'ready');
}

async function createReadyActor(
  repository,
  actorId,
  stableType,
  target,
  readyPayload = actorAuthorityPayload(actorId, target, 'ready', stableType)
) {
  const key = { kind: 'actor', globalId: actorId };
  const reserved = await repository.reserve({
    key,
    intent: {
      stableType,
      requestContentReference: 'inline-v1:' + Buffer.from(actorId).toString('base64url'),
      requestSha256: Buffer.alloc(32, 1),
      requestEncodedSize: 1n
    },
    target,
    creatingPayload: actorAuthorityPayload(actorId, target, 'creating', stableType),
    capacity: { actors: 1, spots: 0 }
  });
  assert.equal(reserved.kind, 'reserved');
  const completed = await repository.completeCreation({
    key,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    completion: {
      kind: 'created',
      readyPayload,
      terminal: {
        operation: {
          sourceNodeRid: target.nodeRid,
          sourceNodeGeneration: target.nodeLifecycleGeneration,
          operationId: { high: nextActorCreationOperation++, low: reserved.creating.objectGeneration }
        },
        terminalEnvelope: encodeCreationOperationTerminal({
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          creation: {
            createResult: 'created',
            actor: { actorId, objectGeneration: reserved.creating.objectGeneration }
          }
        }),
        operationDeadline: new Date(Date.now() + 60_000)
      }
    }
  });
  assert.equal(completed.kind, 'created');
  return completed.ready;
}

module.exports = { registerAggregateActorNode, readyUserSpotPayload, createReadyActor };
