const assert = require('node:assert/strict');
const test = require('node:test');
const {
  decodeServiceReadySpotAuthority,
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  projectRelocationAuthorityPayload
} = require('../../packages/framework/dist/runtime/locations/authority-payload-projection');
const {
  internalFrameworkErrorKind,
  ZLinkFrameworkInternalErrorKind
} = require('../../packages/framework/dist/internal');

test('relocation authority projection preserves source Spot fields and replaces target owner route', () => {
  const source = encodeServiceUserSpotAuthorityPayload({
    state: 'ready',
    stableType: 'lobby',
    spotId: 'room-1',
    ownerId: 'source-owner',
    ownerLeaseGeneration: 3n,
    ownerMeshName: 'mesh',
    ownerNodeRid: 'source-node',
    ownerNodeGeneration: 5n
  });
  const projected = projectRelocationAuthorityPayload(source, {
    owner: { ownerId: 'target-owner', leaseGeneration: 8n },
    descriptor: { meshName: 'mesh', rid: 'target-node' },
    nodeGeneration: 13n,
    objectGeneration: 1n
  });
  assert.deepEqual(decodeServiceReadySpotAuthority(projected), {
    kind: 'user_spot',
    state: 'ready',
    operationKind: 0,
    stableType: 'lobby',
    spotId: 'room-1',
    ownerId: 'target-owner',
    ownerLeaseGeneration: 8n,
    ownerMeshName: 'mesh',
    ownerNodeRid: 'target-node',
    ownerNodeGeneration: 13n
  });
});

test('relocation authority projection preserves application bytes for a matching target owner', () => {
  const source = encodeServiceUserSpotAuthorityPayload({
    state: 'ready',
    stableType: 'lobby',
    spotId: 'room-1',
    ownerId: 'source-owner',
    ownerLeaseGeneration: 3n,
    ownerMeshName: 'mesh',
    ownerNodeRid: 'source-node',
    ownerNodeGeneration: 5n
  });
  assert.deepEqual(
    projectRelocationAuthorityPayload(source, {
      owner: { ownerId: 'source-owner', leaseGeneration: 3n },
      descriptor: { meshName: 'mesh', rid: 'source-node' },
      nodeGeneration: 5n,
      objectGeneration: 1n,
      ownerTransition: 'preserve'
    }),
    source
  );
});

test('relocation authority projection rejects an uninterpretable payload as DataLost', () => {
  assert.throws(
    () =>
      projectRelocationAuthorityPayload(Buffer.from([0, 255]), {
        owner: { ownerId: 'target-owner', leaseGeneration: 8n },
        descriptor: { meshName: 'mesh', rid: 'target-node' },
        nodeGeneration: 13n,
        objectGeneration: 1n
      }),
    (error) =>
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.RelocationDataLost
  );
});
