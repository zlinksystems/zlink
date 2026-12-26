const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkActorNativeJoinCoordinator,
  ZLinkBufferMessage,
  ZLinkFrameworkRuntimeState
} = require('../../packages/framework/dist/internal');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');

test('Entry Spot Join resolves the weighted target instead of the current owner', async (t) => {
  const meshName = 'game';
  const local = descriptor('source', 0);
  const remote = descriptor('target', 100);
  const descriptors = [local, remote];
  const requestSources = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => descriptors,
    readOwnerLease: async (ownerId) => ({
      kind: 'found',
      token: { ownerId, leaseGeneration: 1n },
      leaseExpiresAt: new Date(31_000),
      storeNow: new Date(1_000)
    })
  });
  await requestSources.observeLiveDescriptors(meshName, descriptors);
  const node = {
    status: () => ({ routingId: local.rid, lifecycleGeneration: local.lifecycleGeneration }),
    isPeerRouteReady: (rid) => rid === remote.rid
  };
  const resolved = [];
  const stopAfterResolution = new Error('target selected');
  const coordinator = new ZLinkActorNativeJoinCoordinator({
    node,
    entrySpotIdProvider: () => local.entrySpotId,
    selectEntrySpot: (mesh, type, signal) =>
      requestSources.selectPlacement(mesh, 'actor', type, node, signal),
    spotRouteResolver: {
      async resolve(id) {
        resolved.push(id);
        throw stopAfterResolution;
      }
    }
  });
  const nativeActorRef = { actorId: 'alice', nodeRid: local.rid, generation: 1n };
  const state = {
    nativeActorRef,
    meshName,
    actorType: 'player',
    spotId: 'source-room',
    setNativeActorRef() {}
  };
  const request = ZLinkBufferMessage.from(Buffer.from('{}'));
  t.after(() => request.close());
  await assert.rejects(
    coordinator.joinEntrySpot(
      { context: { actorId: 'alice', meshName } },
      state,
      undefined,
      request
    ),
    (error) => error === stopAfterResolution
  );
  assert.deepEqual(resolved, [remote.entrySpotId]);

  function descriptor(rid, placementWeight) {
    return {
      meshName,
      rid,
      state: ZLinkFrameworkRuntimeState.Serving,
      objectRole: 'server',
      lifecycleGeneration: 1n,
      ownerId: rid,
      leaseGeneration: 1n,
      placementWeight,
      entrySpotId: `entry-${rid}`,
      objectCapabilities: [{ objectKind: 'actor', stableType: 'player', entryAccepted: true }],
      populationCapacity: { actors: { active: 0, reserved: 0, limit: 0 } }
    };
  }
});
