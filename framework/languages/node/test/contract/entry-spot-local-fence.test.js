const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkNodeBackendAdapterFactory } = require('../../packages/framework/dist/runtime/backend');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkSpotNodeRuntimeManager
} = require('../../packages/framework/dist/runtime/spots/spot-node-runtime-manager');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');

test('the published Entry Spot ID resolves its local Actor Join fence', async (t) => {
  const meshName = 'game';
  const nodeRid = 'game-node';
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
    builder.addRouteMesh(meshName).objects().server();
  });
  const mesh = registration.spotNodes.get(meshName);
  registration.spotNodes.set(meshName, {
    ...mesh,
    router: { bind: 'tcp://127.0.0.1:0', routingId: nodeRid }
  });

  const factory = new ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const errorSink = new ZLinkRuntimeTaskErrorSink();
  const detachedTaskRunner = new ZLinkRuntimeTaskRunner(errorSink, new AbortController().signal);
  const manager = new ZLinkSpotNodeRuntimeManager({
    registration,
    backendAdapterFactory: factory,
    context,
    errorSink,
    detachedTaskRunner
  });
  t.after(async () => {
    try {
      await manager.dispose();
    } finally {
      await context.dispose();
    }
  });

  let published;
  manager.configureLocationAutoConnect(
    {
      currentOwnerToken: { ownerId: 'owner', leaseGeneration: 1n },
      async writeMeshNode(descriptor) {
        published = descriptor;
        return { status: framework.ZLinkLocationWriteStatus.Stored, updatedAt: new Date() };
      }
    },
    {},
    {}
  );
  await manager.start();
  await manager.publishMeshNodeState(framework.ZLinkFrameworkRuntimeState.Serving);

  assert.match(published.entrySpotId, /^game-entry-[0-9a-f-]+$/);
  assert.notEqual(published.entrySpotId, nodeRid);
  const node = manager.meshNode(meshName);
  const generation = published.lifecycleGeneration;
  const fence = {
    spot: { spotId: published.entrySpotId, generation },
    targetNodeRid: nodeRid,
    targetNodeGeneration: generation,
    authorityOwnerGeneration: generation,
    ownerLeaseGeneration: generation
  };

  assert.deepEqual(node.stateful.validateSpotFence(fence).ref, fence.spot);
  assert.throws(
    () => node.stateful.validateSpotFence({ ...fence, spot: { spotId: nodeRid, generation } }),
    { name: 'ServiceStaleGenerationError' }
  );
  assert.throws(
    () =>
      node.stateful.validateSpotFence({
        ...fence,
        spot: { ...fence.spot, generation: generation - 1n }
      }),
    { name: 'ServiceStaleGenerationError' }
  );

  const spots = new DefaultZLinkSpotManager({
    spotFactories: [],
    entryNodeRid: nodeRid,
    entrySpotIdProvider: (mesh) => manager.entrySpotIdForMesh(mesh),
    dispatchEntryActorJoin() {},
    detachedTaskRunner
  });
  assert.equal(spots.requireActorJoinTarget(meshName, published.entrySpotId), undefined);
  assert.throws(() => spots.requireActorJoinTarget(meshName, nodeRid), /is not active/);
});
