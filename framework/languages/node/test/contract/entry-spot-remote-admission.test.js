const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/internal');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');

test('remote Entry Spot admission replies Accepted before a local Actor exists', async (t) => {
  const meshName = 'game';
  const spotId = 'game-entry-00000000-0000-4000-8000-000000000001';
  const spots = new DefaultZLinkSpotManager({
    spotFactories: [],
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    entrySpotIdProvider: () => spotId,
    canonicalActorJoinResolver: async () => ({ actorType: 'player' }),
    dispatchEntryActorJoin() {
      assert.fail('Entry Spot lifecycle runs after relocation commits');
    }
  });
  const request = ZLinkBufferMessage.from(Buffer.from('{}'));
  t.after(() => request.close());
  const source = { actorId: 'alice', generation: 1n, nodeRid: 'source' };
  const replies = [];
  await spots.dispatchMeshActorJoin(
    meshName,
    { spotId },
    {
      kindData: {
        kind: 'actorControl',
        previousActor: source,
        currentActor: { ...source, nodeRid: 'target' },
        currentSpotGeneration: 2n,
        currentMembershipEpoch: 2n,
        canonicalActorJoin: {
          handoffId: 'source-alice-join',
          actorNodeRid: source.nodeRid,
          actorGeneration: source.generation,
          actorNodeGeneration: 1n,
          authorityOwnerGeneration: 1n,
          ownerLeaseGeneration: 1n
        }
      },
      parts: [request],
      replyActorJoin(result, parts) {
        replies.push({ result, parts });
        return 0;
      }
    }
  );
  assert.deepEqual(replies, [{ result: 0, parts: [] }]);
});
