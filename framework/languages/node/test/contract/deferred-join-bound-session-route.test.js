const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkNativeFallbackBoundSession
} = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');

for (const status of [ZLinkSubmitStatus.Submitted, ZLinkSubmitStatus.RouteNotConnected]) {
  test(`a relocated local Actor submits to its remote Session owner once: ${status}`, async () => {
    let nativeSubmits = 0;
    const runtime = new framework.ZLinkStreamBindingRuntime();
    const session = new ZLinkNativeFallbackBoundSession({
      runtime,
      actorId: 'relocated-player',
      targetProvider: () => ({
        actorRef: {
          actorId: 'relocated-player',
          objectGeneration: 5n,
          nodeRid: 'target',
          meshName: 'play',
          bindingGeneration: 6n,
          ownershipGeneration: 12n
        },
        remoteTarget: {
          routerChannelId: 'play',
          targetNodeRid: 'session-owner',
          spotId: 'entry',
          sessionNodeRid: 'session-owner',
          sessionRid: 'session',
          bindingGeneration: 6n
        }
      }),
      localActorProvider: () => true,
      nativeActorNodeProvider: () => ({
        async sendActorBoundSession(actor, generation) {
          nativeSubmits++;
          assert.equal(actor.actorId, 'relocated-player');
          assert.equal(generation, 6n);
          return { status };
        }
      }),
      reportError: (error) => {
        throw error;
      }
    });
    const send = session.send({ view: 'dungeon' }).packetName('DungeonView');
    if (status === ZLinkSubmitStatus.Submitted) await send.submit();
    else await assert.rejects(() => send.submit(), /Bound session send route is not connected/);
    assert.equal(nativeSubmits, 1, 'transport failure is terminal without resubmission');
  });
}
