const deferred = require('./helpers/deferred.cjs');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkActorSessionBindingRegistry
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry');
const {
  DefaultZLinkSessionActor
} = require('../../packages/framework/dist/runtime/streams/session-context');
const {
  ZLinkBoundActorRelaySender
} = require('../../packages/framework/dist/runtime/streams/bound-actor-relay-sender');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const {
  ZLinkManagedStream
} = require('../../packages/framework/dist/runtime/streams/managed-stream');

for (const physical of [false, true]) {
  test(`disconnect uses the committed binding route after replacement (physical=${physical})`, async () => {
    const registry = new ZLinkActorSessionBindingRegistry();
    const oldRef = {
      actorId: 'player',
      objectGeneration: 1n,
      nodeRid: 'old-owner',
      meshName: 'mesh'
    };
    const actor = new DefaultZLinkSessionActor({}, oldRef, 'binding');
    const binding = {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 11n,
      bindingGeneration: 7n
    };
    const stream = new ZLinkManagedStream({ async unbindActor() {} }, 'session');
    stream.actorBinding = () => binding;
    const context = {
      boundActors: [actor],
      stream,
      bindLocal() {},
      unbindLocal() {}
    };
    await registry.bind(context, actor, actor.bindingToken);
    const newRef = { ...oldRef, nodeRid: 'current-owner' };
    await registry.replace(
      await registry.route(actor.actorId),
      context,
      actor,
      actor.bindingToken,
      undefined,
      undefined,
      () => actor.updateRef(newRef)
    );
    const sent = [];
    const relay = new ZLinkActorPacketRelay({
      meshRouters: {},
      streamBindingRuntime: () => ({
        async find() {
          return actor;
        }
      }),
      actorManager: () => ({
        getState: () => ({
          spotId: 'departed-spot',
          remoteActorPacketTarget: {
            routerChannelId: 'mesh',
            targetNodeRid: 'old-owner',
            spotId: 'departed-spot'
          }
        })
      }),
      spotNodeRuntime: () => {
        const meshNode = {
          status: () => ({ routingId: binding.sessionOwnerNodeRid }),
          requestToActor(target, parts, _options, complete) {
            const header = protocol.decodeStreamHeader(parts[0]);
            assert.equal(header.kind, protocol.ZLinkStreamMessageKind.Request);
            assert.equal(header.name, 'zlink.framework.actor.session_disconnected');
            sent.push(String(target.nodeRid));
            complete({ terminalResult: 0, failureCode: 0, parts: [ZLinkBufferMessage.from(
              protocol.encodeStreamFrame({
                kind: protocol.ZLinkStreamMessageKind.Response, codec: protocol.ZLinkStreamCodec.Raw,
                flags: 0, name: '', requestSeq: header.requestSeq, metadata: new Map()
              }, Buffer.alloc(0))
            )] });
          }
        };
        const completions = { submit: (request) => new Promise(request) };
        return {
          primaryMeshNode: meshNode,
          meshCompletionTable: () => completions,
          resolveMeshCompletionTable: () => completions,
          meshNode: () => meshNode,
          resolveMeshNode: () => meshNode
        };
      }
    });
    const sender = new ZLinkBoundActorRelaySender(
      registry,
      {},
      {
        notifyDisconnected: (selected, signal, snapshot) =>
          relay.notifyBoundActorDisconnected(selected, signal, snapshot)
      }
    );
    if (physical) {
      await sender.notifyPhysicalDisconnect(context);
      await sender.notifyPhysicalDisconnect(context);
    } else await sender.notifyDisconnected(actor);
    assert.deepEqual(sent, ['current-owner']);
    assert.equal(await registry.route(actor.actorId), undefined);
  });
}

test('Session disconnect shares the binding lifecycle deadline', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const registry = new ZLinkActorSessionBindingRegistry();
  const actor = new DefaultZLinkSessionActor({}, {
    actorId: 'player', objectGeneration: 1n, nodeRid: 'owner', meshName: 'mesh'
  }, 'binding');
  const announced = deferred();
  const removed = deferred();
  const context = {
    boundActors: [actor],
    stream: {},
    bindLocal() {},
    unbindLocal() { removed.resolve(); },
    actorSlotControls: {
      enqueueBound() { return announced.promise; },
      async enqueueUnbound() { throw new Error('late slot failure'); }
    }
  };
  await registry.bind(context, actor, actor.bindingToken);
  let notifications = 0;
  const sender = new ZLinkBoundActorRelaySender(registry, {}, {
    actorBindTimeoutMs: 10,
    async notifyDisconnected() { notifications++; }
  });
  const logical = sender.notifyDisconnected(actor).catch(() => {});
  let completed = false;
  const physical = sender.notifyPhysicalDisconnect(context).then(() => { completed = true; });
  await removed.promise;
  assert.equal(await registry.route(actor.actorId), undefined);
  t.mock.timers.tick(10);
  await new Promise(resolve => setImmediate(resolve));
  try {
    assert.equal(completed, true);
    assert.equal(notifications, 1);
  } finally {
    announced.resolve();
    await Promise.all([logical, physical]);
    await new Promise(resolve => setImmediate(resolve));
  }
});
