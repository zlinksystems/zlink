'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkActorSessionBindingRegistry,
  ZLinkActorSessionBindingTermination
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry');
const {
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');

function createContext(routingId) {
  return {
    routingId,
    actorSlotControls: {
      enqueueBound: async () => {},
      enqueueUnbound: async () => {}
    },
    bindLocal() {},
    unbindLocal() {}
  };
}

function createActor(actorId, bindingGeneration = 1n) {
  return {
    actorId,
    ref: {
      actorId,
      meshName: 'mesh-a',
      nodeRid: 'node-a',
      objectGeneration: 1n,
      bindingGeneration
    }
  };
}

test('submitReply tracks active actor slots per session across bind, replace, and unbind', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const sessionA = createContext('session-a');
  const sessionB = createContext('session-b');

  await registry.bind(sessionA, createActor('actor-1', 1n), 'tok-a1', undefined, 'session-a');
  await registry.bind(sessionA, createActor('actor-2', 1n), 'tok-a2', undefined, 'session-a');

  const route1 = await registry.currentRoute('actor-1');
  const route2 = await registry.currentRoute('actor-2');
  assert.ok(route1?.actorSlot !== undefined);
  assert.ok(route2?.actorSlot !== undefined);
  assert.notEqual(route1.actorSlot, route2.actorSlot);

  const replyFor = (actorSlot) => ({
    kind: ZLinkStreamMessageKind.Reply,
    flags: ZLinkStreamHeaderFlags.HasActorSlot,
    actorSlot,
    requestSeq: 1n,
    packetName: 'Reply'
  });

  // Active slots on sessionA keep their actorSlot; foreign sessionB strips it.
  let submitted;
  await registry.submitReply(sessionA, replyFor(route1.actorSlot), async (header) => {
    submitted = header;
  });
  assert.equal(submitted.actorSlot, route1.actorSlot);
  assert.notEqual(submitted.flags & ZLinkStreamHeaderFlags.HasActorSlot, 0);

  await registry.submitReply(sessionB, replyFor(route1.actorSlot), async (header) => {
    submitted = header;
  });
  assert.equal(submitted.actorSlot, undefined);
  assert.equal(submitted.flags & ZLinkStreamHeaderFlags.HasActorSlot, 0);

  // Replacing actor-1 onto sessionB removes route1.actorSlot from sessionA and adds new slot to sessionB.
  await registry.replace(
    route1,
    sessionB,
    createActor('actor-1', 2n),
    'tok-b1',
    undefined,
    'session-b'
  );
  const replacedRoute1 = await registry.currentRoute('actor-1');
  assert.ok(replacedRoute1?.actorSlot !== undefined);

  await registry.submitReply(sessionA, replyFor(route1.actorSlot), async (header) => {
    submitted = header;
  });
  assert.equal(submitted.actorSlot, undefined);

  await registry.submitReply(sessionB, replyFor(replacedRoute1.actorSlot), async (header) => {
    submitted = header;
  });
  assert.equal(submitted.actorSlot, replacedRoute1.actorSlot);

  // sessionA still owns actor-2's slot until unbound.
  await registry.submitReply(sessionA, replyFor(route2.actorSlot), async (header) => {
    submitted = header;
  });
  assert.equal(submitted.actorSlot, route2.actorSlot);

  await registry.unbind(
    'actor-2',
    sessionA,
    'tok-a2',
    ZLinkActorSessionBindingTermination.BindingEnd
  );
  await registry.submitReply(sessionA, replyFor(route2.actorSlot), async (header) => {
    submitted = header;
  });
  assert.equal(submitted.actorSlot, undefined);
});
