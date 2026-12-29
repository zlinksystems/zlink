const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkActorSessionBindingRegistry
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry');

const context = (routingId) => ({ routingId, bindLocal() {}, unbindLocal() {} });
const actor = (bindingGeneration) => ({
  actorId: 'actor',
  ref: { actorId: 'actor', objectGeneration: 1n, bindingGeneration }
});

for (const sameContext of [false, true]) {
  test(`successor retires predecessor seal, same context ${sameContext}`, async () => {
    const registry = new ZLinkActorSessionBindingRegistry();
    const oldContext = context('old-session');
    const oldActor = actor(1n);
    const fence = { objectGeneration: 1n, bindingGeneration: 1n };
    await registry.bind(oldContext, oldActor, 'old-token', fence);
    await registry.seal('actor', 'old-seal', fence);
    await registry.replace(await registry.route('actor'), oldContext, oldActor, 'old-token');
    assert.equal((await registry.route('actor')).sealId, 'old-seal');
    assert.equal((await registry.route('actor')).authorityFence, fence);

    // The old ingress is held before replacement; its rejection is observed
    // immediately so retirement cannot become an unhandled rejection.
    let ingressSettled = false;
    const pendingIngress = registry.acceptWhenReady('actor', 'old-token');
    const oldIngress = assert.rejects(pendingIngress).then(() => {
      ingressSettled = true;
    });
    await new Promise(setImmediate);
    assert.equal(ingressSettled, false, 'sealed ingress must remain pending before replacement');
    const successor = sameContext ? oldContext : context('new-session');
    await registry.replace(await registry.route('actor'), successor, actor(2n), 'new-token');
    const route = await registry.route('actor');
    assert.equal(route.sealId, undefined);
    assert.equal(route.authorityFence, undefined);
    assert.equal(route.sessionRelocationResult, undefined);
    assert.equal(route.activeFrames.count, 0);
    await registry.accept('actor', 'new-token');
    await oldIngress;
    await registry.unbind('actor', oldContext, 'old-token');
    assert.equal((await registry.route('actor')).context, successor);
    await registry.cleanup(successor);
  });
}

test('route refresh on the same physical Session keeps its seal across context wrappers', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const oldContext = context('session');
  const oldActor = actor(1n);
  const fence = { objectGeneration: 1n, bindingGeneration: 1n };
  await registry.bind(oldContext, oldActor, 'token', fence);
  await registry.seal('actor', 'seal', fence);
  const oldRoute = await registry.route('actor');
  await registry.replaceAndReleaseSeal(oldRoute, context('session'), oldActor, 'token', 'seal');
  const refreshed = await registry.route('actor');
  assert.equal(refreshed.activeFrames, oldRoute.activeFrames);
  assert.equal(refreshed.authorityFence, fence);
  assert.equal(refreshed.sealId, undefined);
  await registry.cleanup(refreshed.context);
});

test('a late predecessor seal release cannot release the successor seal', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const oldContext = context('old-session');
  await registry.bind(oldContext, actor(1n), 'old-token');
  await registry.seal('actor', 'old-seal', { objectGeneration: 1n, bindingGeneration: 1n });
  await registry.replace(
    await registry.route('actor'),
    context('new-session'),
    actor(2n),
    'new-token'
  );
  await registry.sealAndWait('actor', 'new-seal', { objectGeneration: 1n, bindingGeneration: 2n });
  assert.equal(await registry.abortSeal('actor', 'old-seal'), false);
  await registry.unbind('actor', oldContext, 'old-token');
  assert.equal((await registry.route('actor')).sealId, 'new-seal');
  assert.equal(await registry.abortSeal('actor', 'new-seal'), true);
  await registry.cleanup((await registry.route('actor')).context);
});

test('a replacement seal does not wait for a released predecessor to become terminal', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const session = context('session');
  const fence = { objectGeneration: 1n, bindingGeneration: 1n };
  await registry.bind(session, actor(1n), 'token', fence);
  const claim = (sealId) => ({
    actorId: 'actor',
    actorGeneration: 1n,
    bindingGeneration: 1n,
    sessionIdentity: session.routingId,
    actorNodeRid: 'actor-node',
    actorNodeGeneration: 1n,
    sealId
  });
  await registry.sealRelocation(claim('first'), fence);
  assert.equal(await registry.abortSeal('actor', 'first'), true);

  const successor = registry.sealRelocation(claim('second'), fence).then(
    () => ({ kind: 'resolved' }),
    (error) => ({ kind: 'rejected', error })
  );
  const state = await Promise.race([
    successor,
    new Promise((resolve) => setImmediate(() => resolve({ kind: 'pending' })))
  ]);
  assert.equal(state.kind, 'resolved', 'the Session owner must not wait for predecessor terminal');
});

test('an overlapping command 42 is rejected by the exact Session route fence', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const session = context('session');
  const fence = { objectGeneration: 1n, bindingGeneration: 1n };
  await registry.bind(session, actor(1n), 'token', fence);
  const request = (low) => ({
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    relocation: { high: 1n, low: BigInt(low) },
    coordinator: {
      nodeRid: 'source',
      nodeGeneration: 2n,
      ownerId: 'owner',
      leaseGeneration: 1n,
      expectedAuthorityStoreVersion: 'v1'
    },
    senderRole: 'source',
    actor: {
      actor: { nodeRid: 'source', actorId: 'actor', generation: 1n },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 4n,
      ownerLeaseGeneration: 5n
    },
    session: {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 7n,
      sessionOwnerId: 'session-owner-id',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: 'session',
      bindingGeneration: 1n
    }
  });
  await registry.prepareSessionRelocationSeal(request(2));
  const { sealId } = await registry.route('actor');
  assert.ok(sealId);
  await assert.rejects(registry.prepareSessionRelocationSeal(request(3)));
  assert.equal((await registry.route('actor')).sealId, sealId);
});
