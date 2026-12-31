const assert = require('node:assert/strict');
const test = require('node:test');
const protobuf = require('protobufjs');

const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
const {
  DefaultZLinkActorContext
} = require('../../packages/framework/dist/runtime/actors/actor-context');
const {
  captureCanonicalActorJoinRecoverySavedWork,
  projectCanonicalActorJoinRecovery
} = require('../../packages/framework/dist/runtime/foundation/actor-join-recovery-codec');
const {
  ZLinkFormalRemoteActorAdmissionRegistry
} = require('../../packages/framework/dist/runtime/spots/formal-remote-actor-admission-registry');

// Spot Actor membership sections 4-5: the public Join OperationId, the
// optional reply and the delivery state live only while the current source
// and target processes run. Nothing is written to a Store, so nothing can be
// replayed after a restart.

function touchedStore(calls, name) {
  return new Proxy(
    {},
    {
      get(_target, property) {
        return (..._args) => {
          calls.push(`${name}.${String(property)}`);
          throw new Error(`${name} must not be used for a Join completion.`);
        };
      }
    }
  );
}

function createTestActorContext(actorId, meshName) {
  const state = new ZLinkActorRuntimeState(actorId);
  state.rememberMeshName(meshName);
  return new DefaultZLinkActorContext(state, undefined, undefined, undefined, () => meshName);
}

test('deferred Join Accepted completion is process-local and runs its callback once', async () => {
  const storeCalls = [];
  const runtime = new ZLinkActorTransferRuntime({
    authorityStore: () => touchedStore(storeCalls, 'authorityStore'),
    actorManager: () => ({ getState: () => undefined })
  });
  const actorRef = {
    actorId: 'player-1',
    objectGeneration: 7n,
    meshName: 'play',
    nodeRid: 'target-node'
  };
  const operationId = { high: 0x11n, low: 0x22n };
  const completions = [];
  const actor = {
    context: createTestActorContext('player-1', 'play'),
    async onJoinCompleted(completion) {
      completions.push(completion);
    }
  };
  let mailboxTurns = 0;
  const submitMailbox = async (operation) => {
    mailboxTurns += 1;
    return await operation();
  };

  const completion = runtime.prepareDeferredJoinAccepted(
    'player-1',
    operationId,
    actorRef,
    Buffer.alloc(0)
  );
  await runtime.deliverDeferredJoinCompletion(completion, actor, actorRef, submitMailbox);
  await runtime.deliverDeferredJoinCompletion(completion, actor, actorRef, submitMailbox);

  assert.deepEqual(storeCalls, []);
  assert.equal(mailboxTurns, 1);
  assert.equal(completions.length, 1);
  assert.equal(completions[0].status, 'accepted');
  assert.deepEqual(completions[0].operationId, operationId);
  assert.equal(completions[0].actor.actorId, 'player-1');
  assert.equal(completions[0].reply, undefined);
});

test('deferred Join Failed completion prevents a later Accepted callback', async () => {
  const runtime = new ZLinkActorTransferRuntime({
    actorManager: () => ({ getState: () => undefined })
  });
  const actorRef = {
    actorId: 'player-2',
    objectGeneration: 8n,
    meshName: 'play',
    nodeRid: 'target-node'
  };
  const results = [];
  const actor = {
    context: createTestActorContext('player-2', 'play'),
    async onJoinCompleted(result) {
      results.push(result);
    }
  };
  const accepted = runtime.prepareDeferredJoinAccepted(
    'player-2',
    { high: 0x33n, low: 0x44n },
    actorRef,
    Buffer.alloc(0)
  );
  await runtime.deliverDeferredJoinCompletion(
    { ...accepted, status: 'failed', kind: framework.ZLinkFrameworkErrorKind.InternalFailure },
    actor,
    actorRef,
    async (operation) => await operation()
  );
  await runtime.deliverDeferredJoinCompletion(
    accepted,
    actor,
    actorRef,
    async (operation) => await operation()
  );
  assert.equal(results.length, 1);
  assert.equal(results[0].status, 'failed');
  assert.equal(results[0].kind, framework.ZLinkFrameworkErrorKind.InternalFailure);
});

test('deferred Join handoff is not keyed by the public Join OperationId', () => {
  const handoffCalls = [];
  const sourceTransfer = {
    beginDeferredActorHandoff(...args) {
      handoffCalls.push(args);
    },
    async cancelDeferredActorHandoff(...args) {
      handoffCalls.push(args);
    }
  };
  const coordinator = new framework.ZLinkActorNativeJoinCoordinator({
    node: {},
    completionTableProvider: () => undefined,
    sourceTransfer
  });
  const actor = { context: { actorId: 'player-1' } };
  const state = new ZLinkActorRuntimeState('player-1');
  const operationId = { high: 0x33n, low: 0x44n };

  coordinator.beginDeferredJoin(actor, state, operationId);
  void coordinator.abortDeferredJoin(actor, state, operationId);

  assert.equal(handoffCalls.length, 2);
  for (const args of handoffCalls) {
    assert.deepEqual(args, [actor, state]);
  }
});

const Reply = protobuf
  .parse('syntax = "proto3"; message Reply { string text = 1; }')
  .root.lookupType('Reply').ctor;
const PROTOBUF = 'application/x-protobuf';
const MULTIPART = 'application/x-zlink-multipart';
const targetRef = { actorId: 'player', objectGeneration: 1n, meshName: 'play', nodeRid: 'source' };
const joinReplies = {
  'an empty Protobuf reply': Buffer.from(Reply.encode(new Reply()).finish()),
  'a Protobuf reply': Buffer.from(Reply.encode(new Reply({ text: 'typed' })).finish()),
  'no reply': undefined
};

async function deliveredReply(runtime, completion) {
  const results = [];
  const actor = {
    context: createTestActorContext(targetRef.actorId, targetRef.meshName),
    async onJoinCompleted(result) {
      results.push(result);
    }
  };
  await runtime.deliverDeferredJoinCompletion(completion, actor, targetRef, (operation) =>
    operation()
  );
  assert.equal(results.length, 1);
  assert.equal(results[0].status, 'accepted');
  return results[0].reply;
}

function assertReply(actual, body) {
  if (body === undefined) {
    assert.equal(actual, undefined);
    return;
  }
  assert.notEqual(actual, undefined, 'the reply is missing');
  const decoded = actual.decode(Reply);
  assert.ok(decoded instanceof Reply);
  assert.equal(decoded.text, body.length === 0 ? '' : 'typed');
}

function transferRuntime() {
  return new ZLinkActorTransferRuntime({ actorManager: () => ({ getState: () => undefined }) });
}

for (const [name, body] of Object.entries(joinReplies)) {
  test(`deferred Join completion delivers ${name}`, async () => {
    const runtime = transferRuntime();
    const completion = runtime.prepareDeferredJoinAccepted(
      targetRef.actorId,
      { high: 1n, low: 2n },
      targetRef,
      body ?? Buffer.alloc(0),
      body && PROTOBUF
    );
    assertReply(await deliveredReply(runtime, completion), body);
  });
}

// The target admission and the saved Join record both state whether OnActorJoin replied.
async function restoreCompletion(runtime, admitted, saved) {
  const handoffId = '00112233445566778899aabbccddeeff';
  const request = Buffer.from('{}');
  const admissions = new ZLinkFormalRemoteActorAdmissionRegistry();
  admissions.begin({
    actorId: targetRef.actorId,
    actorType: 'Player',
    actorRef: targetRef,
    spotId: 'room',
    targetSpotGeneration: 6n,
    expectedMembershipEpoch: 1n,
    requestFingerprint: request.toString('base64'),
    transferId: handoffId,
    sourceActorNodeRid: 'source'
  });
  admissions.complete(handoffId, {
    accepted: true,
    actorRef: targetRef,
    ...(admitted === undefined ? {} : { reply: admitted, replyContentType: PROTOBUF })
  });
  const recovery = projectCanonicalActorJoinRecovery(
    captureCanonicalActorJoinRecoverySavedWork({
      actorId: targetRef.actorId,
      actorType: 'Player',
      handoffId,
      sourceSpotId: 'source-room',
      sourceNodeRid: 'source',
      actorGeneration: targetRef.objectGeneration,
      actorAuthorityOwnerGeneration: 11n,
      actorNodeGeneration: 13n,
      expectedOwnerLeaseGeneration: 17n,
      relocationId: handoffId,
      relocationContentType: 'application/vnd.zlink.actor-relocation.recreate',
      requestContentType: 'application/json',
      request,
      targetSpotId: 'room',
      targetNodeRid: 'target',
      targetNodeGeneration: 19n,
      targetSpotGeneration: 6n,
      targetAuthorityOwnerGeneration: 12n,
      targetSpotAuthorityOwnerGeneration: 29n,
      coordinator: {
        ownerId: 'owner',
        leaseGeneration: 17n,
        nodeRid: 'source',
        nodeGeneration: 13n,
        expectedAuthorityStoreVersion: 'store-v1'
      },
      operationId: { high: 1n, low: 2n },
      completionRequested: true,
      reply: saved ?? Buffer.alloc(0),
      ...(saved === undefined ? {} : { replyContentType: MULTIPART })
    })
  );
  try {
    await framework.DefaultZLinkSpotManager.prototype.restoreCanonicalActorJoinRecovery.call(
      { formalRemoteActorAdmissions: admissions, options: { actorTransferRuntime: runtime } },
      recovery
    );
    return admissions.get(handoffId).result.deferredJoinCompletion;
  } finally {
    admissions.delete(handoffId);
  }
}

for (const [name, body] of Object.entries(joinReplies)) {
  test(`Join completion restored from its saved record delivers ${name}`, async () => {
    const runtime = transferRuntime();
    assertReply(await deliveredReply(runtime, await restoreCompletion(runtime, body, body)), body);
  });
}

for (const [name, admitted, saved] of [
  ['only the admission has', Buffer.alloc(0), undefined],
  ['only the saved record has', undefined, Buffer.alloc(0)]
]) {
  test(`Join recovery is refused when ${name} an empty reply`, async () => {
    await assert.rejects(restoreCompletion(transferRuntime(), admitted, saved), {
      message: /changed its reply content type/
    });
  });
}
