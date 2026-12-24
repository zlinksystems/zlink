const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');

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

test('deferred Join Accepted completion is process-local and runs its callback once', async () => {
  const storeCalls = [];
  const runtime = new ZLinkActorTransferRuntime({
    authorityStore: () => touchedStore(storeCalls, 'authorityStore'),
    relocationStore: () => touchedStore(storeCalls, 'relocationStore'),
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
    context: { actorId: 'player-1', meshName: 'play' },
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
    context: { actorId: 'player-2', meshName: 'play' },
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

test('Join preserves an empty Protobuf reply', { timeout: 10000 }, async () => {
  const runtime = new ZLinkActorTransferRuntime({
    actorManager: () => ({ getState: () => undefined })
  });
  const ref = { actorId: 'player', objectGeneration: 1n, meshName: 'play', nodeRid: 'target' };
  const completion = runtime.prepareDeferredJoinAccepted(
    ref.actorId,
    { high: 1n, low: 2n },
    ref,
    Buffer.alloc(0),
    'application/x-protobuf'
  );
  let result;
  const actor = {
    context: { actorId: ref.actorId, meshName: ref.meshName },
    async onJoinCompleted(value) {
      result = value;
    }
  };
  await runtime.deliverDeferredJoinCompletion(completion, actor, ref, (operation) => operation());
  assert.ok(result.reply);
  const { root } = require('protobufjs').parse('syntax = "proto3"; message Empty {}');
  const Empty = root.lookupType('Empty').ctor;
  assert.ok(result.reply.decode(Empty) instanceof Empty);
});
