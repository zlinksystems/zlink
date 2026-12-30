const assert = require('node:assert/strict');
const test = require('node:test');

const { Message } = require('@zlink-systems/zlink');
const {
  DefaultZLinkActorContext
} = require('../../packages/framework/dist/runtime/actors/actor-context');
const {
  deferActorJoin,
  runActorHandlerWithDeferredJoins,
  runSpotHandlerWithDeferredJoins
} = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');
const {
  ZLinkSpotActorPacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-actor-packet-dispatch');
const framework = require('../../packages/framework/dist/internal');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
const {
  ZLinkActorSerialExecutor
} = require('../../packages/framework/dist/runtime/actors/actor-mailbox');
const {
  ZLinkSpotActorDispatcher,
  ZLinkSpotActorHandlerRegistryRuntime,
  ZLinkActorPacketKind
} = require('../../packages/framework/dist/runtime/actors/spot-actor-dispatch');
const {
  ZLinkSpotSerialExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-executor');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const {
  ZLinkSpotRoutePacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-route-packet-dispatch');
const {
  ZLinkRoutedSpotPacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-routed-spot-packet-dispatch');
const {
  ZLinkSpotSubscriptionDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-subscription-dispatch');
const {
  ZLinkSpotTimerRegistry
} = require('../../packages/framework/dist/runtime/spots/spot-timer');
const {
  encodeChannelEnvelopeParts,
  newChannelCorrelationId
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  SPOT_DIRECT_ENVELOPE
} = require('../../packages/framework/dist/runtime/channels/spot-direct-envelope');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  markActorJoinSourcePreserved,
  ServiceRelocationAuthorityUnsettledAtStopError
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-coordinator');

function gate() {
  let open;
  const promise = new Promise((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

function actorHarness(events, completionResult = { accepted: true }, options = {}) {
  const actorId = options.actorId ?? 'alice';
  const state = new ZLinkActorRuntimeState(actorId);
  state.setNativeActorRef({ nodeRid: 'node-a', actorId, generation: 1n });
  const actorRef = {
    nodeRid: 'node-a',
    actorId,
    generation: 7n
  };
  if (options.resultNodeRid !== undefined) actorRef.nodeRid = options.resultNodeRid;
  const coordinator = {
    async joinSpot(
      actor,
      runtimeState,
      spotId,
      request,
      timeoutMs,
      signal,
      operationId,
      deadlineAtMs,
      releaseClaim
    ) {
      if (options.observeJoin === undefined) {
        events.push(
          `join:${actor.actorId}:${runtimeState.actorId}:${spotId}:${request.data()}:${timeoutMs}`
        );
      } else {
        options.observeJoin(actor, runtimeState, spotId, request, timeoutMs, operationId);
      }
      if (options.beforeJoinResult) await options.beforeJoinResult(releaseClaim);
      return {
        ...completionResult,
        actor: actorRef,
        reply: Message.from('joined')
      };
    },
    async joinEntrySpot() {
      throw new Error('unexpected Entry Spot join');
    }
  };
  const context = new DefaultZLinkActorContext(
    state,
    coordinator,
    undefined,
    undefined,
    () => 'game',
    undefined
  );
  const actor = {
    actorId,
    context,
    async onJoinCompleted(completion) {
      events.push(`completion:${completion.status}:${completion.actor?.generation ?? '-'}`);
    }
  };
  state.bindActor(actor, context);
  return { actor, context, state };
}

for (const [joinFailure, caseLabel] of [
  ['deadline', 'case A'],
  ['target resolution', 'case B']
]) {
  const testName = `SpotWide Actor request reply settlement preserves deferred Join ordering (${caseLabel})`;
  test(testName, async () => {
    const events = [];
    const callbacks = [];
    const joinStarted = gate();
    const joinFailed = gate();
    const replyStarted = gate();
    const finishReply = gate();
    const state = new ZLinkActorRuntimeState('alice');
    const failure = new Error('Join settlement unavailable');
    const coordinator = {
      async joinSpot(_actor, _state, _spotId, _request, _timeout, signal) {
        joinStarted.open();
        if (joinFailure === 'target resolution') {
          joinFailed.open();
          throw failure;
        }
        await new Promise((resolve) => {
          if (signal.aborted) {
            resolve();
            return;
          }
          signal.addEventListener(
            'abort',
            () => {
              joinFailed.open();
              resolve();
            },
            { once: true }
          );
        });
        throw signal.reason;
      },
      async joinEntrySpot() {
        throw new Error('unexpected Entry Spot join');
      }
    };
    const context = new DefaultZLinkActorContext(
      state,
      coordinator,
      undefined,
      undefined,
      () => 'game'
    );
    const actor = {
      actorId: 'alice',
      context,
      async onJoinCompleted(completion) {
        callbacks.push(completion);
        events.push(completion);
      }
    };
    state.bindActor(actor, context);
    class JoinRequestHandler {
      handle(_spot, currentActor) {
        currentActor.context
          .joinSpot('room-a')
          .timeout(joinFailure === 'target resolution' ? 5_000 : 100)
          .defer();
        return 'reply';
      }
    }
    class ContinueRequestHandler {
      handle() {
        events.push('continued');
        return 'continued';
      }
    }
    const registry = new ZLinkSpotActorHandlerRegistryRuntime()
      .addPacket({
        kind: ZLinkActorPacketKind.Request,
        packetName: 'JoinRequest',
        actorType: Object,
        handlerType: JoinRequestHandler
      })
      .addPacket({
        kind: ZLinkActorPacketKind.Request,
        packetName: 'Continue',
        actorType: Object,
        handlerType: ContinueRequestHandler
      });
    const spotSerial = new ZLinkSpotSerialExecutor(
      new ZLinkSpotSerialTurnExecutor(true, 'spot-a'),
      framework.ZLinkUserSpotExecutionMode.SpotWide,
      'spot-a'
    );
    const dispatch = (serial) =>
      new ZLinkSpotActorDispatcher({
        registry,
        spot: { context: {} },
        serial
      });
    const unhandled = [];
    const observeUnhandled = (reason) => unhandled.push(reason);
    process.on('unhandledRejection', observeUnhandled);
    try {
      const request = spotSerial.executeActor(actor.actorId, (serial) =>
        dispatch(serial).dispatchRequestThen(actor, 'JoinRequest', {}, undefined, () => {
          events.push('reply:start');
          replyStarted.open();
          return finishReply.promise.then(() => {
            events.push('reply:complete');
            return 'reply';
          });
        })
      );
      await Promise.race([
        Promise.all([joinStarted.promise, replyStarted.promise]),
        request.then(
          () => {
            throw new Error('request completed before deferred Join started');
          },
          (error) => {
            throw new Error('request failed before deferred Join started', { cause: error });
          }
        )
      ]);
      const followup = spotSerial.executeActor(actor.actorId, (serial) =>
        dispatch(serial).dispatchRequest(actor, 'Continue', {})
      );
      await Promise.race([
        joinFailed.promise,
        request.then(
          () => {
            throw new Error('request completed before deferred Join failed');
          },
          (error) => {
            throw new Error('request failed before deferred Join failed', { cause: error });
          }
        )
      ]);
      await new Promise((resolve) => setImmediate(resolve));
      assert.deepEqual(unhandled, []);
      assert.equal(events.filter((event) => event === 'reply:complete').length, 0);
      assert.equal(callbacks.length, 0);
      finishReply.open();
      assert.equal(await request, 'reply');
      assert.equal(await followup, 'continued');
      assert.equal(events.filter((event) => event === 'reply:complete').length, 1);
      assert.equal(callbacks.length, 1);
      assert.equal(callbacks[0].status, 'failed');
      assert.equal(
        callbacks[0].kind,
        joinFailure === 'deadline'
          ? framework.ZLinkFrameworkErrorKind.DeadlineExceeded
          : framework.ZLinkFrameworkErrorKind.InternalFailure
      );
      assert.equal(state.hasPendingMembershipTransition, false);
      assert.equal(events.filter((event) => event === 'continued').length, 1);
      assert.ok(events.indexOf(callbacks[0]) < events.indexOf('continued'));
      assert.deepEqual(unhandled, []);
    } finally {
      finishReply.open();
      process.off('unhandledRejection', observeUnhandled);
    }
  });
}

async function spotRequest(spot, handle) {
  let terminal;
  class Move {
    handle(target) {
      terminal = activation.serial.currentTurn.completion;
      return handle(target);
    }
  }
  const activation = {
    spotId: 'source',
    spot,
    serial: new ZLinkSpotSerialTurnExecutor(true, 'source'),
    handlers: {
      snapshot: () => [{ kind: 'packet', packetName: 'Move', handlerType: Move }]
    }
  };
  const dispatch = new ZLinkRoutedSpotPacketDispatch({ resolveActivation: () => activation });
  const reply = await dispatch.request('source', 'Move', {}, { channelName: 'game' });
  // These scope tests also assert the state after the shared turn has settled.
  await terminal;
  return reply;
}

for (const kind of ['User', 'Entry']) {
  const spot = (member) => ({
    context: kind === 'User' ? { leaveActor() {} } : { destroyActor() {} },
    member
  });

  for (const surface of ['packet', 'request', 'direct request', 'subscription', 'timer']) {
    test(`${kind} Spot ${surface} activates a member Join after the handler resolves`, async () => {
      const events = [];
      const { actor, state } = actorHarness(
        events,
        { accepted: true },
        { observeJoin: () => events.push('join') }
      );
      const target = spot(actor);
      class Move {
        async handle(owner) {
          await Promise.resolve();
          owner.member.context.joinSpot('room-b').defer();
          await Promise.resolve();
          events.push('returned');
          return 'ok';
        }
      }
      const serial = new ZLinkSpotSerialTurnExecutor(true, 'source');
      if (surface === 'request') {
        assert.equal(await spotRequest(target, (owner) => new Move().handle(owner)), 'ok');
      } else if (surface === 'timer') {
        let fire;
        let finish;
        const dispatched = new Promise((resolve) => {
          finish = resolve;
        });
        const clock = {
          now: () => 0,
          utcNow: () => 1000,
          setTimeout(callback) {
            fire = callback;
            return callback;
          },
          clearTimeout() {}
        };
        const timers = new ZLinkSpotTimerRegistry(
          undefined,
          () => false,
          undefined,
          undefined,
          (_name, operation) => {
            const turn = serial.execute(operation);
            finish(turn);
            return turn;
          },
          undefined,
          clock
        );
        try {
          await timers.add('move', 100, undefined, Move, serial, target);
          fire();
          await dispatched;
        } finally {
          await timers.dispose();
        }
      } else {
        const publish = surface === 'subscription';
        const direct = surface === 'direct request';
        const parts = direct
          ? [
              ZLinkBufferMessage.from(
                JSON.stringify({
                  marker: SPOT_DIRECT_ENVELOPE,
                  kind: 1,
                  channelName: 'game',
                  packetName: 'Move',
                  correlationId: newChannelCorrelationId(),
                  payload: { room: 'room-b' }
                })
              )
            ]
          : encodeChannelEnvelopeParts(
              publish ? 4 : 3,
              'game',
              'Move',
              { room: 'room-b' },
              undefined,
              publish ? 'rooms' : undefined,
              undefined,
              undefined,
              false
            ).map((part) => ZLinkBufferMessage.from(part));
        const options = { serial, getTarget: () => target };
        if (publish) {
          const dispatch = new ZLinkSpotSubscriptionDispatch(options);
          dispatch.configure([
            {
              kind: 'subscribe',
              channelName: 'game',
              topic: 'rooms',
              handlerType: Move,
              messageType: Object
            }
          ]);
          await dispatch.dispatchRecord('rooms', parts, null);
        } else {
          const dispatch = new ZLinkSpotRoutePacketDispatch({
            ...options,
            nativeSpotId: 'source',
            packetHandlers: new Map([['Move', [{ handlerType: Move, messageType: Object }]]])
          });
          const reply = {
            message() {
              return reply;
            },
            submit() {
              events.push('reply');
            }
          };
          await dispatch.dispatch({
            parts,
            routingId: 'peer',
            replyToken: direct ? 7n : null,
            reply: () => reply
          });
        }
      }
      assert.deepEqual(events, [
        'returned',
        ...(surface === 'direct request' ? ['reply'] : []),
        'join',
        'completion:accepted:7'
      ]);
      assert.equal(state.hasPendingMembershipTransition, false);
    });
  }
}

test('a rejected Spot handler discards its Join and permits a new registration', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);
  const spot = { context: { leaveActor() {} }, member: actor };
  await assert.rejects(
    spotRequest(spot, async (owner) => {
      owner.member.context.joinSpot('room-a').defer();
      throw new Error('handler failed');
    }),
    /handler failed/
  );
  assert.deepEqual(events, []);
  assert.equal(state.hasPendingMembershipTransition, false);
  await spotRequest(spot, () => actor.context.joinSpot('room-b').defer());
  assert.equal(events.at(-1), 'completion:accepted:7');
});

test('Instance Spot handlers cannot register a Join', async () => {
  const { context, state } = actorHarness([]);
  await assert.rejects(
    spotRequest({ context: { close() {} } }, () => context.joinSpot('room-a').defer()),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(state.hasPendingMembershipTransition, false);
});

test('onJoinCompleted cannot defer or prevent the next Actor from completing', async () => {
  const events = [];
  const first = actorHarness(events);
  const second = actorHarness(events, { accepted: true }, { actorId: 'bob' });
  let failure;
  first.actor.onJoinCompleted = async () => {
    try {
      second.context.joinSpot('forbidden').defer();
    } catch (error) {
      failure = error;
      throw error;
    }
  };
  await spotRequest({ context: { leaveActor() {} } }, () => {
    first.context.joinSpot('room-a').defer();
    second.context.joinSpot('room-b').defer();
  });
  assert.equal(failure?.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
  assert.equal(first.state.hasPendingMembershipTransition, false);
  assert.equal(second.state.hasPendingMembershipTransition, false);
  assert.equal(events.at(-1), 'completion:accepted:7');
});

test('accepted local Join releases its claim before completion resumes the caller', async () => {
  const events = [];
  const { actor, context, state } = actorHarness(events);
  let notifyCompletion;
  const completionNotified = new Promise((resolve) => {
    notifyCompletion = resolve;
  });
  actor.onJoinCompleted = () => notifyCompletion();

  const first = runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer());
  await completionNotified;
  assert.equal(state.hasPendingMembershipTransition, false);

  actor.onJoinCompleted = async (completion) => {
    events.push(`completion:${completion.status}:${completion.actor?.generation ?? '-'}`);
  };
  await runActorHandlerWithDeferredJoins(() => context.joinSpot('room-b').defer());
  await first;
  assert.equal(state.hasPendingMembershipTransition, false);
});

test('accepted remote Join releases its claim before finalization yields the turn', async (t) => {
  t.mock.method(performance, 'now', () => 1000);
  const events = [];
  let state;
  const {
    actor,
    context,
    state: runtimeState
  } = actorHarness(
    events,
    {
      accepted: true,
      async finalizeDeferredJoin() {
        events.push(`finalize:${state.hasPendingMembershipTransition}`);
      }
    },
    { resultNodeRid: 'node-b' }
  );
  state = runtimeState;
  actor.onJoinCompleted = () => {
    assert.fail('the remote target owns accepted completion');
  };

  await runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer());
  assert.deepEqual(events, ['join:alice:alice:room-a::5000', 'finalize:false']);
  assert.equal(state.hasPendingMembershipTransition, false);
});

test('relayed Join cleanup releases its claim before queued work resumes', async (t) => {
  t.mock.method(performance, 'now', () => 1000);
  const events = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  const mailbox = new ZLinkActorSerialExecutor('alice', 'spot-a');
  let backlog;
  let state;
  const { context, state: runtimeState } = actorHarness(events, {
    accepted: false,
    sourceCleanup: async () => {
      events.push('cleanup');
      backlog = mailbox.execute(() => {
        events.push(`backlog:${state.hasPendingMembershipTransition}`);
      });
    }
  });
  state = runtimeState;

  await mailbox.execute(() =>
    serial.executeForMember(() =>
      runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer())
    )
  );
  await backlog;

  assert.deepEqual(events, ['join:alice:alice:room-a::5000', 'cleanup', 'backlog:false']);
  assert.equal(state.hasPendingMembershipTransition, false);
});

test('unsettled Join releases its claim without notifying the source', async (t) => {
  t.mock.method(performance, 'now', () => 1000);
  const events = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  const mailbox = new ZLinkActorSerialExecutor('alice', 'spot-a');
  let backlog;
  let state;
  const {
    actor,
    context,
    state: runtimeState
  } = actorHarness(events, {
    accepted: false,
    sourceCleanup: async () => {
      events.push('cleanup');
      backlog = mailbox.execute(() => {
        events.push(`backlog:${state.hasPendingMembershipTransition}`);
      });
      throw new ServiceRelocationAuthorityUnsettledAtStopError(new Error('stopping'));
    }
  });
  state = runtimeState;
  actor.onJoinCompleted = (completion) => {
    events.push(`completion:${completion.status}:${state.hasPendingMembershipTransition}`);
  };

  await mailbox.execute(() =>
    serial.executeForMember(() =>
      runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer())
    )
  );
  await backlog;

  assert.deepEqual(events, [
    'join:alice:alice:room-a::5000',
    'cleanup',
    'backlog:false'
  ]);
  assert.equal(state.hasPendingMembershipTransition, false);
});

test('rejected Join releases its claim before queued work resumes', async (t) => {
  t.mock.method(performance, 'now', () => 1000);
  const events = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  let state;
  const { context, state: runtimeState } = actorHarness(events, {
    accepted: false,
    async finalizeDeferredJoin() {
      events.push(`finalize:${state.hasPendingMembershipTransition}`);
      await serial.post(() => {
        events.push('backlog');
      });
    }
  });
  state = runtimeState;
  const operation = serial.executeForMember(() =>
    runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer())
  );

  await operation;
  assert.deepEqual(events, [
    'join:alice:alice:room-a::5000',
    'completion:rejected:-',
    'finalize:false',
    'backlog'
  ]);
  assert.equal(state.hasPendingMembershipTransition, false);
});

for (const accepted of [true, false]) {
  test(`a second Spot Join is unavailable during completion (accepted=${accepted})`, async () => {
    const events = [];
    const { actor, context, state } = actorHarness(
      events,
      {
        accepted,
        async finalizeDeferredJoin() {
          events.push(state.hasPendingMembershipTransition);
        }
      },
      {
        observeJoin(actor, runtimeState, spotId, request, timeoutMs, operationId) {
          runtimeState.beginMove(operationId);
          runtimeState.endMove();
        }
      }
    );
    let releaseCount = 0;
    const endDeferredJoin = state.endDeferredJoin.bind(state);
    state.endDeferredJoin = (operationId) => {
      releaseCount += 1;
      endDeferredJoin(operationId);
    };
    const source = { context: { leaveActor() {} } };
    const entry = { context: { destroyActor() {} } };
    let entered;
    let release;
    const started = new Promise((resolve) => {
      entered = resolve;
    });
    const gate = new Promise((resolve) => {
      release = resolve;
    });
    actor.onJoinCompleted = async () => {
      entered();
      await gate;
      throw new Error('completion failed');
    };
    const first = spotRequest(source, () => context.joinSpot('room-a').defer());
    const next = () => spotRequest(entry, () => context.joinSpot('room-b').defer());
    try {
      await Promise.race([started, first]);
      assert.equal(state.hasPendingMembershipTransition, true);
      assert.throws(
        () => state.beginMove(),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      await assert.rejects(
        next(),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
    } finally {
      release();
      await first;
    }
    assert.equal(events.at(-1), false);
    assert.equal(releaseCount, 1);
    assert.equal(state.hasPendingMembershipTransition, false);
    actor.onJoinCompleted = async () => events.push('completed');
    await next();
    assert.deepEqual(events.slice(-2), ['completed', false]);
    assert.equal(releaseCount, 2);
    assert.equal(state.hasPendingMembershipTransition, false);
  });
}

test('one handler completes 65 deferred Actor Joins whose requests total more than 8 MiB', async () => {
  const events = [];
  const request = 'x'.repeat(129 * 1024);
  let joinCount = 0;
  let requestBytes = 0;
  const contexts = Array.from(
    { length: 65 },
    (_, index) =>
      actorHarness(
        events,
        { accepted: true },
        {
          actorId: `actor-${index}`,
          observeJoin(actor, runtimeState, spotId, encodedRequest) {
            assert.equal(actor.actorId, `actor-${index}`);
            assert.equal(runtimeState.actorId, `actor-${index}`);
            assert.equal(spotId, `room-${index}`);
            joinCount += 1;
            requestBytes += encodedRequest.data().byteLength;
          }
        }
      ).context
  );

  await runActorHandlerWithDeferredJoins(() => {
    for (let index = 0; index < contexts.length; index += 1) {
      contexts[index].joinSpot(`room-${index}`, request).defer();
    }
  });

  assert.equal(joinCount, 65);
  assert.ok(requestBytes > 8 * 1024 * 1024);
  assert.equal(events.length, 65);
});

async function waitForEvents(events, count) {
  for (let attempt = 0; attempt < 20 && events.length < count; attempt += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.ok(events.length >= count, `expected at least ${count} events, received ${events.length}`);
}

test('deferred Actor Join starts after the handler continuation and preserves its result', async () => {
  const events = [];
  const { context } = actorHarness(events);

  const result = await runActorHandlerWithDeferredJoins(async () => {
    events.push('handler:start');
    context.joinSpot('room-a', 'hello').timeout(25).defer();
    events.push('handler:end');
    return 'handled';
  });
  assert.equal(result, 'handled');
  assert.equal(events.length, 4);
  const timeoutMs = Number(events[2].split(':').at(-1));
  assert.match(events[2], /^join:alice:alice:room-a:"hello":\d+$/);
  assert.ok(timeoutMs > 0 && timeoutMs <= 25);
  assert.equal(events[3], 'completion:accepted:7');
  assert.equal(context.objectGeneration, 1n);
});

for (const targetKind of ['entry', 'user']) {
  test(`same-node ${targetKind} Spot Actor Join waits for the gated target lifecycle before public completion`, async () => {
    const queued = [];
    const serviceRuntime = new ServiceStatefulRuntime(
      {
        peerLifecycleGeneration: () => undefined,
        observePeerRoute: () => ({ generation: 1n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved() {
          return () => {};
        },
        setServiceIngress() {},
        async reserveLocalIngress() {
          return {
            takeInitial() {
              return {
                origin: 'local',
                markApplicationQueued() {},
                releaseBeforeHandler() {},
                releaseAfterInternalProcessing() {},
                close() {}
              };
            },
            close() {}
          };
        },
        mailbox: {
          tryEnqueue(record) {
            queued.push(record);
            return true;
          }
        }
      },
      'node-a',
      1n
    );
    const sourceSpot =
      targetKind === 'entry'
        ? serviceRuntime.createSpot('source-room', 'user', 'source-room')
        : undefined;
    const serviceActor =
      sourceSpot === undefined
        ? serviceRuntime.createActor('alice', 'player')
        : serviceRuntime.restoreActorAuthority(
            'alice',
            'player',
            1n,
            1n,
            sourceSpot.ref.spotId,
            sourceSpot.ref.generation,
            1n
          );
    const targetSpot =
      targetKind === 'entry'
        ? serviceRuntime.entrySpot()
        : serviceRuntime.createSpot('room-a', 'user', 'room');
    const events = [];
    let signalJoinSubmitted;
    const joinSubmitted = new Promise((resolve) => {
      signalJoinSubmitted = resolve;
    });
    const submitJoin = async () => {
      const pending =
        targetKind === 'entry'
          ? serviceRuntime.joinActorEntrySpot(serviceActor.ref, 'node-a', undefined, 5_000)
          : serviceRuntime.joinActor(
              serviceActor.ref,
              'node-a',
              targetSpot.ref,
              targetSpot.ref.generation,
              undefined,
              5_000
            );
      while (
        !queued.some(
          (record) => record.stateful?.operationKind === framework.OperationKind.ActorJoin
        )
      ) {
        await new Promise((resolve) => setImmediate(resolve));
      }
      signalJoinSubmitted();
      const result = await pending.promise;
      const completion = result.kindData;
      assert.equal(completion?.kind, 'actorJoinCompletion');
      return {
        accepted: completion.joinResult === 0,
        actor: {
          actorId: completion.actor.actorId,
          objectGeneration: completion.actor.generation,
          meshName: 'game',
          nodeRid: completion.actor.nodeRid
        }
      };
    };
    const coordinator = {
      async joinSpot() {
        assert.equal(targetKind, 'user');
        return await submitJoin();
      },
      async joinEntrySpot() {
        assert.equal(targetKind, 'entry');
        return await submitJoin();
      }
    };
    const state = new ZLinkActorRuntimeState('alice');
    state.setNativeActorRef(serviceActor.ref);
    const context = new DefaultZLinkActorContext(
      state,
      coordinator,
      undefined,
      undefined,
      () => 'game',
      undefined
    );
    const actor = {
      actorId: 'alice',
      context,
      async onJoinCompleted(completion) {
        events.push(`completion:${completion.status}`);
      }
    };
    state.bindActor(actor, context);

    let releaseLifecycle;
    const lifecycleGate = new Promise((resolve) => {
      releaseLifecycle = resolve;
    });
    let lifecycleTask;
    const handlerTask = runActorHandlerWithDeferredJoins(() => {
      const call =
        targetKind === 'entry' ? context.joinEntrySpot() : context.joinSpot(targetSpot.ref.spotId);
      call.defer();
    });
    try {
      await joinSubmitted;
      const joinRecord = queued.shift();
      assert.equal(joinRecord?.stateful?.operationKind, framework.OperationKind.ActorJoin);
      assert.equal(
        joinRecord.stateful.reply(0, 0, undefined, {
          kind: 'actorJoin',
          joinResult: 0,
          spot: targetSpot.ref,
          membershipEpoch: 2n
        }),
        true
      );
      assert.equal(
        serviceRuntime.registry.actor('alice').spot.spotId,
        targetSpot.ref.spotId,
        'target membership must commit before lifecycle starts'
      );

      let lifecycleRecord =
        targetKind === 'entry'
          ? joinRecord
          : queued.find(
              (record) =>
                record.stateful?.kindData?.lifecycleKind === framework.ActorLifecycleKind.Joined
            );
      for (let attempt = 0; lifecycleRecord === undefined && attempt < 20; attempt += 1) {
        await new Promise((resolve) => setImmediate(resolve));
        lifecycleRecord = queued.find(
          (record) =>
            record.stateful?.kindData?.lifecycleKind === framework.ActorLifecycleKind.Joined
        );
      }
      assert.ok(lifecycleRecord, 'membership commit must publish the target lifecycle');
      lifecycleTask = (async () => {
        events.push('target-lifecycle:start');
        await lifecycleGate;
        events.push('target-lifecycle:end');
        await lifecycleRecord.stateful.onTerminalCompletion?.();
      })();

      await new Promise((resolve) => setImmediate(resolve));
      assert.deepEqual(events, ['target-lifecycle:start']);
    } finally {
      releaseLifecycle();
      await lifecycleTask;
      await handlerTask;
      serviceRuntime.close();
    }
    assert.deepEqual(events, [
      'target-lifecycle:start',
      'target-lifecycle:end',
      'completion:accepted'
    ]);
  });
}

test('deferred Actor Join starts admission before the original reply but completes after it', async () => {
  const events = [];
  const state = new ZLinkActorRuntimeState('alice');
  const actorRef = { nodeRid: 'node-a', actorId: 'alice', generation: 7n };
  const coordinator = {
    beginDeferredJoin() {
      events.push('join:barrier');
    },
    async joinSpot() {
      events.push('join:start');
      return { accepted: true, actor: actorRef, reply: Message.from('joined') };
    },
    async joinEntrySpot() {
      throw new Error('unexpected Entry Spot join');
    },
    async abortDeferredJoin() {
      events.push('join:abort');
    }
  };
  const context = new DefaultZLinkActorContext(
    state,
    coordinator,
    undefined,
    undefined,
    () => 'game',
    undefined
  );
  const actor = {
    actorId: 'alice',
    context,
    async onJoinCompleted(completion) {
      events.push(`completion:${completion.status}`);
    }
  };
  state.bindActor(actor, context);

  const result = await runActorHandlerWithDeferredJoins(
    () => {
      events.push('handler:start');
      context.joinSpot('room-a').defer();
      events.push('handler:end');
      return 'handled';
    },
    (reply) => {
      events.push(`reply:${reply}`);
      return reply;
    }
  );

  assert.equal(result, 'handled');
  assert.deepEqual(events, [
    'handler:start',
    'handler:end',
    'join:barrier',
    'join:start',
    'reply:handled',
    'completion:accepted'
  ]);
});

test('deferred Actor Join barrier keeps the next Actor mailbox turn behind completion', async () => {
  const events = [];
  const mailbox = new ZLinkActorSerialExecutor('alice', 'spot-a');
  let releaseJoin;
  const joinGate = new Promise((resolve) => {
    releaseJoin = resolve;
  });

  const first = mailbox.execute(() =>
    runActorHandlerWithDeferredJoins(() => {
      events.push('handler:first');
      deferActorJoin({
        discard() {
          events.push('join:discard');
        },
        async execute() {
          events.push('join:start');
          await joinGate;
          events.push('join:completed');
        }
      });
    })
  );
  const second = mailbox.execute(async () => {
    events.push('handler:second');
  });

  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, ['handler:first', 'join:start']);
  releaseJoin();
  await Promise.all([first, second]);
  assert.deepEqual(events, ['handler:first', 'join:start', 'join:completed', 'handler:second']);
});

test('deferred onJoinCompleted keeps Actor ownership and applies same-Spot wait policy', async () => {
  const events = [];
  const { actor, context } = actorHarness(events);
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  const mailboxes = new framework.ZLinkSpotSerialExecutor(
    serial,
    framework.ZLinkUserSpotExecutionMode.PerActor,
    'spot-a'
  );
  let routeResolutions = 0;
  let transportAdmissions = 0;
  let handoffCaptures = 0;
  class SelfRequest {}
  class TargetRequest {}
  const invalidOperation = (error) =>
    error instanceof framework.ZLinkFrameworkException &&
    error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation;
  const client = new framework.DefaultZLinkActorClient({
    nodeProvider: () => undefined,
    completionTableProvider: () => undefined,
    locationResolver: () => ({
      async resolveDirectActorRoute(actorId) {
        routeResolutions += 1;
        return {
          kind: 'ready',
          route: {
            meshName: 'game',
            actorId,
            actorType: 'PlayerActor',
            actorRef: {
              actorId,
              objectGeneration: 1n,
              meshName: 'game',
              nodeRid: 'node-a'
            },
            ownerNodeRid: 'node-a',
            ownerNodeGeneration: 1n,
            spotKind: 1,
            spotId: 'spot-a',
            spotGeneration: 1n,
            membershipEpoch: 1n,
            ownerId: 'owner-a',
            ownerLeaseGeneration: 1n,
            authorityOwnerGeneration: 1n,
            authorityStoreVersion: 'version-a',
            updatedAt: new Date()
          }
        };
      },
      invalidateActorRoute() {}
    }),
    transportDeliveryGate: () => ({
      async waitBeforeSubmit() {
        transportAdmissions += 1;
      }
    }),
    handoffCapture: (_meshName, actorId) => {
      handoffCaptures += 1;
      return actorId === 'bob'
        ? mailboxes.executeActor('bob', () =>
            serial.execute(() => {
              events.push('target:bob');
              return 'pong';
            })
          )
        : undefined;
    }
  });

  actor.onJoinCompleted = async (completion) => {
    events.push(`completion:${completion.status}:start`);
    assert.throws(
      () => client.requestToActor('alice', new SelfRequest()).submit(),
      invalidOperation
    );
    assert.throws(
      () => client.requestToActor('alice', new SelfRequest()).yield(),
      invalidOperation
    );
    await assert.rejects(
      client.requestToActor('bob', new TargetRequest()).submit(),
      invalidOperation
    );
    assert.equal(routeResolutions, 1);
    assert.equal(transportAdmissions, 0);
    assert.equal(handoffCaptures, 0);
    events.push('same-spot:async-rejected');
    const reply = await client.requestToActor('bob', new TargetRequest()).yield();
    events.push(`completion:resume:${reply}`);
  };

  const first = mailboxes.executeActor('alice', () =>
    serial.execute(() =>
      runActorHandlerWithDeferredJoins(() => {
        events.push('handler');
        context.joinSpot('room-a').defer();
      })
    )
  );
  const next = mailboxes.executeActor('alice', () => {
    events.push('alice:next');
  });

  await Promise.all([first, next]);
  assert.equal(routeResolutions, 2);
  assert.equal(transportAdmissions, 1);
  assert.equal(handoffCaptures, 1);
  assert.deepEqual(events.slice(-5), [
    'completion:accepted:start',
    'same-spot:async-rejected',
    'target:bob',
    'completion:resume:pong',
    'alice:next'
  ]);
});

test('rejected deferred Join yields its completion turn while source backlog replays', async () => {
  const events = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  const completionResult = {
    accepted: false,
    async finalizeDeferredJoin() {
      events.push('finalize:start');
      await serial.post(() => {
        events.push('source:replayed');
      });
      events.push('finalize:end');
    }
  };
  const { actor, context } = actorHarness(events, completionResult);
  actor.onJoinCompleted = async (completion) => {
    events.push(`completion:${completion.status}`);
  };

  const completed = serial.execute(() =>
    runActorHandlerWithDeferredJoins(() => {
      events.push('handler');
      context.joinSpot('room-b').defer();
    })
  );
  await Promise.race([
    completed,
    new Promise((_, reject) => {
      const timeout = setTimeout(
        () => reject(new Error('source backlog replay deadlocked behind Join completion')),
        1_000
      );
      timeout.unref();
    })
  ]);

  assert.deepEqual(events.slice(-4), [
    'completion:rejected',
    'finalize:start',
    'source:replayed',
    'finalize:end'
  ]);
});

test('SpotWide deferred Actor Join yields the shared Spot gate while waiting for the target', async () => {
  const events = [];
  let signalJoinStarted;
  const joinStarted = new Promise((resolve) => {
    signalJoinStarted = resolve;
  });
  const releaseJoin = {};
  const joinGate = new Promise((resolve) => {
    releaseJoin.resolve = resolve;
  });
  const state = new ZLinkActorRuntimeState('alice');
  const actorRef = { nodeRid: 'node-a', actorId: 'alice', generation: 7n };
  const coordinator = {
    async joinSpot(actor, runtimeState, spotId, request) {
      events.push(
        `join:start:${actor.actorId}:${runtimeState.actorId}:${spotId}:${request.data()}`
      );
      signalJoinStarted();
      await joinGate;
      events.push('join:target-complete');
      return { accepted: true, actor: actorRef, reply: Message.from('joined') };
    },
    async joinEntrySpot() {
      throw new Error('unexpected Entry Spot join');
    }
  };
  const context = new DefaultZLinkActorContext(
    state,
    coordinator,
    undefined,
    undefined,
    () => 'game',
    undefined
  );
  const actor = {
    actorId: 'alice',
    context,
    async onJoinCompleted() {
      events.push('join:completed');
    }
  };
  state.bindActor(actor, context);
  const serial = new ZLinkSpotSerialTurnExecutor(true);

  const first = serial.execute(() =>
    runActorHandlerWithDeferredJoins(() => {
      events.push('handler:first');
      context.joinSpot('room-a', 'hello').timeout(100).defer();
      events.push('handler:first-end');
    })
  );
  const second = serial.execute(() => {
    events.push('handler:second');
  });

  await joinStarted;
  await second;
  assert.deepEqual(events, [
    'handler:first',
    'handler:first-end',
    'join:start:alice:alice:room-a:"hello"',
    'handler:second'
  ]);

  releaseJoin.resolve();
  await first;
  assert.deepEqual(events, [
    'handler:first',
    'handler:first-end',
    'join:start:alice:alice:room-a:"hello"',
    'handler:second',
    'join:target-complete',
    'join:completed'
  ]);
});

test('Core-routed Actor request submits its reply before deferred Join completion', async () => {
  const events = [];
  class PlayerActor {
    constructor() {
      this.actorId = 'alice';
    }
  }
  class JoinHandler {
    async handle() {
      events.push('handler');
      deferActorJoin({
        discard() {},
        async execute() {
          events.push('completion:0123456789abcdef:fedcba9876543210');
        }
      });
      return { accepted: true };
    }
  }
  const actor = new PlayerActor();
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Request,
    packetName: 'JoinRoom',
    actorType: PlayerActor,
    handlerType: JoinHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'game' } },
    spotId: () => 'entry-a',
    registry,
    resolveActor: () => actor,
    onDisconnectActor: async () => {}
  });
  const parts = [
    Message.from(
      Buffer.from(
        streamProtocol.encodeStreamHeader({
          kind: streamProtocol.ZLinkStreamMessageKind.Request,
          codec: streamProtocol.ZLinkStreamCodec.Json,
          flags: streamProtocol.ZLinkStreamHeaderFlags.None,
          requestSeq: 1n,
          name: 'JoinRoom',
          metadata: new Map()
        })
      )
    ),
    Message.from(Buffer.from('{}'))
  ];
  let replies = 0;

  const result = await dispatch.dispatch(
    undefined,
    'remote',
    'alice',
    parts,
    true,
    undefined,
    undefined,
    (reply) => {
      replies += 1;
      events.push(`reply:${reply.accepted}`);
    }
  );

  assert.equal(result, undefined);
  assert.equal(replies, 1);
  assert.deepEqual(events, [
    'handler',
    'reply:true',
    'completion:0123456789abcdef:fedcba9876543210'
  ]);
});

test('deferred Join is discarded before target admission when reply encoding fails', async () => {
  const events = [];

  await assert.rejects(
    runActorHandlerWithDeferredJoins(
      () => {
        deferActorJoin({
          prepare() {
            events.push('join:prepare');
          },
          discard() {
            events.push('join:discard');
          },
          async execute() {
            events.push('join:execute');
          }
        });
        return 'reply';
      },
      () => {
        events.push('reply:send');
      },
      () => {
        events.push('reply:encode');
        throw new Error('reply encoding failed');
      }
    ),
    /reply encoding failed/
  );

  assert.deepEqual(events, ['reply:encode', 'join:discard']);
});

test('deferred Join continues after reply transport fails once encoding succeeded', async () => {
  const events = [];

  await assert.rejects(
    runActorHandlerWithDeferredJoins(
      () => {
        deferActorJoin({
          prepare() {
            events.push('join:prepare');
          },
          discard() {
            events.push('join:discard');
          },
          async execute() {
            events.push('join:execute');
          }
        });
        return 'reply';
      },
      () => {
        events.push('reply:transport');
        throw new Error('reply transport failed');
      },
      () => {
        events.push('reply:encode');
      }
    ),
    /reply transport failed/
  );

  assert.deepEqual(events, ['reply:encode', 'join:prepare', 'reply:transport', 'join:execute']);
});

test('deferred Actor Join is discarded when request reply encoding fails', async () => {
  const events = [];
  class PlayerActor {
    constructor() {
      this.actorId = 'alice';
    }
  }
  class JoinHandler {
    async handle() {
      deferActorJoin({
        discard() {
          events.push('discard');
        },
        async execute() {
          events.push('execute');
        }
      });
      return { accepted: true };
    }
  }
  const actor = new PlayerActor();
  const registry = new framework.ZLinkSpotActorHandlerRegistryRuntime().addPacket({
    kind: framework.ZLinkActorPacketKind.Request,
    packetName: 'JoinRoom',
    actorType: PlayerActor,
    handlerType: JoinHandler
  });
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: { context: { meshName: 'game' } },
    spotId: () => 'entry-a',
    registry,
    resolveActor: () => actor,
    onDisconnectActor: async () => {}
  });
  const parts = [
    Message.from(
      Buffer.from(
        streamProtocol.encodeStreamHeader({
          kind: streamProtocol.ZLinkStreamMessageKind.Request,
          codec: streamProtocol.ZLinkStreamCodec.Json,
          flags: streamProtocol.ZLinkStreamHeaderFlags.None,
          requestSeq: 1n,
          name: 'JoinRoom',
          metadata: new Map()
        })
      )
    ),
    Message.from(Buffer.from('{}'))
  ];

  await assert.rejects(
    dispatch.dispatch(undefined, 'remote', 'alice', parts, true, undefined, undefined, () => {
      throw new Error('reply encoding failed');
    }),
    /reply encoding failed/
  );
  assert.deepEqual(events, ['discard']);
});

test('deferred Actor Join is discarded when the handler fails', async () => {
  const events = [];
  const { context } = actorHarness(events);

  await assert.rejects(
    runActorHandlerWithDeferredJoins(async () => {
      context.joinSpot('room-a').defer();
      throw new Error('handler failed');
    }),
    /handler failed/
  );
  assert.deepEqual(events, []);
});

test('synchronous Actor handler seals its Join scope before queued microtasks', async () => {
  const events = [];
  const { context, state } = actorHarness(events);
  let deferredError;

  await runActorHandlerWithDeferredJoins(() => {
    queueMicrotask(() => {
      try {
        context.joinSpot('room-a').defer();
      } catch (error) {
        deferredError = error;
      }
    });
    return 'done';
  });

  assert.equal(deferredError?.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('synchronous Spot handler seals its Join scope before queued microtasks', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);
  let deferredError;

  await runSpotHandlerWithDeferredJoins({ context: { leaveActor() {} }, member: actor }, () => {
    queueMicrotask(() => {
      try {
        actor.context.joinSpot('room-a').defer();
      } catch (error) {
        deferredError = error;
      }
    });
    return 'done';
  });

  assert.equal(deferredError?.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('Spot result reads a non-thenable then getter once and activates its Join', async () => {
  const events = [];
  const { context, state } = actorHarness(events);
  let thenReads = 0;

  await runSpotHandlerWithDeferredJoins({ context: { leaveActor() {} } }, () => {
    context.joinSpot('room-a').defer();
    return {
      get then() {
        thenReads += 1;
        if (thenReads > 1) throw new Error('then getter read more than once');
        return undefined;
      }
    };
  });

  assert.equal(thenReads, 1);
  await waitForEvents(events, 2);
  const [join, completion] = events;
  assert.match(join, /^join:alice:alice:room-a::\d+$/);
  assert.equal(completion, 'completion:accepted:7');
  assert.equal(state.hasPendingMembershipTransition, false);
});

test('Spot reply preparation failure discards its Join and releases the claim', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);

  await assert.rejects(
    runSpotHandlerWithDeferredJoins(
      { context: { leaveActor() {} }, member: actor },
      () => {
        actor.context.joinSpot('room-a').defer();
        return 'reply';
      },
      async () => {
        throw new Error('reply encoding failed');
      }
    ),
    /reply encoding failed/
  );

  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('Mesh Spot request reply encoding failure discards its Join and releases the claim', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);
  class MeshSpotRequestHandler {
    handle() {
      actor.context.joinSpot('room-a').defer();
      return {
        toJSON() {
          throw new Error('reply encoding failed');
        }
      };
    }
  }
  const spot = { context: { leaveActor() {} }, member: actor };
  const activation = {
    spotId: 'mesh-spot',
    spot,
    serial: new ZLinkSpotSerialTurnExecutor(true, 'mesh-spot'),
    handlers: {
      snapshot: () => [
        { kind: 'packet', packetName: 'MeshSpotRequest', handlerType: MeshSpotRequestHandler }
      ]
    }
  };
  const dispatch = new ZLinkRoutedSpotPacketDispatch({ resolveActivation: () => activation });

  await assert.rejects(
    dispatch.requestEncoded(
      'mesh-spot',
      'MeshSpotRequest',
      () => ({}),
      { channelName: 'mesh' },
      (response) => JSON.stringify(response)
    ),
    /reply encoding failed/
  );

  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('synchronous Spot handler failure discards its Join and releases the claim', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);

  await assert.rejects(
    runSpotHandlerWithDeferredJoins({ context: { leaveActor() {} }, member: actor }, () => {
      actor.context.joinSpot('room-a').defer();
      throw new Error('handler failed');
    }),
    /handler failed/
  );

  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('callable thenable Spot handler rejection discards its Join and releases the claim', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);
  let rejectHandler;
  const thenable = Object.assign(() => {}, {
    then(_resolve, reject) {
      rejectHandler = reject;
    }
  });

  const pending = runSpotHandlerWithDeferredJoins(
    { context: { leaveActor() {} }, member: actor },
    () => {
      actor.context.joinSpot('room-a').defer();
      return thenable;
    }
  );

  assert.equal(state.hasPendingMembershipTransition, true);
  assert.deepEqual(events, []);
  await Promise.resolve();
  rejectHandler(new Error('handler failed'));

  await assert.rejects(pending, /handler failed/);
  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('a throwing then getter immediately discards the Join and releases the claim', async () => {
  const events = [];
  const { context, state } = actorHarness(events);
  const failure = new Error('then getter failed');
  let reads = 0;
  const pending = runSpotHandlerWithDeferredJoins({ context: { leaveActor() {} } }, () => {
    context.joinSpot('room-a').defer();
    return {
      get then() {
        reads += 1;
        throw failure;
      }
    };
  });
  assert.equal(state.hasPendingMembershipTransition, false);
  await assert.rejects(pending, failure);
  assert.equal(reads, 1);
  assert.deepEqual(events, []);
});

test('a thenable handler reads its then getter once and discards its Join on rejection', async () => {
  const events = [];
  const { actor, state } = actorHarness(events);
  let thenReads = 0;
  const thenable = {
    get then() {
      thenReads += 1;
      if (thenReads > 1) return undefined;
      return (_resolve, reject) => reject(new Error('handler failed'));
    }
  };

  await assert.rejects(
    runSpotHandlerWithDeferredJoins({ context: { leaveActor() {} }, member: actor }, () => {
      actor.context.joinSpot('room-a').defer();
      return thenable;
    }),
    /handler failed/
  );

  assert.equal(thenReads, 1);
  assert.equal(state.hasPendingMembershipTransition, false);
  assert.deepEqual(events, []);
});

test('Actor Join defer rejects detached use, duplicate terminal, and a second pending transition', async () => {
  const events = [];
  const { context, state } = actorHarness(events);

  assert.throws(() => context.joinSpot('room-a').defer(), /handler scope/);
  await runActorHandlerWithDeferredJoins(async () => {
    const call = context.joinSpot('room-a');
    call.defer();
    assert.throws(
      () => call.defer(),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
    );
    assert.throws(
      () => context.joinSpot('room-b').defer(),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
    );
    assert.throws(
      () => state.beginMove(),
      (error) =>
        error.kind === framework.ZLinkFrameworkErrorKind.Unavailable && !('isRetriable' in error)
    );
  });
  await waitForEvents(events, 2);
  const [join, completion] = events.slice(-2);
  assert.match(join, /^join:alice:alice:room-a::\d+$/);
  const remainingTimeout = Number(join.split(':').at(-1));
  assert.ok(remainingTimeout > 0 && remainingTimeout <= 5_000);
  assert.equal(completion, 'completion:accepted:7');
});

test('deferred Actor Join reports an application failure with the public InternalFailure kind', async () => {
  const events = [];
  const failure = new Error('application admission failed');
  const coordinator = {
    async joinSpot() {
      throw failure;
    },
    async joinEntrySpot() {
      throw new Error('unexpected Entry Spot join');
    }
  };
  const state = new ZLinkActorRuntimeState('bob');
  const failingContext = new DefaultZLinkActorContext(
    state,
    coordinator,
    undefined,
    undefined,
    () => 'game',
    undefined
  );
  const failingActor = {
    actorId: 'bob',
    context: failingContext,
    async onJoinCompleted(completion) {
      events.push(completion);
    }
  };
  state.bindActor(failingActor, failingContext);

  await runActorHandlerWithDeferredJoins(async () => {
    failingContext.joinSpot('room-a').defer();
  });
  await waitForEvents(events, 1);

  assert.equal(events[0].status, 'failed');
  assert.equal(events[0].kind, framework.ZLinkFrameworkErrorKind.InternalFailure);
  assert.equal('isRetriable' in events[0], false);
  assert.equal(typeof events[0].operationId.high, 'bigint');
  assert.equal(typeof events[0].operationId.low, 'bigint');
});

for (const entry of [false, true]) {
  for (const relayReady of [false, true]) {
    test(`Join completion owner: entry=${entry}, relayReady=${relayReady}`, async () => {
      const source = [];
      const target = [];
      let pendingDuringFailure;
      let discarded = 0;
      const failure = new Error('source authority Missing');
      const state = new ZLinkActorRuntimeState('join-completion-owner');
      const join = async () => {
        if (!relayReady) throw failure;
        target.push({ status: 'accepted' });
        return {
          accepted: false,
          sourceCleanup: async () => {
            discarded++;
            throw failure;
          }
        };
      };
      const coordinator = { joinSpot: join, joinEntrySpot: join };
      const context = new DefaultZLinkActorContext(
        state,
        coordinator,
        undefined,
        undefined,
        () => 'mesh',
        undefined
      );
      const actor = {
        actorId: state.actorId,
        context,
        onJoinCompleted: async (value) => {
          source.push(value);
          pendingDuringFailure = state.hasPendingMembershipTransition;
        }
      };
      state.bindActor(actor, context);
      await runActorHandlerWithDeferredJoins(() => {
        (entry ? context.joinEntrySpot() : context.joinSpot('target')).defer();
      });
      assert.equal(state.hasPendingMembershipTransition, false);
      if (relayReady) {
        assert.deepEqual(source, []);
        assert.deepEqual(target, [{ status: 'accepted' }]);
        assert.equal(discarded, 1);
      } else {
        assert.equal(source.length, 1);
        assert.equal(source[0].status, 'failed');
        assert.equal(pendingDuringFailure, true);
        assert.deepEqual(target, []);
        assert.equal(discarded, 0);
      }
    });
  }
}

test('other Spot work runs while relayed cleanup is pending', async () => {
  const events = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  let open;
  const pending = new Promise((r) => {
    open = r;
  });
  let started;
  const cleanupStarted = new Promise((r) => {
    started = r;
  });
  const { context } = actorHarness(events, {
    accepted: false,
    sourceCleanup: async () => {
      started();
      await pending;
    }
  });
  const op = serial.executeForMember(() =>
    runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer())
  );
  await cleanupStarted;
  let ran = false;
  const other = serial.post(() => {
    ran = true;
  });
  await new Promise((r) => setImmediate(r));
  const during = ran;
  open();
  await op;
  await other;
  assert.equal(during, true);
});

test('source restoration releases the Actor before the caller observes cleanup', async () => {
  const events = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, 'spot-a');
  const result = {
    accepted: false,
    async sourceCleanup() {
      events.push('cleanup');
      const error = new Error('source preserved');
      markActorJoinSourcePreserved(error);
      throw error;
    }
  };
  let backlog;
  const { actor, context, state } = actorHarness(events, result, {
    async beforeJoinResult(releaseClaim) {
      if (!result.sourceCleanup) return;
      await actor.onJoinCompleted({ status: 'failed' });
      releaseClaim();
      events.push(`restore:${state.hasPendingMembershipTransition}`);
      backlog = serial.post(() => {
        delete result.sourceCleanup;
        result.accepted = true;
        return runActorHandlerWithDeferredJoins(() => context.joinSpot('room-b').defer());
      });
    }
  });
  await serial.executeForMember(() =>
    runActorHandlerWithDeferredJoins(() => context.joinSpot('room-a').defer())
  );
  await backlog;
  assert.deepEqual(
    events.filter((event) => event.startsWith('restore:') || event === 'cleanup'),
    ['restore:false', 'cleanup']
  );
  assert.ok(events.includes('completion:accepted:7'));
  assert.equal(state.hasPendingMembershipTransition, false);
});
