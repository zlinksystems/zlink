'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  OperationRegistry,
  OperationCancelledError,
  OperationTimeoutError
} = require('../../packages/framework/dist/runtime/foundation/operation-registry');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  ZLinkChannelDispatchServices
} = require('../../packages/framework/dist/runtime/channels/channel-dispatch-services');
const { runWithFlow } = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const {
  ZLinkRuntimeMessageFlowOutcome
} = require('../../packages/framework/dist/contracts/Dispatch/ZLinkDispatchOptions');

test('mixed deadlines expire in earliest-deadline order without early expiration', async () => {
  let now = 100;
  const registry = new OperationRegistry({ now: () => now });
  const expiredOrder = [];

  const longOp = registry.register(30_000);
  const midOp = registry.register(200);
  const shortOp = registry.register(50);
  const fracOp = registry.register(50, 'registry', undefined, 150.7);
  const earlierSameSlot = registry.register(50, 'registry', undefined, 150.2);

  const track = (label, op) =>
    op.promise.then(
      () => {},
      (err) => {
        expiredOrder.push([label, err]);
      }
    );

  const settled = [
    track('long', longOp),
    track('mid', midOp),
    track('short', shortOp),
    track('frac', fracOp),
    track('earlierSameSlot', earlierSameSlot)
  ];

  try {
    assert.equal(registry.nextDeadlineMs(), 150);

    // Before 150: nothing expires
    now = 149.9;
    assert.equal(registry.expire(now, now + 10), 0);
    assert.equal(registry.nextDeadlineMs(), 150);

    // At 150.0: only shortOp (deadline 150) expires, not 150.2 or 150.7 in the same 1ms slot
    now = 150.0;
    assert.equal(registry.expire(now, now + 10), 1);
    assert.equal(registry.isPending(shortOp.id), false);
    assert.equal(registry.isPending(earlierSameSlot.id), true);
    assert.equal(registry.isPending(fracOp.id), true);
    assert.equal(registry.nextDeadlineMs(), 150.2);

    // At 150.5: only earlierSameSlot (150.2) expires, fracOp (150.7) still pending
    now = 150.5;
    assert.equal(registry.expire(now, now + 10), 1);
    assert.equal(registry.isPending(earlierSameSlot.id), false);
    assert.equal(registry.isPending(fracOp.id), true);
    assert.equal(registry.nextDeadlineMs(), 150.7);

    // At 150.7: fracOp expires
    now = 150.7;
    assert.equal(registry.expire(now, now + 10), 1);
    assert.equal(registry.isPending(fracOp.id), false);
    assert.equal(registry.isPending(midOp.id), true);
    assert.equal(registry.isPending(longOp.id), true);
    assert.equal(registry.nextDeadlineMs(), 300);

    // At 300: midOp expires, longOp still pending
    now = 300;
    assert.equal(registry.expire(now, now + 10), 1);
    assert.equal(registry.isPending(midOp.id), false);
    assert.equal(registry.isPending(longOp.id), true);

    // At 30_100: longOp expires
    now = 30_100;
    assert.equal(registry.expire(now, now + 10), 1);
    assert.equal(registry.size, 0);
    assert.equal(registry.nextDeadlineMs(), Infinity);

    await Promise.all(settled);
    assert.deepEqual(
      expiredOrder.map(([label]) => label),
      ['short', 'earlierSameSlot', 'frac', 'mid', 'long']
    );
    for (const [, err] of expiredOrder) {
      assert.ok(err instanceof OperationTimeoutError);
    }
  } finally {
    registry.close();
    await Promise.all(settled);
  }
});

test('delayed visit beyond 256ms expires all past entries in ascending deadline order', async () => {
  let now = 0;
  const registry = new OperationRegistry({ now: () => now });
  const order = [];
  const observer = {
    operationCompleted() {},
    operationFailed(_id, _reason, ctx) {
      order.push(ctx);
    }
  };

  // Register out of order across multiple 256ms rotations and same slots
  const specs = [
    ['d900', 900],
    ['d10', 10],
    ['d520', 520],
    ['d266', 266], // same slot (10) as d10
    ['d1500', 1500],
    ['d300', 300]
  ];
  for (const [label, deadline] of specs) {
    const op = registry.register(deadline, 'registry', label, deadline);
    op.setObserver(observer, label);
    op.promise.catch(() => {});
  }

  // Jump > 256ms (to 1000ms)
  now = 1000;
  const expired = registry.expire(now, now + 100);
  assert.equal(expired, 5);
  assert.deepEqual(order, ['d10', 'd266', 'd300', 'd520', 'd900']);
  assert.equal(registry.size, 1);
  assert.equal(registry.nextDeadlineMs(), 1000 + 256);

  registry.close();
});

test('turnDeadlineMs budget pause preserves remaining due entries and skips completed ones', async () => {
  let now = 0;
  let clockReads = 0;
  const registry = new OperationRegistry({ now: () => now + clockReads++ });

  const expiredIds = [];
  const completedIds = [];
  const observer = {
    operationCompleted(id, value) {
      completedIds.push([id, value]);
    },
    operationFailed(id) {
      expiredIds.push(id);
    }
  };

  const ops = [
    registry.register(40, 'registry', undefined, 40),
    registry.register(10, 'registry', undefined, 10),
    registry.register(30, 'registry', undefined, 30),
    registry.register(20, 'registry', undefined, 20)
  ];
  for (const op of ops) {
    op.setObserver(observer);
    op.promise.catch(() => {});
  }

  // Budget allows 2 clock reads (100 < 102, 101 < 102; 3rd read 102 < 102 is false)
  now = 100;
  clockReads = 0;
  assert.equal(registry.expire(now, now + 2), 2);
  assert.deepEqual(expiredIds, [ops[1].id, ops[3].id]); // deadlines 10, 20
  assert.equal(registry.nextDeadlineMs(), 30);

  // Reply arrives for ops[2] (deadline 30) before next visit
  assert.equal(registry.complete(ops[2].id, 'ok'), true);
  assert.deepEqual(completedIds, [[ops[2].id, 'ok']]);

  // Next visit expires remaining ops[0] (deadline 40)
  clockReads = 0;
  assert.equal(registry.expire(now, now + 10), 1);
  assert.deepEqual(expiredIds, [ops[1].id, ops[3].id, ops[0].id]);
  assert.equal(registry.size, 0);
  assert.equal(registry.nextDeadlineMs(), Infinity);
});

test('reply, cancellation, shutdown, and non-finite deadlines behave consistently', async () => {
  let now = 50;
  const registry = new OperationRegistry({ now: () => now });

  const senderOwned = registry.register(10, 'sender');
  const infOp = registry.register(10, 'registry', undefined, Infinity);
  const nanOp = registry.register(10, 'registry', undefined, NaN);
  const replied = registry.register(20);
  const cancelled = registry.register(20);
  const timedOut = registry.register(20);

  const cancelledPromise = cancelled.promise.catch((err) => err);
  const timedOutPromise = timedOut.promise.catch((err) => err);
  const senderPromise = senderOwned.promise.catch((err) => err);
  const infPromise = infOp.promise.catch((err) => err);
  const nanPromise = nanOp.promise.catch((err) => err);

  // Reply wins before expiry
  assert.equal(replied.complete('done'), true);
  assert.equal(await replied.promise, 'done');

  // Cancel wins before expiry
  assert.equal(registry.cancel(cancelled.id, 'caller cancelled'), true);
  assert.ok((await cancelledPromise) instanceof OperationCancelledError);

  // Expire at 70: only timedOut expires; senderOwned, infOp, nanOp remain pending
  now = 70;
  assert.equal(registry.expire(now, now + 10), 1);
  assert.ok((await timedOutPromise) instanceof OperationTimeoutError);
  assert.equal(registry.isPending(senderOwned.id), true);
  assert.equal(registry.isPending(infOp.id), true);
  assert.equal(registry.isPending(nanOp.id), true);
  assert.equal(registry.nextDeadlineMs(), 70 + 256);

  // Close cancels all remaining entries and resets index
  registry.close('shutdown');
  assert.equal(registry.size, 0);
  assert.equal(registry.nextDeadlineMs(), Infinity);
  for (const p of [senderPromise, infPromise, nanPromise]) {
    assert.ok((await p) instanceof OperationCancelledError);
  }
});

function createDrainTestOutbound(activeTargetsProvider) {
  let changeHandler;
  let disposedCount = 0;
  const sockets = {
    clientServerMonitoringSource() {
      return {
        onChange(handler) {
          changeHandler = handler;
        },
        dispose() {
          disposedCount += 1;
        }
      };
    },
    clientServerActiveTargets() {
      return activeTargetsProvider();
    }
  };
  const outbound = new ZLinkChannelOutboundOperations(sockets, {}, {});
  return {
    outbound,
    triggerChange: () => changeHandler?.(),
    disposedCount: () => disposedCount
  };
}

test('checkClientServerDrain skips a waiter removed by an earlier waiter in the same pass', () => {
  const { outbound } = createDrainTestOutbound(() => []);
  const controller = new AbortController();
  const called = [];

  const waiter2 = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('w2');
    }
  };
  const waiter3 = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('w3');
    }
  };
  const waiter1 = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('w1');
      outbound.disposeClientServerDrainWaiter(waiter2);
    }
  };

  outbound.attachClientServerDrainWaiter('orders', controller.signal, waiter1);
  outbound.attachClientServerDrainWaiter('orders', controller.signal, waiter2);
  outbound.attachClientServerDrainWaiter('orders', controller.signal, waiter3);

  controller.abort();

  assert.deepEqual(called, ['w1', 'w3']);
});

test('checkClientServerDrain does not invoke a waiter added during the current snapshot pass', () => {
  let serving = false;
  const { outbound, triggerChange } = createDrainTestOutbound(() =>
    serving ? [{ state: 'serving', weight: 100 }] : []
  );
  const controller = new AbortController();
  const called = [];

  const waiter3 = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('w3');
    }
  };
  const waiter2 = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('w2');
    }
  };
  const waiter1 = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('w1');
      // Attach waiter3 while channel still has waiter2 (channel remains alive & checking=true)
      // and a serving server recovers before the next revision check.
      serving = true;
      outbound.attachClientServerDrainWaiter('orders', controller.signal, waiter3);
    }
  };

  outbound.attachClientServerDrainWaiter('orders', controller.signal, waiter1);
  outbound.attachClientServerDrainWaiter('orders', controller.signal, waiter2);

  controller.abort();

  // Only the snapshot [w1, w2] was invoked; w3 was NOT called in this pass.
  assert.deepEqual(called, ['w1', 'w2']);

  // Once serving drops again, w3 IS notified on the subsequent check.
  serving = false;
  triggerChange();
  assert.deepEqual(called, ['w1', 'w2', 'w3']);
});

test('drain channel cache is cleared when channel or signal state is disposed', () => {
  let serving = true;
  const { outbound, triggerChange } = createDrainTestOutbound(() =>
    serving ? [{ state: 'serving', weight: 100 }] : []
  );
  const controller = new AbortController();
  const called = [];

  // 1. Attach and dispose a waiter so the channel state is disposed
  const first = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('first');
    }
  };
  outbound.attachClientServerDrainWaiter('orders', controller.signal, first);
  outbound.disposeClientServerDrainWaiter(first);

  // 2. Attach a second waiter on the same (signal, channelName) -> must get a fresh live state
  const second = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('second');
    }
  };
  outbound.attachClientServerDrainWaiter('orders', controller.signal, second);

  controller.abort();
  assert.deepEqual(called, []);

  serving = false;
  triggerChange();
  assert.deepEqual(called, ['second']);

  // 3. After channel & signal state were disposed on abort+empty, attach a third waiter
  const third = {
    drainChannel: undefined,
    onNoServingServer() {
      called.push('third');
    }
  };
  outbound.attachClientServerDrainWaiter('orders', controller.signal, third);
  assert.deepEqual(called, ['second', 'third']);
});

test('traceClientServerTerminal preserves trace output and ambient flow when diagnostics are on', () => {
  const recorded = [];
  const dispatchServices = {
    flowCreationEnabled: () => true,
    beginOutbound(outcome, result) {
      return {
        trace(event) {
          const {
            currentFlowContext
          } = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
          recorded.push({ outcome, result, event, flow: currentFlowContext() });
        }
      };
    }
  };
  const outbound = new ZLinkChannelOutboundOperations({}, {}, dispatchServices);
  const ambientFlow = { flowId: 'flow-zl353-test', flowOrigin: 'local' };

  outbound.traceClientServerTerminal('orders', 'Ping', 'corr-1', ambientFlow, 'succeeded');
  assert.equal(recorded.length, 1);
  assert.equal(recorded[0].outcome, ZLinkRuntimeMessageFlowOutcome.ReplyReceived);
  assert.equal(recorded[0].result, 'succeeded');
  assert.equal(recorded[0].event.channelName, 'orders');
  assert.equal(recorded[0].event.packetName, 'Ping');
  assert.equal(recorded[0].event.correlationId, 'corr-1');
  assert.deepEqual(recorded[0].flow, ambientFlow);

  // Also works without ambientFlow
  outbound.traceClientServerTerminal('orders', 'Ping', 'corr-2', undefined, 'timed_out');
  assert.equal(recorded.length, 2);
  assert.equal(recorded[1].result, 'timed_out');
  assert.equal(recorded[1].event.correlationId, 'corr-2');
  assert.equal(recorded[1].flow, undefined);
});
