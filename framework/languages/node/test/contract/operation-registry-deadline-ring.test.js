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

test('delayed visit beyond 256ms expires all past entries', async () => {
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
  assert.deepEqual(new Set(order), new Set(['d10', 'd266', 'd300', 'd520', 'd900']));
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

test('short 1ms expirations with 1000 distant entries do not scan all N entries per visit', async () => {
  let now = 100;
  const registry = new OperationRegistry({ now: () => now });
  const distant = [];
  for (let i = 0; i < 1000; i++) {
    // 1000 distant entries: half clustered in one distant slot, half spread across 128 distant slots.
    const timeout = i < 500 ? (10 + i) * 256 : 10_000 + (i % 128);
    const op = registry.register(timeout);
    op.promise.catch(() => {});
    distant.push(op);
  }

  const shorts = [];
  for (let step = 1; step <= 20; step++) {
    const op = registry.register(step);
    op.promise.catch(() => {});
    shorts.push(op);
  }

  const inspectedCounts = [];
  for (let step = 1; step <= 19; step++) {
    now = 100 + step;
    const expired = registry.expire(now, now + 100);
    assert.equal(expired, 1);
    inspectedCounts.push(registry.lastExpireInspectedEntries);
    assert.equal(registry.nextDeadlineMs(), now + 1);
  }

  const maxInspected = Math.max(...inspectedCounts);
  assert.ok(
    maxInspected < 50,
    `expected O(1) per-visit inspection independent of N=1000, got max=${maxInspected} (${inspectedCounts.join(',')})`
  );

  registry.close();
  await Promise.all([...distant, ...shorts].map((op) => op.promise.catch(() => {})));
});

test('turnDeadlineMs cursor resumes mid-sweep across expiration and next-visit phases', async () => {
  let now = 100;
  let budgetLeft = 100;
  const registry = new OperationRegistry({
    now: () => (budgetLeft-- > 0 ? now : now + 10)
  });

  const dueOps = Array.from({ length: 4 }, () => {
    const op = registry.register(5, 'registry', undefined, 105);
    op.promise.catch(() => {});
    return op;
  });
  const upcoming = registry.register(10, 'registry', undefined, 110);
  upcoming.promise.catch(() => {});

  now = 105;
  budgetLeft = 2;
  assert.equal(registry.expire(now, now + 1), 2);
  assert.equal(registry.lastExpireInspectedEntries, 2);
  assert.equal(registry.size, 3);
  assert.equal(registry.nextDeadlineMs(), 105);

  // In-rotation entries are prepended to the slot head, so dueOps[3] and dueOps[2] expired first.
  assert.equal(registry.complete(dueOps[1].id, 'replied'), true);
  assert.equal(await dueOps[1].promise, 'replied');

  // Add 1,100 distant entries ahead of slot 110 so Phase 2 (nextVisit) hits its stride budget check.
  const distant = Array.from({ length: 1100 }, () => {
    const op = registry.register(10_000, 'registry', undefined, 107 + 10 * 256);
    op.promise.catch(() => {});
    return op;
  });

  // Turn 2: budget=1 allows expiring dueOps[0], then Phase 2 pauses at entry 1024 in slot 107.
  budgetLeft = 1;
  assert.equal(registry.expire(now, now + 1), 1);
  assert.equal(registry.size, 1 + distant.length);
  assert.equal(registry.nextDeadlineMs(), 105);

  // Turn 3: resumes from cursor in slot 107 without rescanning earlier entries, then finds upcoming at 110.
  budgetLeft = 10;
  assert.equal(registry.expire(now, now + 1), 0);
  assert.ok(
    registry.lastExpireInspectedEntries < 200,
    `expected resumed nextVisit to inspect only remaining tail, got ${registry.lastExpireInspectedEntries}`
  );
  assert.equal(registry.nextDeadlineMs(), 110);

  registry.close();
  await Promise.all([...dueOps, upcoming, ...distant].map((op) => op.promise.catch(() => {})));
});

test('budget pause across tick boundary does not delay skipped same-slot entry by a rotation', async () => {
  let now = 100;
  let budgetLeft = 100;
  const registry = new OperationRegistry({
    now: () => (budgetLeft-- > 0 ? now : now + 10)
  });

  // In-rotation entries prepend to slot head, so slot 105 order is: 105.7 -> 105.0 -> 105.1.
  const due2 = registry.register(5.1, 'registry', undefined, 105.1);
  const due1 = registry.register(5.0, 'registry', undefined, 105.0);
  const laterInSlot = registry.register(5.7, 'registry', undefined, 105.7);
  for (const op of [due1, due2, laterInSlot]) op.promise.catch(() => {});

  // At 105.2: skips 105.7, expires 105.0, pauses on budget before 105.1.
  now = 105.2;
  budgetLeft = 1;
  assert.equal(registry.expire(now, now + 1), 1);
  assert.equal(registry.isPending(due1.id), false);
  assert.equal(registry.isPending(due2.id), true);
  assert.equal(registry.isPending(laterInSlot.id), true);

  // Resume after time crosses into tick 106: expires 105.1 and keeps next visit at 105.7.
  now = 106.3;
  budgetLeft = 10;
  assert.equal(registry.expire(now, now + 1), 1);
  assert.equal(registry.isPending(due2.id), false);
  assert.equal(registry.nextDeadlineMs(), 105.7);

  // Immediate follow-up visit expires 105.7 without waiting a 256ms rotation.
  assert.equal(registry.expire(now, now + 1), 1);
  assert.equal(registry.isPending(laterInSlot.id), false);
  assert.equal(registry.size, 0);

  registry.close();
  await Promise.all([due1, due2, laterInSlot].map((op) => op.promise.catch(() => {})));
});

test('reentrant registration into active sweep slot expires on time', async () => {
  let now = 100;
  const registry = new OperationRegistry({ now: () => now });
  let reentrantId = null;
  const failed = [];
  const observer = {
    operationCompleted() {},
    operationFailed(_id, _reason, ctx) {
      failed.push(ctx);
      if (ctx === 'first') {
        // Register a new operation in the same 1ms slot (105) during active sweep of slot 105.
        reentrantId = registry.registerObserved(0.5, observer, 'reentrant');
      }
    }
  };

  // Keep another pending entry so the registry stays non-empty and sweepActive stays true.
  const keeper = registry.register(100, 'registry', 'keeper', 200);
  keeper.promise.catch(() => {});
  const first = registry.register(5.125, 'registry', 'first', 105.125);
  first.setObserver(observer, 'first');
  first.promise.catch(() => {});

  // At 105.25: expires first (105.125); observer registers reentrant at 105.75 in the same slot 105.
  now = 105.25;
  assert.equal(registry.expire(now, now + 10), 1);
  assert.notEqual(reentrantId, null);
  assert.equal(registry.isPending(reentrantId), true);
  assert.equal(registry.nextDeadlineMs(), 105.75);

  // At 105.75: reentrant must expire immediately, not a 256ms rotation later.
  now = 105.75;
  assert.equal(registry.expire(now, now + 10), 1);
  assert.equal(registry.isPending(reentrantId), false);
  assert.deepEqual(failed, ['first', 'reentrant']);
  assert.equal(registry.size, 1);
  assert.equal(registry.nextDeadlineMs(), 200);

  registry.close();
  await Promise.all([first, keeper].map((op) => op.promise.catch(() => {})));
});

test('expire(Infinity, Infinity) expires all finite deadlines without stalling and preserves sender-owned entries', async () => {
  let now = 1000;
  const registry = new OperationRegistry({ now: () => now });

  const near = registry.register(5, 'registry', 'near', 1005);
  const far = registry.register(10000, 'registry', 'far', 11000);
  const senderOwned = registry.register(0, 'sender', 'sender');
  near.promise.catch(() => {});
  far.promise.catch(() => {});
  senderOwned.promise.catch(() => {});

  assert.equal(registry.expire(Infinity, Infinity), 2);
  assert.equal(registry.isPending(near.id), false);
  assert.equal(registry.isPending(far.id), false);
  assert.equal(registry.isPending(senderOwned.id), true);
  assert.equal(registry.size, 1);

  // Subsequent registrations and finite sweeps remain healthy after an Infinity sweep.
  now = 1010;
  const followUp = registry.register(50, 'registry', 'followUp', 1060);
  followUp.promise.catch(() => {});
  assert.equal(registry.nextDeadlineMs(), 1060);

  now = 1060;
  assert.equal(registry.expire(now, now + 10), 1);
  assert.equal(registry.isPending(followUp.id), false);
  assert.equal(registry.isPending(senderOwned.id), true);

  registry.close();
  await Promise.all([near, far, senderOwned, followUp].map((op) => op.promise.catch(() => {})));
});

test('expire(Infinity, turnDeadlineMs) respects turn budget and resumes across calls', async () => {
  let now = 500;
  let budgetLeft = 100;
  const registry = new OperationRegistry({
    now: () => (budgetLeft-- > 0 ? now : now + 10)
  });

  const ops = [
    registry.register(10, 'registry', 'a', 510),
    registry.register(20, 'registry', 'b', 520),
    registry.register(500, 'registry', 'c', 1000)
  ];
  for (const op of ops) op.promise.catch(() => {});

  budgetLeft = 1;
  assert.equal(registry.expire(Infinity, now + 1), 1);
  assert.equal(registry.size, 2);
  assert.ok(Number.isFinite(registry.nextDeadlineMs()));
  assert.ok(registry.nextDeadlineMs() <= now + 500);

  budgetLeft = 10;
  assert.equal(registry.expire(Infinity, now + 1), 2);
  assert.equal(registry.size, 0);
  assert.equal(registry.nextDeadlineMs(), Infinity);

  registry.close();
  await Promise.all(ops.map((op) => op.promise.catch(() => {})));
});

test('expire handles huge finite, NaN, and -Infinity timestamps without stalling or corrupting nextDeadlineMs', async () => {
  let now = 200;
  const registry = new OperationRegistry({ now: () => now });

  const op = registry.register(50, 'registry', 'op', 250);
  op.promise.catch(() => {});

  assert.equal(registry.expire(Number.NaN, Infinity), 0);
  assert.equal(registry.expire(Number.NEGATIVE_INFINITY, Infinity), 0);
  assert.equal(registry.isPending(op.id), true);
  assert.equal(registry.nextDeadlineMs(), 250);

  assert.equal(registry.expire(Number.MAX_VALUE, Infinity), 1);
  assert.equal(registry.isPending(op.id), false);
  assert.equal(registry.size, 0);

  registry.close();
  await op.promise.catch(() => {});
});
