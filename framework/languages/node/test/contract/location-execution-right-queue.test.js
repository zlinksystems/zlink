'use strict';
const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const internal = require('../../packages/framework/dist/internal');
const { aggregateDescriptor } = require('./helpers/location-aggregate-fixture');

const tick = () => new Promise((r) => setImmediate(r));

async function open(t) {
  const c = { mono: 1000, wallShift: 0, fail: false, failProvider: false };
  const backing = createEmptyInMemoryLocationStoreForTesting(() => new Date(1000));
  const provider = {
    read: (...a) => (c.failProvider ? Promise.reject(new Error('down')) : backing.read(...a)),
    write: (...a) => (c.failProvider ? Promise.reject(new Error('down')) : backing.write(...a)),
    scan: (...a) => (c.failProvider ? Promise.reject(new Error('down')) : backing.scan(...a))
  };
  const repo = new internal.ZLinkLocationStoreRepository(
    provider,
    () => new Date(1000),
    undefined,
    () => c.mono,
    5000
  );
  const s = {
    locationStore: repo,
    authorityStore: repo,
    clientServerStore: repo,
    fanoutStore: repo,
    peerStore: repo,
    spotStore: repo,
    actorStore: repo,
    routeStore: repo,
    ownerLeaseStore: repo
  };
  const runtime = new internal.ZLinkLocationRuntime({
    ownerId: 'o',
    stores: s,
    meshNames: ['m'],
    hostsObjects: true,
    monotonicNowMs: () => c.mono,
    elapsedClock: { monotonicMs: () => c.mono, wallMs: () => c.mono + c.wallShift },
    setTimer: (cb) => ({ cb }),
    clearTimer: () => {},
    options: {
      ownerLeaseRenewIntervalMs: 5000,
      ownerLeaseRenewTimeoutMs: 3000,
      ownerLeaseTtlMs: 30000,
      ownerLeaseFencingMarginMs: 5000
    }
  });
  const otherLease = await repo.claimOwnerLease('other-owner', 30_000);
  assert.equal(otherLease.kind, 'claimed');
  const otherDescriptor = aggregateDescriptor(
    {
      meshName: 'm',
      nodeRid: 'other',
      nodeLifecycleGeneration: 1n,
      owner: otherLease.token
    },
    10
  );
  const storedOther = await repo.updateMeshNode(
    otherDescriptor,
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(storedOther.status, internal.ZLinkLocationWriteStatus.Stored);
  await runtime.start('n');
  t.after(() => runtime.stop());
  runtime.confirmOwnerPublication(runtime.currentOwnerToken);
  await tick();
  await tick();
  assert.equal(runtime.ownerAdmissionOpen, true);
  const renew = repo.renewOwnerLease.bind(repo);
  repo.renewOwnerLease = async (...a) => {
    if (c.fail) throw new Error('down');
    return renew(...a);
  };
  const policy = {
    executionFailure: () => runtime.executionFailure(),
    executionDecision: (o, w) => runtime.executionDecision(o, w)
  };
  return { c, runtime, policy };
}

function queueFor(policy, owner) {
  const q = new internal.ZLinkSpotSerialTurnExecutor();
  const barrier = new internal.ZLinkExecutionBarrier();
  barrier.setExecutionPolicy(
    () => policy,
    () => owner
  );
  q.setExecutionBarrier(barrier);
  return q;
}

const submit = (q, f) => q.execute(f);

test('paused queue runs after the renewal reopens', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(
    owner,
    () => true,
    () => {}
  );
  const q = queueFor(policy, owner);
  c.mono += 9000;
  assert.equal(runtime.executionDecision(owner), 'paused');
  c.fail = false;
  let ran = 0;
  const work = submit(q, () => {
    ran++;
  });
  assert.equal(ran, 0);
  for (let i = 0; i < 5; i++) await tick();
  assert.equal(runtime.ownerAdmissionOpen, true);
  await work;
  assert.equal(ran, 1);
});

test('a held Spot request uses the opening instant, even if its turn starts later', async (t) => {
  const { ZLinkRoutedSpotPacketDispatch } = require('../../packages/framework/dist/runtime/spots/spot-routed-spot-packet-dispatch');
  const { heldRequestDeadline } = require('../../packages/framework/dist/runtime/spots/held-request-deadline');
  const { internalFrameworkErrorKind } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(owner, () => true, () => {});
  const calls = [];
  class Handler {
    handle(_spot, payload) {
      calls.push(payload);
      return payload;
    }
  }
  const activation = {
    spot: owner,
    serial: queueFor(policy, owner),
    handlers: { snapshot: () => [{ kind: 'packet', handlerType: Handler }] }
  };
  const dispatcher = new ZLinkRoutedSpotPacketDispatch({
    resolveActivation: () => activation,
    admission: runtime
  });
  const receivedAt = new Date(c.mono);
  function request(payload, text) {
    return dispatcher.request('spot', 'Handler', payload, {
      channelName: 'test',
      requestDeadline: heldRequestDeadline(text, receivedAt)
    });
  }
  c.mono += 9000;
  assert.equal(runtime.executionDecision(owner), 'paused');
  const expired = assert.rejects(
    request('expired', new Date(c.mono).toISOString()),
    (error) => internalFrameworkErrorKind(error) === 'deadlineExceeded'
  );
  let unblock;
  const blocked = submit(activation.serial, () => new Promise((resolve) => { unblock = resolve; }));
  const live = request('live', new Date(c.mono + 1).toISOString());
  const stale = request('stale', receivedAt.toISOString());
  const missing = request('missing', null);
  const invalid = request('invalid', 'invalid');
  assert.deepEqual(calls, []);
  c.fail = false;
  await expired;
  c.mono += 10;
  assert.deepEqual(calls, []);
  unblock();
  await Promise.all([blocked, live, stale, missing, invalid]);
  assert.deepEqual(calls, ['live', 'stale', 'missing', 'invalid']);
});

test('accepted creation waiters resume together when owner admission reopens', async (t) => {
  const { c, runtime } = await open(t);
  const term = runtime.captureExecutionTerm();
  c.mono += 9000;
  assert.equal(runtime.executionDecision(undefined), 'paused');

  const first = runtime.waitForExecutionTerm(term);
  const second = runtime.waitForExecutionTerm(term);
  c.fail = false;
  for (let i = 0; i < 5; i++) await tick();

  await Promise.all([first, second]);
  assert.equal(runtime.executionDecision(undefined), 'allowed');
});

test('accepted creation wait ends on cancellation and host stop', async (t) => {
  const { c, runtime } = await open(t);
  c.mono += 9000;
  assert.equal(runtime.executionDecision(undefined), 'paused');
  const cancellation = new AbortController();
  const canceled = runtime.waitForExecutionTerm(
    runtime.captureExecutionTerm(),
    cancellation.signal
  );
  cancellation.abort();
  await assert.rejects(canceled);

  const stopped = runtime.waitForExecutionTerm(runtime.captureExecutionTerm());
  await runtime.stop();
  await assert.rejects(stopped);
});

test('paused queue resolves with target unavailable after execution right closes permanently', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(
    owner,
    () => true,
    () => {}
  );
  const q = queueFor(policy, owner);
  c.fail = true;
  for (let i = 0; i < 12; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  assert.equal(runtime.executionDecision(owner), 'paused');
  const heldCreation = runtime.waitForExecutionTerm(runtime.captureExecutionTerm());
  let ran = 0;
  const work = submit(q, () => {
    ran++;
  }).then(
    () => 'ran',
    (e) => String(e.kind)
  );
  for (let i = 0; i < 3; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  assert.equal(
    await Promise.race([work, new Promise((r) => setTimeout(() => r('TIMEOUT'), 500))]),
    String(internal.ZLinkFrameworkErrorKind.NotFound)
  );
  assert.equal(ran, 0);
  await assert.rejects(heldCreation);
});

test('nested execution right transition during listener notification still discards and wakes', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  let discarded = 0;
  runtime.trackExecution(
    owner,
    () => true,
    () => {
      discarded++;
    }
  );
  const q = queueFor(policy, owner);
  c.fail = true;
  for (let i = 0; i < 11; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  let ran = 0;
  let work;
  const off = runtime.onOwnerAdmissionChanged((isOpen) => {
    if (isOpen) return;
    off();
    work = submit(q, () => {
      ran++;
    }).then(
      () => 'ran',
      (e) => String(e.kind)
    );
    runtime.executionDecision(owner);
    c.mono += 15000;
  });
  c.mono += 5000;
  await runtime.renewOwnerLeaseOnce();
  await tick();
  assert.equal(runtime.executionDecision(owner), 'lost');
  const r = await Promise.race([work, new Promise((r) => setTimeout(() => r('TIMEOUT'), 500))]);
  assert.deepEqual(
    { r, discarded, ran },
    { r: String(internal.ZLinkFrameworkErrorKind.NotFound), discarded: 1, ran: 0 }
  );
});

test('nested execution right change inside notification triggers discard and wake before any external check', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  let discarded = 0;
  runtime.trackExecution(
    owner,
    () => true,
    () => {
      discarded++;
    }
  );
  const q = queueFor(policy, owner);
  c.fail = true;
  for (let i = 0; i < 11; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  let ran = 0;
  let work;
  const off = runtime.onOwnerAdmissionChanged((isOpen) => {
    if (isOpen) return;
    off();
    work = submit(q, () => {
      ran++;
    }).then(
      () => 'ran',
      (e) => String(e.kind)
    );
    c.mono += 15000;
    // Trigger the nested state change while onExecutionRightChanged is still active.
    runtime.executionDecision(owner);
  });
  c.mono += 5000;
  await runtime.renewOwnerLeaseOnce();
  // Do NOT call runtime.executionDecision(owner) here: the nested notification must have
  // drained synchronously inside onExecutionRightChanged before returning.
  const r = await Promise.race([work, new Promise((r) => setTimeout(() => r('TIMEOUT'), 500))]);
  assert.deepEqual(
    { r, discarded, ran },
    { r: String(internal.ZLinkFrameworkErrorKind.NotFound), discarded: 1, ran: 0 }
  );
});

test('spot timer waits while execution right is paused and runs once reopened', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(
    owner,
    () => true,
    () => {}
  );
  const barrier = new internal.ZLinkExecutionBarrier();
  barrier.setExecutionPolicy(
    () => policy,
    () => owner
  );
  runtime.peerReady('peer-1');
  runtime.probeAcknowledged('peer-1', 0, runtime.directNews());
  c.fail = true;
  c.failProvider = true;
  c.mono += 9000;
  assert.equal(barrier.allowsExecution(), false);

  let ticks = 0;
  const waiting = barrier.waitForExecution().then(() => {
    ticks += 1;
  });
  await tick();
  await tick();
  assert.equal(ticks, 0);

  c.fail = false;
  c.failProvider = false;
  await runtime.renewOwnerLeaseOnce();
  const confirmation = runtime.confirmation();
  if (confirmation !== undefined) {
    runtime.probeAcknowledged('peer-1', confirmation.number, runtime.directNews());
  }
  await waiting;
  assert.equal(ticks, 1);
});

test('spot timer wait ends with target unavailable when execution right closes permanently', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(
    owner,
    () => true,
    () => {}
  );
  const barrier = new internal.ZLinkExecutionBarrier();
  barrier.setExecutionPolicy(
    () => policy,
    () => owner
  );
  c.fail = true;
  for (let i = 0; i < 12; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  const outcome = barrier.waitForExecution().then(
    () => 'ran',
    (e) => String(e.kind)
  );
  for (let i = 0; i < 3; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  assert.equal(
    await Promise.race([outcome, new Promise((r) => setTimeout(() => r('TIMEOUT'), 500))]),
    String(internal.ZLinkFrameworkErrorKind.NotFound)
  );
});

test('work continuing after yield waits while paused and runs after reopening', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(
    owner,
    () => true,
    () => {}
  );
  const q = queueFor(policy, owner);
  let releaseIo;
  const io = new Promise((resolve) => {
    releaseIo = resolve;
  });
  const steps = [];
  const turn = q.execute(async () => {
    steps.push('before');
    await q.yieldPromise(io);
    steps.push('after');
  });
  await tick();
  assert.deepEqual(steps, ['before']);

  runtime.peerReady('peer-1');
  runtime.probeAcknowledged('peer-1', 0, runtime.directNews());
  c.fail = true;
  c.failProvider = true;
  c.mono += 9000;
  assert.equal(runtime.executionDecision(owner), 'paused');
  releaseIo();
  await tick();
  await tick();
  assert.deepEqual(steps, ['before']);

  c.fail = false;
  c.failProvider = false;
  await runtime.renewOwnerLeaseOnce();
  const confirmation = runtime.confirmation();
  if (confirmation !== undefined) {
    runtime.probeAcknowledged('peer-1', confirmation.number, runtime.directNews());
  }
  await turn;
  assert.deepEqual(steps, ['before', 'after']);
});

test('work continuing after yield stops with target unavailable when execution right closes permanently', async (t) => {
  const { c, runtime, policy } = await open(t);
  const owner = {};
  runtime.trackExecution(
    owner,
    () => true,
    () => {}
  );
  const q = queueFor(policy, owner);
  let releaseIo;
  const io = new Promise((resolve) => {
    releaseIo = resolve;
  });
  const steps = [];
  const turn = q
    .execute(async () => {
      steps.push('before');
      await q.yieldPromise(io);
      steps.push('after');
    })
    .then(
      () => 'ran',
      (e) => String(e.kind)
    );
  await tick();
  assert.deepEqual(steps, ['before']);

  c.fail = true;
  for (let i = 0; i < 12; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  releaseIo();
  await tick();
  for (let i = 0; i < 3; i++) {
    c.mono += 5000;
    await runtime.renewOwnerLeaseOnce();
  }
  assert.equal(
    await Promise.race([turn, new Promise((r) => setTimeout(() => r('TIMEOUT'), 500))]),
    String(internal.ZLinkFrameworkErrorKind.NotFound)
  );
  assert.deepEqual(steps, ['before']);
});

for (const [index, mode, lost] of [
  [1, internal.ZLinkUserSpotExecutionMode.SpotWide, false],
  [2, internal.ZLinkUserSpotExecutionMode.PerActor, false],
  [3, internal.ZLinkUserSpotExecutionMode.SpotWide, true]
]) {
  test(`Location runtime §5.1 (${index})`, { timeout: 5000 }, async (t) => {
    const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
    const {
      ZLinkSpotSerialExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-executor');
    const { c, runtime, policy } = await open(t);
    const owner = {};
    runtime.trackExecution(
      owner,
      () => true,
      () => {}
    );
    runtime.peerReady('peer');
    runtime.probeAcknowledged('peer', 0, runtime.directNews());
    const gate = new ZLinkRuntimeAdmissionGate(() => runtime.ownerAdmissionOpen);
    gate.register('m');
    const serial = new ZLinkSpotSerialExecutor(
      new internal.ZLinkSpotSerialTurnExecutor(false),
      mode,
      's'
    );
    const barrier = new internal.ZLinkExecutionBarrier();
    barrier.setExecutionPolicy(() => policy, () => owner);
    serial.setExecutionBarrier(barrier);
    serial.setActorExecutionPolicy(() => policy, () => owner);
    t.after(() => serial.close());

    const calls = [];
    gate.requireRequest('request', 'm');
    const work = Promise.allSettled([
      serial.executeSpot(() => calls.push('spot')),
      serial.executeActor('member', () => calls.push('actor')),
      serial.executeTimer('timer', () => calls.push('timer'))
    ]);
    // The queue runs first. No admission query or heartbeat has noticed the elapsed time.
    c.wallShift += 9000;
    await tick();
    assert.deepEqual(calls, []);
    const confirmation = runtime.confirmation();
    assert.ok(confirmation);
    assert.throws(
      () => {
        gate.requireRequest('request', 'm');
        calls.push('new');
      },
      { kind: internal.ZLinkFrameworkErrorKind.ShuttingDown }
    );

    if (lost) {
      runtime.discardExecution(owner);
      for (const result of await work) {
        assert.equal(result.status, 'rejected');
        assert.equal(result.reason.kind, internal.ZLinkFrameworkErrorKind.NotFound);
      }
      assert.deepEqual(calls, []);
    } else {
      await runtime.renewOwnerLeaseOnce();
      runtime.probeAcknowledged('peer', confirmation.number, runtime.directNews());
      for (const result of await work) assert.equal(result.status, 'fulfilled');
      assert.deepEqual(calls.sort(), ['actor', 'spot', 'timer']);
    }
  });
}
