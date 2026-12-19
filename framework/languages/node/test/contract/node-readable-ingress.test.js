'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: nextTurn } = require('node:timers/promises');
const { setTimeout: delay } = require('node:timers/promises');
const { ZLinkNodeRawMeshBackend } =
  require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const { ZLinkNodeRawBindingPort } =
  require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const { ApplicationJobQueue, resolveApplicationJobQueueConfiguration } =
  require('../../packages/framework/dist/runtime/host/application-job-queue');

function fixture(registrationFailure) {
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration(
    { maxQueuedApplicationJobs: 1n }, () => 1n
  ));
  let readable;
  let pending = 0;
  let receives = 0;
  let released = 0;
  let registrations = 0;
  let routeObservations = 0;
  let closed = false;
  let drained;
  let routesObserved;
  const sourceRoute = Buffer.from('peer');
  const parts = [Buffer.from([0xff])];
  const router = {
    allocateRecord: require('./helpers/framework-record').allocateRecordBuffer,
    setRoutingId() {}, setReceiveFlowState() {}, bind() {},
    localEndpoint: () => 'tcp://127.0.0.1:54321',
    setReadableHandler(handler) {
      registrations++;
      if (registrationFailure) throw registrationFailure;
      readable = handler;
    },
    routesSnapshot() { routeObservations++; routesObserved?.(); return []; },
    receive(dontWait) {
      assert.equal(closed, false);
      assert.equal(typeof readable, 'function', 'ingress requires binding readiness registration');
      assert.equal(dontWait, true);
      assert.equal(queue.snapshot().permitsInUse, 1n, 'receive must own the host permit');
      receives++;
      if (pending === 0) { drained?.(); return undefined; }
      pending--;
      return { sourceRid: 'peer', sourceRoute, parts, close() { released++; } };
    },
    close() { closed = true; }
  };
  const host = { createRouter: () => router, close() { router.close(); } };
  const backend = new ZLinkNodeRawMeshBackend('readable', 'readable-node',
    { createHost: () => host }, queue);
  backend.setBind('tcp://127.0.0.1:54321');
  return {
    backend, queue,
    get state() { return { receives, released, registrations, routeObservations, closed }; },
    notify(count) {
      pending += count;
      readable(true, false);
    },
    notifyRoute() { readable(false, true); },
    untilDrained() { return new Promise(( resolve ) => { drained = resolve; }); },
    untilRoutesObserved() { return new Promise(( resolve ) => { routesObserved = resolve; }); }
  };
}

test('RouteMesh observes routes only on route readiness and idle maintenance never receives', async () => {
  const f = fixture();
  f.backend.start();
  try {
    assert.equal(f.state.registrations, 1);
    await delay(10);
    assert.equal(f.state.routeObservations, 0);
    const observed = f.untilRoutesObserved();
    f.notifyRoute();
    await observed;
    assert.equal(f.state.routeObservations, 1);
    await delay(10);
    assert.equal(f.state.routeObservations, 1);
    assert.equal(f.state.receives, 0);
  } finally { await f.backend.close(); }
});

test('one readiness notification drains beyond a batch to no-data with the host permit', async () => {
  const f = fixture();
  f.backend.start();
  try {
    const drained = f.untilDrained();
    f.notify(130);
    await drained;
    await nextTurn();
    assert.equal(f.state.released, 130);
    assert.ok(f.state.receives >= 131, 'the receive result, not the notification, ends the drain');
    assert.equal(f.queue.snapshot().permitsInUse, 0n);
    const receives = f.state.receives;
    await delay(10);
    assert.equal(f.state.receives, receives, 'no-data ends receive work until another notification');
    assert.equal(f.state.routeObservations, 0, 'receive readiness does not observe routes');
  } finally { await f.backend.close(); }
});

test('readiness during a capacity wait coalesces into one drain and resumes without another event', async () => {
  const f = fixture();
  const occupied = await f.queue.acquire(undefined, 'remote');
  f.backend.start();
  try {
    const drained = f.untilDrained();
    f.notify(1);
    await nextTurn();
    for (let index = 0; index < 10; index++) f.notify(1);
    await nextTurn();
    assert.equal(f.state.receives, 0);
    assert.equal(f.queue.snapshot().capacityWaiters, 1n);
    occupied.releaseAfterInternalProcessing();
    await drained;
    await nextTurn();
    assert.equal(f.state.released, 11);
    assert.equal(f.queue.snapshot().permitsInUse, 0n);
  } finally { await f.backend.close(); }
});

for (const handoff of [false, true]) test(`close ends readiness admission across permit handoff=${handoff}`, async () => {
  const f = fixture();
  const occupied = await f.queue.acquire(undefined, 'remote');
  f.backend.start();
  f.notify(1);
  await nextTurn();
  assert.equal(f.queue.snapshot().capacityWaiters, 1n);
  if (handoff) occupied.releaseAfterInternalProcessing();
  await f.backend.close();
  f.notify(1);
  await nextTurn();
  assert.equal(f.state.receives, 0);
  assert.equal(f.queue.snapshot().capacityWaiters, 0n);
  if (!handoff) occupied.releaseAfterInternalProcessing();
  assert.equal(f.queue.snapshot().permitsInUse, 0n);
});

test('RouteMesh startup fails and closes its socket if readiness registration fails', () => {
  const failure = new Error('watch registration failed');
  const f = fixture(failure);
  assert.throws(() => f.backend.start(), ( error ) => error === failure);
  assert.equal(f.state.closed, true);
  assert.equal(f.state.receives, 0);
});

test('raw binding port keeps its socket-lifetime event-loop poller on handler replacement', ( t ) => {
  const host = new ZLinkNodeRawBindingPort().createHost();
  try {
    const router = host.createRouter();
    const registered = t.mock.method(router.socket, 'setReadableHandler');
    const handler = () => {};
    router.setReadableHandler(handler);
    assert.equal(registered.mock.callCount(), 0);
  } finally { host.close(); }
});

test('raw binding port exposes receive flow only on ROUTER sockets', (t) => {
  const host = new ZLinkNodeRawBindingPort().createHost();
  try {
    const dealer = host.createDealer();
    const router = host.createRouter();
    assert.equal('setReceiveFlowState' in dealer, false);
    const apply = t.mock.method(router.socket, 'setReceiveFlowState', () => {});
    router.setReceiveFlowState('paused');
    router.setReceiveFlowState('running');
    const { ReceiveFlowState } = require('@zlink-systems/zlink');
    assert.deepEqual(apply.mock.calls.map((call) => call.arguments[0]), [
      ReceiveFlowState.PAUSED,
      ReceiveFlowState.RUNNING
    ]);
  } finally { host.close(); }
});
