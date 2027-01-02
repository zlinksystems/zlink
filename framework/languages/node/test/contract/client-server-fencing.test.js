const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');
const assert = require('node:assert/strict');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  decodeChannelReply,
  encodeChannelEnvelopeParts,
  closeMessages
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');

function makeStores(store) {
  return {
    locationStore: store,
    peerStore: store,
    ownerLeaseStore: store,
    clientServerStore: store,
    fanoutStore: store
  };
}

function createManualClock() {
  let nowMs = 1_000;
  let nextId = 1;
  const timers = new Map();
  return {
    monotonicNowMs: () => nowMs,
    setTimer(callback, delayMs) {
      const id = nextId++;
      timers.set(id, { at: nowMs + Math.max(0, delayMs), callback });
      return id;
    },
    clearTimer(id) {
      timers.delete(id);
    },
    jumpWithoutTimers(deltaMs) {
      nowMs += deltaMs;
    },
    advance(deltaMs) {
      nowMs += deltaMs;
      for (;;) {
        let dueId;
        let dueEntry;
        for (const [id, entry] of timers) {
          if (entry.at <= nowMs && (dueEntry === undefined || entry.at < dueEntry.at)) {
            dueId = id;
            dueEntry = entry;
          }
        }
        if (dueEntry === undefined) break;
        timers.delete(dueId);
        dueEntry.callback();
      }
    }
  };
}

test('ZLinkLocationRuntime fires onOwnerAdmissionChanged(false) at fencing deadline even while renewOwnerLease hangs', async () => {
  const baseStore = new framework.ZLinkInMemoryLocationRepository();
  let hangRenew = false;
  let releaseRenew;
  const origRenew = baseStore.renewOwnerLease.bind(baseStore);
  baseStore.renewOwnerLease = (...args) => {
    if (hangRenew) {
      return new Promise((resolve) => {
        releaseRenew = () => resolve(origRenew(...args));
      });
    }
    return origRenew(...args);
  };
  const hangingStore = baseStore;

  const clock = createManualClock();
  const runtime = new framework.ZLinkLocationRuntime({
    stores: makeStores(hangingStore),
    ownerId: 'fencing-owner',
    monotonicNowMs: clock.monotonicNowMs,
    setTimer: clock.setTimer,
    clearTimer: clock.clearTimer,
    options: {
      ownerLeaseTtlMs: 3_000,
      ownerLeaseRenewIntervalMs: 1_000,
      ownerLeaseRenewTimeoutMs: 500,
      ownerLeaseFencingMarginMs: 500
    }
  });

  const transitions = [];
  const unsubscribe = runtime.onOwnerAdmissionChanged((open) => transitions.push(open));
  try {
    await runtime.start('host-fencing');
    runtime.confirmOwnerPublication(runtime.currentOwnerToken);
    assert.equal(runtime.ownerAdmissionOpen, true);
    assert.deepEqual(transitions, [true]);

    // Trigger a hanging renewal, then advance past the fencing deadline while it stays unresolved.
    hangRenew = true;
    clock.advance(1_000);
    assert.equal(
      typeof releaseRenew,
      'function',
      'heartbeat should have started hanging renewOwnerLease'
    );
    clock.advance(2_000);

    assert.equal(runtime.ownerAdmissionOpen, false);
    assert.deepEqual(transitions, [true, false]);

    // Resolving the renewal restores admission and fires true again.
    hangRenew = false;
    releaseRenew();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(runtime.ownerAdmissionOpen, true);
    assert.deepEqual(transitions, [true, false, true]);
  } finally {
    unsubscribe();
    await runtime.stop();
  }
});

test('ClientServer server sets router.peerWeight=0 on fencing, preserves weight edits while fenced, and restores on lease recovery', async () => {
  const baseStore = new framework.ZLinkInMemoryLocationRepository();
  let hangRenew = false;
  let releaseRenew;
  const origRenew = baseStore.renewOwnerLease.bind(baseStore);
  baseStore.renewOwnerLease = (...args) => {
    if (hangRenew) {
      return new Promise((resolve) => {
        releaseRenew = () => resolve(origRenew(...args));
      });
    }
    return origRenew(...args);
  };
  const hangingStore = baseStore;

  const clock = createManualClock();
  const runtime = new framework.ZLinkLocationRuntime({
    stores: makeStores(hangingStore),
    ownerId: 'cs-fencing-owner',
    monotonicNowMs: clock.monotonicNowMs,
    setTimer: clock.setTimer,
    clearTimer: clock.clearTimer,
    options: {
      ownerLeaseTtlMs: 3_000,
      ownerLeaseRenewIntervalMs: 1_000,
      ownerLeaseRenewTimeoutMs: 500,
      ownerLeaseFencingMarginMs: 500
    }
  });
  await runtime.start('host-cs-fencing');
  runtime.confirmOwnerPublication(runtime.currentOwnerToken);

  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9200',
    peerWeight: 100,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const adapter = {
    createRouterSocket() {
      return fakeRouter;
    }
  };
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-fence', weight: 80 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new ZLinkInMemoryLocationStore() }
  });
  const sockets = new ZLinkChannelSocketRegistry(registration, adapter, {});
  const discovery = new framework.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    runtime,
    makeStores(hangingStore),
    { pollingIntervalMs: 60_000 }
  );

  try {
    await discovery.start();
    assert.ok(fakeRouter.peerWeight > 0);
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), true);

    // Hang renewOwnerLease and advance past fencing deadline.
    hangRenew = true;
    clock.advance(1_000);
    clock.advance(2_000);
    assert.equal(fakeRouter.peerWeight, 0, 'fencing must immediately set router.peerWeight to 0');
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), false);

    // Updating serving weight while fenced must NOT re-advertise nonzero weight until lease recovers.
    sockets.setClientServerServerWeight('orders', 60);
    assert.equal(fakeRouter.peerWeight, 0);
    assert.equal(sockets.clientServerServerWeight('orders'), 60);

    // Recover lease: router.peerWeight restores from the updated serving weight.
    hangRenew = false;
    releaseRenew();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.ok(fakeRouter.peerWeight > 0);
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), true);
  } finally {
    await discovery.stop();
    await sockets.dispose();
    await runtime.stop();
  }
});

test('Fenced Server dispatcher returns Rejected error reply for requests and drops one-way sends with one dispatch error', async () => {
  let requestHandlerCalls = 0;
  let sendHandlerCalls = 0;
  const reportedErrors = [];
  const dispatchErrors = new ZLinkDispatchErrorReporter();
  const originalReport = dispatchErrors.report.bind(dispatchErrors);
  dispatchErrors.report = (failure) => {
    reportedErrors.push(failure);
    return originalReport(failure);
  };
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors,
    isAcceptingWork: () => false,
    handlers: new Map([
      [
        'CreateOrder',
        {
          handler: {
            handle() {
              requestHandlerCalls += 1;
              return { ok: true };
            }
          }
        }
      ]
    ]),
    sendHandlers: new Map([
      [
        'AuditOrder',
        {
          handler: {
            handle() {
              sendHandlerCalls += 1;
            }
          }
        }
      ]
    ])
  });

  const submittedReplies = [];
  const router = {
    reply() {
      const buffered = [];
      return {
        message(part) {
          buffered.push(part);
          return this;
        },
        submit() {
          submittedReplies.push(buffered);
          return true;
        }
      };
    }
  };

  const requestParts = encodeChannelEnvelopeParts(
    1, // Request
    'orders',
    'CreateOrder',
    { id: 1 },
    undefined,
    undefined,
    undefined,
    'corr-fenced-1',
    false,
    undefined,
    'record'
  );
  const sendParts = encodeChannelEnvelopeParts(
    3, // Command
    'orders',
    'AuditOrder',
    { id: 2 },
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    'record'
  );

  try {
    await dispatcher.dispatch(
      { parts: requestParts, routingId: 'client-1', replyToken: 'tok-1' },
      router
    );
    await dispatcher.dispatch(
      { parts: sendParts, routingId: 'client-1', replyToken: null },
      router
    );
  } finally {
    closeMessages(requestParts);
    closeMessages(sendParts);
  }

  assert.equal(requestHandlerCalls, 0);
  assert.equal(sendHandlerCalls, 0);
  assert.equal(submittedReplies.length, 1);
  try {
    assert.throws(
      () => decodeChannelReply(submittedReplies[0], undefined, undefined, undefined, true),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.Rejected &&
        error.origin === 'framework'
    );
  } finally {
    closeMessages(submittedReplies[0]);
  }
  const sendDrops = reportedErrors.filter((entry) => entry.action === 'drop');
  assert.equal(sendDrops.length, 1);
});

test('ClientServer discovery follows announced owner admission when live ownerAdmissionOpen disagrees during start', async () => {
  const clock = createManualClock();
  const store = new framework.ZLinkInMemoryLocationRepository(
    () => new Date(clock.monotonicNowMs()),
    clock.monotonicNowMs
  );
  const runtime = new framework.ZLinkLocationRuntime({
    stores: makeStores(store),
    ownerId: 'cs-announced-owner',
    monotonicNowMs: clock.monotonicNowMs,
    setTimer: clock.setTimer,
    clearTimer: clock.clearTimer,
    options: {
      ownerLeaseTtlMs: 3_000,
      ownerLeaseRenewIntervalMs: 1_000,
      ownerLeaseRenewTimeoutMs: 500,
      ownerLeaseFencingMarginMs: 500
    }
  });
  await runtime.start('host-cs-announced');

  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9201',
    peerWeight: 100,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-announced', weight: 80 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new ZLinkInMemoryLocationStore() }
  });
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createRouterSocket: () => fakeRouter },
    {}
  );
  const discovery = new framework.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    runtime,
    makeStores(store),
    { pollingIntervalMs: 60_000 }
  );

  try {
    // Initial sync must fence when announcedOwnerAdmissionOpen is still false.
    assert.equal(runtime.announcedOwnerAdmissionOpen, false);
    await discovery.start();
    assert.equal(fakeRouter.peerWeight, 0);
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), false);
    await discovery.stop();

    runtime.confirmOwnerPublication(runtime.currentOwnerToken);
    assert.equal(runtime.announcedOwnerAdmissionOpen, true);
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), false);

    const origDescriptor = Object.getOwnPropertyDescriptor(
      Object.getPrototypeOf(runtime),
      'ownerAdmissionOpen'
    );
    const origUpdate = store.updateClientServer.bind(store);
    let diverged = false;
    store.updateClientServer = async (...args) => {
      const result = await origUpdate(...args);
      if (!diverged) {
        diverged = true;
        Object.defineProperty(runtime, 'ownerAdmissionOpen', {
          configurable: true,
          get: () => false
        });
      }
      return result;
    };

    await discovery.start();
    assert.ok(
      fakeRouter.peerWeight > 0,
      'start must follow announced owner admission even when live getter disagrees'
    );
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), true);

    // Restore the live getter to simulate a renewal completing while announced state stayed open.
    delete runtime.ownerAdmissionOpen;
    assert.equal(origDescriptor.get.call(runtime), true);
    assert.equal(await runtime.renewOwnerLeaseOnce(), true);

    assert.ok(
      fakeRouter.peerWeight > 0,
      'server must not remain fenced when admission stayed open'
    );
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), true);
  } finally {
    delete runtime.ownerAdmissionOpen;
    await discovery.stop();
    await sockets.dispose();
    await runtime.stop();
  }
});

test('ClientServer discovery does not evaluate the deadline clock ahead of the owner admission notice on start', async () => {
  const clock = createManualClock();
  const store = new framework.ZLinkInMemoryLocationRepository(
    () => new Date(clock.monotonicNowMs()),
    clock.monotonicNowMs
  );
  let hangRenew = false;
  let releaseRenew;
  const origRenew = store.renewOwnerLease.bind(store);
  store.renewOwnerLease = (...args) => {
    if (hangRenew) {
      return new Promise((resolve) => {
        releaseRenew = () => resolve(origRenew(...args));
      });
    }
    return origRenew(...args);
  };

  // Use a long real-time renewal timeout so a stalled wall clock never expires the hung renewal
  // before the test explicitly releases it.
  const renewIntervalMs = 1_000;
  const renewTimeoutMs = 30_000;
  const fencingMarginMs = 2_000;
  const leaseTtlMs = 65_000;
  const isolationTimeoutMs = 200_000;
  const stallLimitMs = renewIntervalMs + renewTimeoutMs;
  const runtime = new framework.ZLinkLocationRuntime({
    stores: makeStores(store),
    ownerId: 'cs-late-check-owner',
    monotonicNowMs: clock.monotonicNowMs,
    setTimer: clock.setTimer,
    clearTimer: clock.clearTimer,
    options: {
      ownerLeaseTtlMs: leaseTtlMs,
      ownerLeaseRenewIntervalMs: renewIntervalMs,
      ownerLeaseRenewTimeoutMs: renewTimeoutMs,
      ownerLeaseFencingMarginMs: fencingMarginMs,
      ownerIsolationTimeoutMs: isolationTimeoutMs
    }
  });
  await runtime.start('host-cs-late-check');
  runtime.confirmOwnerPublication(runtime.currentOwnerToken);

  hangRenew = true;
  clock.advance(renewIntervalMs);
  assert.equal(
    typeof releaseRenew,
    'function',
    'heartbeat should have started hanging renewOwnerLease'
  );

  const origUpdate = store.updateClientServer.bind(store);
  let jumped = false;
  store.updateClientServer = async (...args) => {
    const result = await origUpdate(...args);
    if (!jumped) {
      jumped = true;
      clock.jumpWithoutTimers(stallLimitMs + 100);
    }
    return result;
  };

  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9202',
    peerWeight: 100,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-late-check', weight: 80 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new ZLinkInMemoryLocationStore() }
  });
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createRouterSocket: () => fakeRouter },
    {}
  );
  const discovery = new framework.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    runtime,
    makeStores(store),
    { pollingIntervalMs: 60_000 }
  );

  const transitions = [];
  let resolveRecovered;
  const recovered = new Promise((resolve) => {
    resolveRecovered = resolve;
  });
  let unsubscribe;

  try {
    await discovery.start();
    assert.ok(
      fakeRouter.peerWeight > 0,
      'start must wait for the closing announcement instead of reading the clock'
    );
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), true);

    unsubscribe = runtime.onOwnerAdmissionChanged((open) => {
      transitions.push(open);
      if (open) resolveRecovered();
    });

    clock.advance(0);
    assert.deepEqual(transitions, [false]);
    assert.equal(fakeRouter.peerWeight, 0, 'deadline timer announcement must fence the server');
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), false);

    hangRenew = false;
    releaseRenew();
    await recovered;
    assert.deepEqual(transitions, [false, true]);
    assert.ok(fakeRouter.peerWeight > 0, 'recovered renewal must restore serving weight');
    assert.equal(sockets.isClientServerServerAcceptingWork('orders'), true);
  } finally {
    unsubscribe?.();
    hangRenew = false;
    releaseRenew?.();
    await discovery.stop();
    await sockets.dispose();
    await runtime.stop();
  }
});
