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
  const baseStore = new framework.ZLinkInMemoryLocationStore();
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
    assert.equal(typeof releaseRenew, 'function', 'heartbeat should have started hanging renewOwnerLease');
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
  const baseStore = new framework.ZLinkInMemoryLocationStore();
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
    locations: { useInMemoryStores: true }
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
