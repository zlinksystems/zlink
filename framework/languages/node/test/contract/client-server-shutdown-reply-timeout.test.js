'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  ZLinkChannelRuntimeManager
} = require('../../packages/framework/dist/runtime/channels/channel-runtime-manager');
const {
  wrapSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
const { ownCompletions } = require('./helpers/completion-poller');

function createFakeRouter(initialSendTimeout) {
  const writes = [];
  const router = {
    channelName: undefined,
    maxMessageSize: 0,
    peerWeight: 100,
    receiveHighWaterMark: 0,
    receiveTimeoutMs: 0,
    sendHighWaterMark: 0,
    _sendTimeout: initialSendTimeout,
    get sendTimeout() {
      return this._sendTimeout;
    },
    set sendTimeout(value) {
      this._sendTimeout = value;
      writes.push(value);
    },
    setChannelName(name) {
      this.channelName = name;
    },
    setProbe() {},
    setReceiveFlowState() {},
    setRoutingId() {},
    bind() {},
    connect() {},
    recv() {
      return undefined;
    },
    send() {
      return Promise.resolve();
    },
    request() {
      return Promise.resolve([]);
    },
    sendToSpot() {
      return Promise.resolve();
    },
    requestToSpot() {
      return Promise.resolve([]);
    },
    disconnectPeer() {},
    reply() {
      return {
        append() {
          return this;
        },
        submit() {
          return true;
        }
      };
    },
    dispose() {
      return Promise.resolve();
    }
  };
  return { router, writes };
}

function createFakeAdapter(router) {
  return {
    createDealerSocket() {
      throw new Error('Unexpected createDealerSocket');
    },
    createRouterSocket() {
      return router;
    },
    createPublisherSocket() {
      throw new Error('Unexpected createPublisherSocket');
    },
    createSubscriberSocket() {
      throw new Error('Unexpected createSubscriberSocket');
    },
    createReadablePoller() {
      return {
        wait() {
          return false;
        },
        waitForReadable() {
          return Promise.resolve(false);
        },
        wake() {}
      };
    }
  };
}

function createServerOnlyRegistration(channelName = 'work') {
  return framework.createFrameworkRegistration({
    channels: {
      [channelName]: {
        server: {
          bind: 'tcp://127.0.0.1:0'
        },
        requestHandlers: [{ packetName: 'Noop', handler: { handle: () => ({}) } }]
      }
    }
  });
}

async function receiveRaw(router, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const received = new zlink.Received();
    if (router.recv(received, zlink.RecvFlags.DontWait)) return received;
    await new Promise((resolve) => setImmediate(resolve));
  }
  throw new Error(`Timed out waiting for ROUTER request after ${timeoutMs}ms`);
}

function submitRawReply(router, received, payload) {
  const msg = zlink.Message.from(Buffer.from(payload));
  return router.reply(received.routingId, received.replyToken).message(msg).submit();
}

test('ClientServer reply drain lowers sendTimeout monotonically and disables wait on 0/close', async () => {
  const { router, writes } = createFakeRouter(1000);
  const registration = createServerOnlyRegistration('work');
  const registry = new ZLinkChannelSocketRegistry(registration, createFakeAdapter(router), {});

  assert.equal(registry.channelRouter('work'), router);
  assert.equal(router.sendTimeout, 1000);

  // Drain lowers current 1000 -> 250.
  registry.beginClientServerReplyDrain(250);
  assert.equal(router.sendTimeout, 250);

  // Higher remaining deadline must NOT raise current 250 -> 500.
  registry.beginClientServerReplyDrain(500);
  assert.equal(router.sendTimeout, 250);

  // Lower remaining deadline lowers 250 -> 120.
  registry.beginClientServerReplyDrain(120);
  assert.equal(router.sendTimeout, 120);

  // Negative/infinite (-1) is lowered to remaining deadline.
  router.sendTimeout = -1;
  registry.beginClientServerReplyDrain(80);
  assert.equal(router.sendTimeout, 80);

  // Non-finite or non-positive remaining sets 0.
  registry.beginClientServerReplyDrain(Number.NaN);
  assert.equal(router.sendTimeout, 0);

  // Explicit disable sets 0.
  router.sendTimeout = 1000;
  registry.disableClientServerReplyWait();
  assert.equal(router.sendTimeout, 0);

  // Already 0 stays 0.
  registry.beginClientServerReplyDrain(100);
  assert.equal(router.sendTimeout, 0);

  // refreshClientServerReplyDrain keeps it at 0 once disabled.
  registry.refreshClientServerReplyDrain();
  assert.equal(router.sendTimeout, 0);

  assert.ok(writes.length >= 6);
  await registry.dispose();
});

test('ZLinkChannelRuntimeManager.dispose disables ClientServer reply wait (queue-closed/close path)', async () => {
  const { router } = createFakeRouter(1000);
  const registration = createServerOnlyRegistration('work');
  const manager = new ZLinkChannelRuntimeManager(registration, createFakeAdapter(router), {});

  assert.equal(manager.clientServerServerSocket('work'), router);
  assert.equal(router.sendTimeout, 1000);

  await manager.dispose();
  assert.equal(router.sendTimeout, 0);
});

test('ClientServer ROUTER draining with positive sendTimeout still delivers live client reply', async () => {
  const context = zlink.createContext();
  const rawRouter = zlink.createRouterSocket(context);
  const wrappedRouter = wrapSocket(rawRouter);
  const dealer = zlink.createDealerSocket(context);
  const wrappedDealer = wrapSocket(dealer);
  const completionPoller = ownCompletions(context, dealer);
  const registration = createServerOnlyRegistration('work');
  const registry = new ZLinkChannelSocketRegistry(
    registration,
    createFakeAdapter(wrappedRouter),
    {}
  );

  try {
    rawRouter.bind('tcp://127.0.0.1:0');
    const endpoint = rawRouter.options.lastEndpoint;
    dealer.connect(endpoint);
    assert.equal(registry.channelRouter('work'), wrappedRouter);
    assert.equal(rawRouter.options.sendTimeout, 1000);

    const reqMsg = zlink.Message.from(Buffer.from('live-req'));
    const replyPromise = wrappedDealer.request(reqMsg, 2000);

    const received = await receiveRaw(rawRouter);
    try {
      // Enter drain with a positive remaining deadline (500ms).
      registry.beginClientServerReplyDrain(500);
      assert.ok(rawRouter.options.sendTimeout > 0 && rawRouter.options.sendTimeout <= 500);
      assert.notEqual(submitRawReply(rawRouter, received, 'live-ok'), false);
    } finally {
      received.close();
    }

    const parts = await replyPromise;
    try {
      assert.equal(Buffer.from(parts[0].data()).toString(), 'live-ok');
    } finally {
      for (const p of parts) p.close();
    }
  } finally {
    await registry.dispose().catch(() => {});
    completionPoller.close();
    dealer.close();
    context.close();
  }
});

test('ClientServer server shutdown completes within deadline when disconnected client leaves 12 held requests', async () => {
  const REQUEST_COUNT = 12;
  const DRAIN_DEADLINE_MS = 200;
  const MAX_EXPECTED_MS = 2200;

  const context = zlink.createContext();
  const rawRouter = zlink.createRouterSocket(context);
  const wrappedRouter = wrapSocket(rawRouter);
  const clientContext = zlink.createContext();
  const dealer = zlink.createDealerSocket(clientContext);
  const wrappedDealer = wrapSocket(dealer);
  let completionPoller = ownCompletions(clientContext, dealer);
  const registration = createServerOnlyRegistration('work');
  const registry = new ZLinkChannelSocketRegistry(
    registration,
    createFakeAdapter(wrappedRouter),
    {}
  );

  const held = [];
  const pendingRequests = [];
  try {
    rawRouter.bind('tcp://127.0.0.1:0');
    const endpoint = rawRouter.options.lastEndpoint;
    dealer.connect(endpoint);
    assert.equal(registry.channelRouter('work'), wrappedRouter);
    fs.writeSync(
      2,
      `[shutdown-reply-test] initial sendTimeout=${rawRouter.options.sendTimeout} endpoint=${endpoint}\n`
    );

    // Send 12 requests and hold them on the server ROUTER before closing client.
    for (let i = 0; i < REQUEST_COUNT; i += 1) {
      const reqMsg = zlink.Message.from(Buffer.from(`req-${i}`));
      pendingRequests.push(
        wrappedDealer.request(reqMsg, 5000).then(
          (parts) => {
            for (const p of parts) p.close();
          },
          () => undefined
        )
      );
    }
    for (let i = 0; i < REQUEST_COUNT; i += 1) {
      held.push(await receiveRaw(rawRouter));
    }
    fs.writeSync(2, `[shutdown-reply-test] held=${held.length}/${REQUEST_COUNT}\n`);

    // Source-first close before server drain begins.
    completionPoller.close();
    completionPoller = undefined;
    dealer.close();
    clientContext.close();
    await new Promise((resolve) => setTimeout(resolve, 100));
    fs.writeSync(2, '[shutdown-reply-test] client closed, starting drain\n');

    const startedAt = performance.now();
    if (typeof registry.beginClientServerReplyDrain === 'function') {
      registry.beginClientServerReplyDrain(DRAIN_DEADLINE_MS);
    }
    fs.writeSync(
      2,
      `[shutdown-reply-test] drain sendTimeout=${rawRouter.options.sendTimeout}\n`
    );

    let failedCount = 0;
    for (const received of held) {
      if (typeof registry.refreshClientServerReplyDrain === 'function') {
        registry.refreshClientServerReplyDrain();
      }
      try {
        const ok = submitRawReply(rawRouter, received, 'late-reply');
        if (!ok) failedCount += 1;
      } catch {
        failedCount += 1;
      }
    }
    if (typeof registry.disableClientServerReplyWait === 'function') {
      registry.disableClientServerReplyWait();
    }
    const elapsedMs = performance.now() - startedAt;
    fs.writeSync(
      2,
      `[shutdown-reply-test] completed elapsedMs=${Math.round(elapsedMs)} failedReplies=${failedCount}/${REQUEST_COUNT} finalSendTimeout=${rawRouter.options.sendTimeout}\n`
    );

    assert.ok(
      elapsedMs < MAX_EXPECTED_MS,
      `Expected drain replies within ${MAX_EXPECTED_MS}ms (deadline=${DRAIN_DEADLINE_MS}ms, requests=${REQUEST_COUNT}), got ${Math.round(elapsedMs)}ms`
    );
  } finally {
    for (const received of held) received.close();
    await registry.dispose().catch(() => {});
    context.close();
  }
});
