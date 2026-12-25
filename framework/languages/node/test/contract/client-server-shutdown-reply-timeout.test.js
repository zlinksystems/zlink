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

test('A ClientServer ROUTER never waits for room to send, before or during shutdown', async () => {
  const { router, writes } = createFakeRouter(1000);
  const manager = new ZLinkChannelRuntimeManager(
    createServerOnlyRegistration('work'),
    createFakeAdapter(router),
    {}
  );

  assert.equal(manager.clientServerServerSocket('work'), router);
  assert.equal(router.sendTimeout, 0);

  await manager.dispose();
  assert.deepEqual(writes, [0]);
});

test('ClientServer server shutdown completes within deadline when disconnected client leaves 12 held requests', async () => {
  const REQUEST_COUNT = 12;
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
    fs.writeSync(2, '[shutdown-reply-test] client closed, replying\n');

    const startedAt = performance.now();
    let failedCount = 0;
    for (const received of held) {
      try {
        const ok = submitRawReply(rawRouter, received, 'late-reply');
        if (!ok) failedCount += 1;
      } catch {
        failedCount += 1;
      }
    }
    const elapsedMs = performance.now() - startedAt;
    fs.writeSync(
      2,
      `[shutdown-reply-test] completed elapsedMs=${Math.round(elapsedMs)} failedReplies=${failedCount}/${REQUEST_COUNT} finalSendTimeout=${rawRouter.options.sendTimeout}\n`
    );

    assert.ok(
      elapsedMs < MAX_EXPECTED_MS,
      `Expected drain replies within ${MAX_EXPECTED_MS}ms (requests=${REQUEST_COUNT}), got ${Math.round(elapsedMs)}ms`
    );
  } finally {
    for (const received of held) received.close();
    await registry.dispose().catch(() => {});
    context.close();
  }
});
