const assert = require('node:assert/strict');
const asyncHooks = require('node:async_hooks');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  OperationRegistry
} = require('../../packages/framework/dist/runtime/foundation/operation-registry');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const {
  encodeChannelReplyParts,
  decodeChannelHeader
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');

async function waitUntil(predicate, timeoutMs = 4_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('Timed out waiting for condition.');
}

function measurePromises(fn) {
  let promiseCount = 0;
  const hook = asyncHooks.createHook({
    init(_asyncId, type) {
      if (type === 'PROMISE') promiseCount += 1;
    }
  });
  hook.enable();
  try {
    const result = fn();
    return { result, promiseCount };
  } finally {
    hook.disable();
  }
}

test('Immediate Ok ClientServer request registers 0 OperationRegistry entries, 0 timers, and minimal Promises across 100 calls', async (t) => {
  const srvReg = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-hot-1', weight: 100 },
        requestHandlers: [
          {
            packetName: 'Ping',
            handler: {
              handle(payload) {
                return { pong: payload.n };
              }
            }
          }
        ]
      }
    }
  });
  const srvHost = new internal.ZLinkFrameworkRuntimeHost({ registration: srvReg });
  await srvHost.start();
  const ep = srvHost.channelRuntime.clientServerServerSocket('orders').lastEndpoint;

  const cliReg = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [ep] }
      }
    }
  });
  const cliHost = new internal.ZLinkFrameworkRuntimeHost({ registration: cliReg });
  await cliHost.start();
  const client = new internal.DefaultZLinkRouteClient(
    cliReg,
    cliHost.routeTransport,
    undefined,
    cliHost.channelTransport
  );

  class Ping {
    constructor(n) {
      this.n = n;
    }
  }

  try {
    await waitUntil(() => cliHost.clientServerRuntime.snapshot('orders').isReady === true);

    // Warm up caches (prepared channel request, header prefix cache, JIT).
    const warmup = await client.requestToChannel('orders', new Ping(0)).timeout(3_000).submit();
    assert.deepEqual(warmup, { pong: 0 });

    const registerSpy = t.mock.method(OperationRegistry.prototype, 'register');
    const setTimeoutSpy = t.mock.method(globalThis, 'setTimeout');

    const COUNT = 100;
    let totalSubmitPromises = 0;
    let firstAdmitted;
    let sameAdmittedSingleton = true;
    for (let i = 1; i <= COUNT; i += 1) {
      const { result: req, promiseCount } = measurePromises(() =>
        client.requestToChannel('orders', new Ping(i)).timeout(3_000).submit()
      );
      totalSubmitPromises += promiseCount;
      const admitted = req.admitted;
      if (firstAdmitted === undefined) firstAdmitted = admitted;
      else if (admitted !== firstAdmitted) sameAdmittedSingleton = false;
      const reply = await req;
      assert.deepEqual(reply, { pong: i });
    }

    const regCalls = registerSpy.mock.callCount();
    const timerCalls = setTimeoutSpy.mock.callCount();
    console.log(
      `COST_MEASURE request_ok count=${COUNT} register=${regCalls} setTimeout=${timerCalls} submitPromisesPerCall=${(totalSubmitPromises / COUNT).toFixed(2)} sameAdmitted=${sameAdmittedSingleton}`
    );

    assert.equal(regCalls, 0, 'immediate Ok ClientServer request must not register in OperationRegistry');
    assert.equal(timerCalls, 0, 'immediate Ok ClientServer request must not allocate setTimeout timers');
    assert.equal(sameAdmittedSingleton, true, 'immediate Ok request.admitted must reuse resolved singleton');
    assert.equal(
      totalSubmitPromises / COUNT,
      4,
      `expected exactly 4 Promises per immediate Ok request (3 binding + 1 Framework decode), got ${totalSubmitPromises / COUNT}`
    );
  } finally {
    await cliHost.stop();
    await srvHost.stop();
  }
});

test('Immediate Ok ClientServer send returns singleton resolved Promise synchronously with 0 microtasks and 0 Framework Promises', async (t) => {
  let receivedCount = 0;
  const srvReg = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-hot-send', weight: 100 },
        sendHandlers: [
          {
            packetName: 'Notice',
            handler: {
              handle() {
                receivedCount += 1;
              }
            }
          }
        ]
      }
    }
  });
  const srvHost = new internal.ZLinkFrameworkRuntimeHost({ registration: srvReg });
  await srvHost.start();
  const ep = srvHost.channelRuntime.clientServerServerSocket('orders').lastEndpoint;

  const cliReg = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [ep] }
      }
    }
  });
  const cliHost = new internal.ZLinkFrameworkRuntimeHost({ registration: cliReg });
  await cliHost.start();
  const client = new internal.DefaultZLinkRouteClient(
    cliReg,
    cliHost.routeTransport,
    undefined,
    cliHost.channelTransport
  );

  class Notice {
    constructor(n) {
      this.n = n;
    }
  }

  try {
    await waitUntil(() => cliHost.clientServerRuntime.snapshot('orders').isReady === true);

    await client.sendToChannel('orders', new Notice(0)).submit();
    await waitUntil(() => receivedCount >= 1);

    const registerSpy = t.mock.method(OperationRegistry.prototype, 'register');
    const setTimeoutSpy = t.mock.method(globalThis, 'setTimeout');

    const COUNT = 100;
    let totalSubmitPromises = 0;
    let firstPromise;
    let allSameSingleton = true;
    for (let i = 1; i <= COUNT; i += 1) {
      const { result: p, promiseCount } = measurePromises(() =>
        client.sendToChannel('orders', new Notice(i)).submit()
      );
      totalSubmitPromises += promiseCount;
      if (firstPromise === undefined) firstPromise = p;
      else if (p !== firstPromise) allSameSingleton = false;
      await p;
    }
    const regCalls = registerSpy.mock.callCount();
    const timerCalls = setTimeoutSpy.mock.callCount();
    await waitUntil(() => receivedCount >= COUNT + 1);
    console.log(
      `COST_MEASURE send_ok count=${COUNT} register=${regCalls} setTimeout=${timerCalls} submitPromisesPerCall=${(totalSubmitPromises / COUNT).toFixed(2)} singletonPromise=${allSameSingleton}`
    );

    assert.equal(regCalls, 0);
    assert.equal(timerCalls, 0);
    assert.equal(allSameSingleton, true, 'immediate Ok send must return the singleton resolved Promise');
    assert.equal(totalSubmitPromises, 0, 'immediate Ok send must create 0 Promises synchronously');
  } finally {
    await cliHost.stop();
    await srvHost.stop();
  }
});

test('BACKPRESSURED ClientServer request registers 1 entry at original deadline and closes late reply once', async (t) => {
  let now = 1_000;
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });

  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://10.0.0.1:9401'] },
        requestTimeoutMs: 50
      }
    }
  });
  let resolveAdmitted;
  let resolveReply;
  let capturedPayload;
  const dealer = {
    nativeInstance: {},
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setChannelName() {},
    setRoutingId() {},
    connect() {},
    disconnect() {},
    submitRequest(payload) {
      capturedPayload = payload;
      return {
        result: zlink.SubmitResult.Backpressured,
        admitted: new Promise((resolve) => {
          resolveAdmitted = resolve;
        }),
        reply: new Promise((resolve) => {
          resolveReply = resolve;
        })
      };
    },
    request(payload) {
      capturedPayload = payload;
      return new Promise(() => {});
    },
    async dispose() {}
  };
  const runtime = new RequestRuntime();
  const manager = new internal.ZLinkChannelRuntimeManager(
    registration,
    { createDealerSocket: () => dealer },
    { nativeInstance: {}, shutdown() {}, async dispose() {} },
    undefined,
    {
      requests: runtime,
      monitoringAdapter: {
        openSocketMonitor: () => ({ onEvent() {}, drain: () => 0, async dispose() {} })
      }
    }
  );
  const registerSpy = t.mock.method(OperationRegistry.prototype, 'register');

  try {
    let admittedCalls = 0;
    const result = manager.request(
      'orders',
      'Ping',
      { n: 1 },
      50,
      undefined,
      undefined,
      () => {
        admittedCalls += 1;
      }
    );
    assert.equal(Array.isArray(capturedPayload), false, 'payload must be a single Message without 1-element array');
    assert.equal(registerSpy.mock.callCount(), 1, 'BACKPRESSURED request must register exactly 1 entry');
    assert.equal(runtime.registry.size, 1);

    let terminalCount = 0;
    let terminalError;
    const done = result.pending.then(
      () => {
        terminalCount += 1;
      },
      (err) => {
        terminalCount += 1;
        terminalError = err;
      }
    );

    // Late admission 10ms before original deadline must NOT extend the deadline.
    now += 40;
    t.mock.timers.tick(40);
    resolveAdmitted();
    await Promise.resolve();
    await Promise.resolve();
    assert.equal(admittedCalls, 1);
    assert.equal(terminalCount, 0);

    // Original deadline expires at t = 50ms.
    now += 10;
    t.mock.timers.tick(10);
    await done;
    assert.equal(terminalCount, 1);
    assert.equal(terminalError.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    assert.equal(runtime.registry.size, 0);

    // Late reply arrives after deadline -> native Message is closed exactly once, no second terminal.
    assert.equal(Buffer.isBuffer(capturedPayload), true, 'outbound record must be written into Buffer');
    const reqMsg = zlink.Message.from(capturedPayload);
    let header;
    try {
      header = decodeChannelHeader([reqMsg], false, true);
    } finally {
      reqMsg.close();
    }
    const rawReplyParts = encodeChannelReplyParts(header, { pong: 1 }, undefined, 'record');
    const nativeReply = zlink.Message.from(rawReplyParts[0]);
    let closeCalls = 0;
    const origClose = nativeReply.close.bind(nativeReply);
    nativeReply.close = () => {
      closeCalls += 1;
      return origClose();
    };
    resolveReply([nativeReply]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(closeCalls, 1, 'late reply native Message must be closed exactly once');
    assert.equal(terminalCount, 1, 'no second terminal may be delivered');
  } finally {
    await manager.dispose();
  }
});

test('AbortSignal on immediate Ok ClientServer request avoids OperationRegistry and closes late reply once', async (t) => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://10.0.0.1:9401'] },
        requestTimeoutMs: 3_000
      }
    }
  });
  let resolveReply;
  let capturedPayload;
  const dealer = {
    nativeInstance: {},
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setChannelName() {},
    setRoutingId() {},
    connect() {},
    disconnect() {},
    submitRequest(payload) {
      capturedPayload = payload;
      return {
        result: zlink.SubmitResult.Ok,
        admitted: Promise.resolve(),
        reply: new Promise((resolve) => {
          resolveReply = resolve;
        })
      };
    },
    request(payload) {
      capturedPayload = payload;
      return new Promise(() => {});
    },
    async dispose() {}
  };
  const runtime = new RequestRuntime();
  const manager = new internal.ZLinkChannelRuntimeManager(
    registration,
    { createDealerSocket: () => dealer },
    { nativeInstance: {}, shutdown() {}, async dispose() {} },
    undefined,
    {
      requests: runtime,
      monitoringAdapter: {
        openSocketMonitor: () => ({ onEvent() {}, drain: () => 0, async dispose() {} })
      }
    }
  );
  const registerSpy = t.mock.method(OperationRegistry.prototype, 'register');
  const setTimeoutSpy = t.mock.method(globalThis, 'setTimeout');

  try {
    const controller = new AbortController();
    const customReason = new Error('caller-cancelled');
    const result = manager.request('orders', 'Ping', { n: 7 }, 3_000, controller.signal);
    assert.equal(registerSpy.mock.callCount(), 0, 'immediate Ok with AbortSignal must not register in OperationRegistry');
    assert.equal(setTimeoutSpy.mock.callCount(), 0, 'immediate Ok with AbortSignal must not allocate setTimeout');
    assert.equal(result.immediatelyAdmitted, true);

    controller.abort(customReason);
    await assert.rejects(() => result.pending, (err) => err === customReason);

    // Late reply arrives after caller abort -> native Message must still be closed exactly once!
    assert.equal(Buffer.isBuffer(capturedPayload), true, 'outbound record must be written into Buffer');
    const reqMsg = zlink.Message.from(capturedPayload);
    let header;
    try {
      header = decodeChannelHeader([reqMsg], false, true);
    } finally {
      reqMsg.close();
    }
    const rawReplyParts = encodeChannelReplyParts(header, { pong: 7 }, undefined, 'record');
    const nativeReply = zlink.Message.from(rawReplyParts[0]);
    let closeCalls = 0;
    const origClose = nativeReply.close.bind(nativeReply);
    nativeReply.close = () => {
      closeCalls += 1;
      return origClose();
    };
    resolveReply([nativeReply]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(closeCalls, 1, 'late reply native Message after caller abort must be closed exactly once');
  } finally {
    await manager.dispose();
  }
});
