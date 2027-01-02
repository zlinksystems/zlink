'use strict';
const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');

const assert = require('node:assert/strict');
const test = require('node:test');

const { logs, SeverityNumber } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const zlink = require('@zlink-systems/zlink');
const { ConnectionAttemptState } = zlink;
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  ZLinkChannelReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  ZLinkClientServerLocationRuntime
} = require('../../packages/framework/dist/runtime/channels/client-server-location-runtime');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const {
  ZLinkSocketNativeEventType
} = require('../../packages/framework/dist/runtime/diagnostics/internal-event-contracts');
const {
  encodeChannelEnvelopeParts,
  encodeChannelReplyParts,
  closeMessages
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  wrapMonitorSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-monitor-backend-adapter');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ZLinkRuntimeMessageFlowOutcome
} = require('../../packages/framework/dist/contracts/Dispatch/ZLinkDispatchOptions');
const { isAbortError } = require('../../packages/framework/dist/runtime/abort');
const {
  endpointConnections
} = require('../../packages/framework/dist/contracts/Configuration/RuntimeEndpointConnections');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function waitUntil(predicate, describeFailure, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  const detail = describeFailure === undefined ? '' : ` (${describeFailure()})`;
  throw new Error(`Timed out waiting for condition.${detail}`);
}

function createReplyMessages(payload = { ok: true }) {
  const parts = encodeChannelReplyParts(
    {
      channelName: 'orders',
      messageName: 'Ping',
      correlationId: '0123456789abcdef0123456789abcdef'
    },
    payload,
    undefined,
    'record'
  ).map((value) => zlink.Message.from(value));
  const closes = parts.map(() => 0);
  parts.forEach((part, index) => {
    const originalClose = part.close.bind(part);
    part.close = () => {
      closes[index] += 1;
      originalClose();
    };
  });
  return { parts, closes };
}

test('immediate-Ok ClientServer request is counted in pendingRequestCount and decremented on success and failure', async () => {
  const replyOk = deferred();
  const replyErr = deferred();
  const replies = [replyOk.promise, replyErr.promise];

  const dealer = {
    submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
    submitRequest: () => ({
      result: SubmitResult.Ok,
      admitted: Promise.resolve(),
      reply: replies.shift()
    })
  };
  const runtime = new RequestRuntime();
  const outbound = new ZLinkChannelOutboundOperations(
    { clientDealerForOutbound: () => dealer },
    undefined,
    { flowCreationEnabled: () => false, beginOutbound: () => undefined },
    runtime
  );

  try {
    const r1 = outbound.requestResult('orders', 'Ping', { n: 1 }, 5_000);
    assert.equal(r1.immediatelyAdmitted, true);
    assert.equal(runtime.registry.size, 0, 'immediate Ok must not register in OperationRegistry');
    assert.equal(outbound.pendingRequestCount('orders'), 1, 'pendingRequestCount must be 1 while in flight');

    const r2 = outbound.requestResult('orders', 'Ping', { n: 2 }, 5_000);
    assert.equal(outbound.pendingRequestCount('orders'), 2);

    const { parts, closes } = createReplyMessages({ pong: 1 });
    replyOk.resolve(parts);
    assert.deepEqual(await r1.pending, { pong: 1 });
    assert.deepEqual(closes, [1]);
    assert.equal(outbound.pendingRequestCount('orders'), 1);

    replyErr.reject(new ZLinkBackendResultError('request', RequestResult.TimedOut));
    await assert.rejects(() => r2.pending);
    assert.equal(outbound.pendingRequestCount('orders'), 0);
  } finally {
    runtime.close();
  }
});

test('submitRequest uses remaining timeout after encode, skips submit when expired, and consumes abandoned submissions on post-submit throw', async (t) => {
  let now = 1_000;
  t.mock.method(performance, 'now', () => now);

  const submittedTimeouts = [];
  let submitCalls = 0;
  const dealer = {
    submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
    submitRequest(_payload, timeoutMs) {
      submitCalls += 1;
      submittedTimeouts.push(timeoutMs);
      return {
        result: SubmitResult.Ok,
        admitted: Promise.resolve(),
        reply: Promise.resolve(createReplyMessages({ ok: true }).parts)
      };
    }
  };
  const codecs = {
    serializers: new Map([
      [
        'SlowEncode',
        {
          contentType: 'application/json',
          serialize(value) {
            now += value.delayMs;
            return { data: () => Buffer.from(JSON.stringify(value)) };
          },
          deserialize(buf) {
            return JSON.parse(buf.toString('utf8'));
          }
        }
      ]
    ])
  };
  const outbound = new ZLinkChannelOutboundOperations(
    { clientDealerForOutbound: () => dealer },
    codecs,
    { flowCreationEnabled: () => false, beginOutbound: () => undefined }
  );

  // (a) Encode consumes 60ms out of 100ms -> submitRequest receives 40ms.
  await outbound.requestResult('orders', 'SlowEncode', { delayMs: 60 }, 100).pending;
  assert.deepEqual(submittedTimeouts, [40]);

  // (b) Encode consumes 120ms out of 100ms -> deadline expired, submitRequest NOT called.
  submitCalls = 0;
  await assert.rejects(
    () => outbound.requestResult('orders', 'SlowEncode', { delayMs: 120 }, 100).pending,
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(submitCalls, 0);

  // The codec cancels its own request -> submitRequest NOT called.
  const controller = new AbortController();
  const canceling = {
    get delayMs() {
      controller.abort();
      return 0;
    }
  };
  await assert.rejects(
    () => outbound.requestResult('orders', 'SlowEncode', canceling, 100, controller.signal).pending,
    { name: 'AbortError' }
  );
  assert.equal(submitCalls, 0);

  // (c) Post-submit throw in onAdmitted (Ok) and a deadline that passed during submit (Backpressured)
  // must consume submission.admitted and submission.reply without unhandledRejection and close late reply.
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  try {
    const lateOk = createReplyMessages({ late: 1 });
    const okAdmitted = deferred();
    const okReply = deferred();
    const bpAdmitted = deferred();
    const bpReply = deferred();
    const lateBp = createReplyMessages({ late: 2 });

    let mode = 'ok';
    let withdrawals = 0;
    const outbound2 = new ZLinkChannelOutboundOperations(
      {
        clientDealerForOutbound: () => ({
          submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
          submitRequest() {
            if (mode === 'ok') {
              return { result: SubmitResult.Ok, admitted: okAdmitted.promise, reply: okReply.promise };
            }
            // The deadline passes during submitRequest.
            now += 200;
            return {
              result: SubmitResult.Backpressured,
              admitted: bpAdmitted.promise,
              reply: bpReply.promise,
              [Symbol.for('@zlink-systems/zlink:withdraw-request')]: () => (withdrawals += 1) > 0
            };
          }
        })
      },
      undefined,
      { flowCreationEnabled: () => false, beginOutbound: () => undefined }
    );

    mode = 'ok';
    await assert.rejects(
      () =>
        outbound2.requestResult('orders', 'Ping', {}, 100, undefined, undefined, () => {
          throw new Error('onAdmitted boom');
        }).pending,
      /onAdmitted boom/
    );
    okAdmitted.reject(new Error('late admitted error'));
    okReply.resolve(lateOk.parts);

    mode = 'bp';
    await assert.rejects(
      () => outbound2.requestResult('orders', 'Ping', {}, 100).pending,
      (err) =>
        err instanceof framework.ZLinkFrameworkException &&
        err.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
    assert.equal(withdrawals, 1, 'a request that waits for room is withdrawn at its deadline');
    bpAdmitted.reject(new Error('late bp admitted error'));
    bpReply.resolve(lateBp.parts);

    await new Promise((resolve) => setTimeout(resolve, 25));
    assert.deepEqual(unhandled, [], 'abandoned submissions must not emit unhandledRejection');
    assert.deepEqual(lateOk.closes, [1], 'late Ok reply after onAdmitted throw must be closed once');
    assert.deepEqual(lateBp.closes, [1], 'late BP reply after post-submit throw must be closed once');
  } finally {
    process.off('unhandledRejection', onUnhandled);
  }
});

test('cancelled immediate-Ok request records cancelled once at abort, decrements pending once, closes late reply, and uses createAbortError when reason is undefined', async () => {
  const reply1 = deferred();
  const reply2 = deferred();
  const replies = [reply1.promise, reply2.promise];
  const traces = [];
  const outbound = new ZLinkChannelOutboundOperations(
    {
      clientDealerForOutbound: () => ({
        submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
        submitRequest: () => ({
          result: SubmitResult.Ok,
          admitted: Promise.resolve(),
          reply: replies.shift()
        })
      })
    },
    undefined,
    {
      flowCreationEnabled: () => false,
      beginOutbound(outcome, result) {
        return {
          trace() {
            traces.push({ outcome, result });
          }
        };
      }
    }
  );

  // 1. Live abort with custom reason:
  const controller = new AbortController();
  const customReason = new Error('caller-cancelled');
  const req1 = outbound.requestResult('orders', 'Ping', {}, 5_000, controller.signal);
  assert.equal(outbound.pendingRequestCount('orders'), 1);

  controller.abort(customReason);
  await assert.rejects(() => req1.pending, (err) => err === customReason);
  // Immediately after cancellation (before late reply arrives):
  assert.equal(outbound.pendingRequestCount('orders'), 0, 'pendingRequestCount must drop at cancellation');
  const afterCancel = traces.filter((t) => t.outcome === ZLinkRuntimeMessageFlowOutcome.ReplyReceived);
  assert.equal(afterCancel.length, 1, 'cancelled terminal must be recorded at cancellation time');
  assert.equal(afterCancel[0].result, 'cancelled');

  // Late reply arrives -> must ONLY close messages, no second decrement, no succeeded trace!
  const late1 = createReplyMessages({ late: true });
  reply1.resolve(late1.parts);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(late1.closes, [1]);
  assert.equal(outbound.pendingRequestCount('orders'), 0, 'must not decrement twice');
  const afterLate = traces.filter((t) => t.outcome === ZLinkRuntimeMessageFlowOutcome.ReplyReceived);
  assert.equal(afterLate.length, 1, 'late reply must not emit succeeded trace');
  assert.equal(afterLate[0].result, 'cancelled');

  // 2. AbortSignal with reason === undefined -> rejects with createAbortError() (AbortError).
  const listeners = [];
  const fakeSignal = {
    aborted: false,
    reason: undefined,
    throwIfAborted() {
      if (this.aborted) throw this.reason;
    },
    addEventListener(_type, fn) {
      listeners.push(fn);
    },
    removeEventListener() {}
  };
  const req2 = outbound.requestResult('orders', 'Ping', {}, 5_000, fakeSignal);
  fakeSignal.aborted = true;
  for (const fn of listeners) fn();
  await assert.rejects(() => req2.pending, (err) => isAbortError(err));
  const late2 = createReplyMessages({ late: 2 });
  reply2.resolve(late2.parts);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(late2.closes, [1]);
  assert.equal(outbound.pendingRequestCount('orders'), 0);
});

test('sending before start fails InvalidOperation, after dispose fails ShuttingDown without creating DEALER/ROUTER, and disposeCore keeps acceptingWork=false', async () => {
  // (a) Before start and after stop at Host level:
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://127.0.0.1:19999'] },
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-m5' },
        sendHandlers: [{ packetName: 'Note', handler: { handle() {} } }],
        requestHandlers: [{ packetName: 'Ping', handler: { handle: () => ({ ok: true }) } }]
      }
    }
  });
  let hostDealerCreations = 0;
  let hostRouterCreations = 0;
  class Note {}
  class Ping {}
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    host.routeTransport,
    host.spotRouterChannelIdForMesh,
    host.channelTransport,
    host.admission
  );
  // Before start -> InvalidOperation.
  await assert.rejects(
    () => client.sendToChannel('orders', new Note()).submit(),
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assert.rejects(
    () => client.requestToChannel('orders', new Ping()).submit(),
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
  await host.start();
  await host.stop();
  await assert.rejects(
    () => client.sendToChannel('orders', new Note()).submit(),
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );
  await assert.rejects(
    () => client.requestToChannel('orders', new Ping()).submit(),
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );

  // (b) Registry-level: dispose starts -> no new DEALER or ROUTER created, and acceptingWork stays false during dispose!
  const disposeGate = deferred();
  const adapter = {
    createDealerSocket() {
      hostDealerCreations += 1;
      return {
        nativeInstance: {},
        immediate: false,
        lingerMs: 0,
        setChannelName() {},
        setRoutingId() {},
        connect() {},
        disconnect() {},
        submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
        submitRequest: () => ({
          result: SubmitResult.Ok,
          admitted: Promise.resolve(),
          reply: Promise.resolve([])
        }),
        dispose: () => disposeGate.promise
      };
    },
    createRouterSocket() {
      hostRouterCreations += 1;
      return {
        nativeInstance: {},
        lastEndpoint: 'tcp://127.0.0.1:9955',
        peerWeight: 100,
        lingerMs: 0,
        bind() {},
        setChannelName() {},
        setRoutingId() {},
        setReceiveFlowState() {},
        dispose: () => disposeGate.promise
      };
    }
  };
  const sockets = new ZLinkChannelSocketRegistry(registration, adapter, {});
  sockets.clientDealer('orders');
  sockets.channelRouter('orders');
  assert.equal(hostDealerCreations, 1);
  assert.equal(hostRouterCreations, 1);

  sockets.beginClientServerServersDrain();
  sockets.markClientServerServersStopped();
  const disposing = sockets.dispose();
  // Yield one microtask so disposeCore enters and runs up to await Promise.allSettled.
  await Promise.resolve();
  // While sockets are still closing, server MUST NOT appear accepting work!
  assert.equal(
    sockets.isClientServerServerAcceptingWork('orders'),
    false,
    'disposeCore must not reset draining/stopped flags to false while closing'
  );
  disposeGate.resolve();
  await disposing;

  // After dispose, clientDealerForOutbound, clientServerClientChannel, channelRouter must NOT recreate sockets!
  assert.throws(
    () => sockets.clientDealerForOutbound('orders'),
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );
  assert.throws(
    () => sockets.channelRouter('orders'),
    (err) =>
      err instanceof framework.ZLinkFrameworkException &&
      err.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );
  assert.equal(hostDealerCreations, 1, 'no DEALER recreated after dispose');
  assert.equal(hostRouterCreations, 1, 'no ROUTER recreated after dispose');
});

test('router monitor drains once per wakeup batch (not per message) and drains in maintenance drainSocketMonitors', async (t) => {
  // A receive batch also ends after 2 ms; a stopped clock leaves the ten messages in one batch.
  const now = performance.now();
  t.mock.method(performance, 'now', () => now);
  let nativeMonitorRecvCalls = 0;
  const monitor = wrapMonitorSocket({
    close() {},
    recv() {
      nativeMonitorRecvCalls += 1;
      return null;
    }
  });
  let delivered = 0;
  const batchSize = 10;
  let drained = false;
  const controller = new AbortController();
  const poller = {
    wait() {
      return !drained;
    },
    async waitForReadable() {
      controller.abort();
      return false;
    },
    markDrained() {
      drained = true;
    },
    dispose() {}
  };
  const router = {
    recv() {
      if (delivered >= batchSize) return null;
      delivered += 1;
      return {
        parts: [],
        payload: Buffer.from([1, 0, 0, 0, 0]),
        routingId: 'client-m6',
        replyToken: null,
        close() {}
      };
    },
    reply() {
      throw new Error('unexpected');
    }
  };
  const dispatcher = {
    dispatch() {
      return false;
    }
  };
  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    undefined,
    poller,
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({}, () => 1n)),
    undefined,
    undefined,
    undefined,
    undefined,
    () => {
      monitor.drain();
    }
  );
  await loop.run(controller.signal);
  await loop.stop();
  console.log(`M6_MONITOR_NATIVE_RECV_PER_${batchSize}_MSGS=${nativeMonitorRecvCalls}`);
  assert.equal(
    nativeMonitorRecvCalls,
    1,
    `expected 1 native monitor recv per ${batchSize}-message wakeup batch, got ${nativeMonitorRecvCalls}`
  );

  // Also verify drainSocketMonitors drains idle server router monitors.
  let routerMonitorDrains = 0;
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-m6' },
        sendHandlers: [{ packetName: 'Note', handler: { handle() {} } }]
      }
    }
  });
  const registry = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket: () => ({
        nativeInstance: {},
        lastEndpoint: 'tcp://127.0.0.1:9966',
        peerWeight: 100,
        lingerMs: 0,
        bind() {},
        setChannelName() {},
        setRoutingId() {},
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        async dispose() {},
        drain() {
          routerMonitorDrains += 1;
          return 0;
        },
        onEvent() {}
      })
    }
  );
  registry.channelRouter('orders');
  registry.drainSocketMonitors();
  assert.equal(routerMonitorDrains, 1, 'maintenance drainSocketMonitors must drain idle router monitor');
  await registry.dispose();
});

test('failed manual connect rolls back manualEndpoints so later reconciles do not retry it', async () => {
  const connectAttempts = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [] }
      }
    },
    locations: { storeInstance: new ZLinkInMemoryLocationStore() }
  });
  const fakeDealer = {
    nativeInstance: {},
    immediate: false,
    lingerMs: 0,
    setChannelName() {},
    setRoutingId() {},
    connect(endpoint) {
      connectAttempts.push(endpoint);
      if (endpoint === 'tcp://127.0.0.1:19991') {
        throw new Error('bad endpoint');
      }
    },
    disconnect() {},
    submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
    submitRequest: () => ({
      result: SubmitResult.Ok,
      admitted: Promise.resolve(),
      reply: Promise.resolve([])
    }),
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createDealerSocket: () => fakeDealer },
    {}
  );
  const clientConfig = registration.channels.get('orders').client;
  const handle = endpointConnections(clientConfig, clientConfig.manualConnections);
  sockets.startManualClientServerConnections();
  assert.throws(() => handle.connect('tcp://127.0.0.1:19991'), /bad endpoint/);
  assert.deepEqual(connectAttempts, ['tcp://127.0.0.1:19991']);

  // Trigger another reconcile via automatic discovery -> failed manual endpoint must NOT be retried!
  sockets.replaceAutomaticClientServerDescriptors('orders', [
    {
      channelName: 'orders',
      serverRid: 'srv-auto',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      endpoint: 'tcp://127.0.0.1:19992',
      weight: 100,
      state: framework.ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: 'default',
      ownerId: 'owner-1',
      leaseGeneration: 1n,
      updatedAt: new Date()
    }
  ]);
  assert.deepEqual(
    connectAttempts,
    ['tcp://127.0.0.1:19991', 'tcp://127.0.0.1:19992'],
    'failed manual endpoint must not remain in manualEndpoints or be retried'
  );
  await sockets.dispose();
});

test('switching same-process Server local endpoint to manual disconnects old before connecting new, and live add/remove keeps 1 connection with requests succeeding', async () => {
  // (a) Ordering check: disconnect old local endpoint BEFORE connecting manual alias.
  const ops = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:9876', routingId: 'srv-m8-order' },
        client: { manualConnections: [] },
        sendHandlers: [{ packetName: 'Note', handler: { handle() {} } }]
      }
    }
  });
  const fakeDealer = {
    nativeInstance: {},
    immediate: false,
    lingerMs: 0,
    setChannelName() {},
    setRoutingId() {},
    connect(endpoint) {
      ops.push(`connect:${endpoint}`);
    },
    disconnect(endpoint) {
      ops.push(`disconnect:${endpoint}`);
    },
    submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
    submitRequest: () => ({
      result: SubmitResult.Ok,
      admitted: Promise.resolve(),
      reply: Promise.resolve([])
    }),
    async dispose() {}
  };
  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9876',
    peerWeight: 100,
    lingerMs: 0,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createDealerSocket: () => fakeDealer, createRouterSocket: () => fakeRouter },
    {}
  );
  const clientConfig = registration.channels.get('orders').client;
  const manualHandle = endpointConnections(clientConfig, clientConfig.manualConnections);
  sockets.startLocalClientServerConnections();
  sockets.startManualClientServerConnections();
  assert.deepEqual(ops, ['connect:tcp://127.0.0.1:9876']);
  ops.length = 0;

  manualHandle.connect('tcp://localhost:9876');
  assert.deepEqual(
    ops,
    ['disconnect:tcp://127.0.0.1:9876', 'connect:tcp://localhost:9876'],
    'must disconnect local endpoint before connecting manual alias so 2 connections never coexist'
  );
  await sockets.dispose();

  // (b) Live socket test: add & remove manual address pointing to same-process Server.
  const liveReg = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-m8-live', weight: 100 },
        client: { manualConnections: [] },
        requestHandlers: [
          {
            packetName: 'Echo',
            handler: { handle: (payload) => ({ n: payload.n }) }
          }
        ]
      }
    }
  });
  const liveClientConfig = liveReg.channels.get('orders').client;
  const connections = endpointConnections(
    liveClientConfig,
    liveClientConfig.manualConnections
  );
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration: liveReg });
  await host.start();
  const liveClient = new framework.DefaultZLinkRouteClient(
    liveReg,
    host.routeTransport,
    host.spotRouterChannelIdForMesh,
    host.channelTransport,
    host.admission
  );
  class Echo {
    constructor(n) {
      this.n = n;
    }
  }
  try {
    const endpoint = host.channelRuntime.clientServerServerSocket('orders').lastEndpoint;
    const port = endpoint.split(':').pop();
    const manualAlias = `tcp://localhost:${port}`;

    // Before adding manual address: local endpoint works.
    const r1 = await liveClient.requestToChannel('orders', new Echo(1)).timeout(3_000).submit();
    assert.deepEqual(r1, { n: 1 });

    // Dynamically add manual address pointing to same-process Server.
    // The swap disconnects the local endpoint synchronously, so no target is Ready until Core
    // has connected the manual endpoint. A request sent after that must succeed.
    connections.connect(manualAlias);
    await waitUntil(
      () => {
        const s = host.clientServerRuntime.snapshot('orders');
        return s.isReady && s.readyTargetCount === 1;
      },
      () => JSON.stringify(host.clientServerRuntime.snapshot('orders'))
    );
    const r2 = await liveClient.requestToChannel('orders', new Echo(2)).timeout(3_000).submit();
    assert.deepEqual(r2, { n: 2 });

    // Dynamically remove manual address -> falls back to local endpoint, requests keep succeeding.
    // Core connects the local endpoint asynchronously, so wait until it is Ready before
    // sending r3.
    connections.disconnect(manualAlias);
    await waitUntil(
      () => {
        const s = host.clientServerRuntime.snapshot('orders');
        return s.isReady && s.readyTargetCount === 1;
      },
      () => JSON.stringify(host.clientServerRuntime.snapshot('orders'))
    );
    const r3 = await liveClient.requestToChannel('orders', new Echo(3)).timeout(3_000).submit();
    assert.deepEqual(r3, { n: 3 });

    const status = host.clientServerRuntime.snapshot('orders');
    assert.equal(status.isReady, true);
    assert.equal(status.readyTargetCount, 1);
  } finally {
    await host.stop();
  }
});

/**
 * ClientServer client over a fake DEALER. `attempts` holds Core's one row per connect registration,
 * which connect adds and disconnect removes. `events` holds monitor events not drained yet.
 * `hooks.beforeSnapshot` runs when the runtime reads the rows and `hooks.beforeDrain` when it drains
 * the events. `signalRowChange` is Core's POLLCONNECT, which a changed row raises.
 */
function startFakeCoreClient(endpoint) {
  const registration = framework.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [endpoint] } } }
  });
  const attempts = new Map();
  const events = [];
  const hooks = { beforeSnapshot() {}, beforeDrain() {} };
  let eventLoopHandler;
  let emitMonitor;
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
        nativeInstance: {},
        setChannelName() {},
        setRoutingId() {},
        setEventLoopHandler(handler) {
          eventLoopHandler = handler;
        },
        connect: (address) => attempts.set(address, ConnectionAttemptState.Connecting),
        disconnect: (address) => attempts.delete(address),
        connectionAttemptsSnapshot: () => {
          hooks.beforeSnapshot();
          return [...attempts].map(([address, state]) => ({ endpoint: address, state }));
        },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        async dispose() {},
        drain() {
          hooks.beforeDrain();
          const drained = events.splice(0);
          for (const event of drained) emitMonitor(event);
          return drained.length;
        },
        onEvent(handler) {
          emitMonitor = handler;
        }
      })
    }
  );
  const clientConfig = registration.channels.get('orders').client;
  const connections = endpointConnections(clientConfig, clientConfig.manualConnections);
  sockets.startManualClientServerConnections();
  return {
    attempts,
    events,
    hooks,
    connections,
    signalRowChange: () => eventLoopHandler(false, true),
    targets: () => sockets.clientServerActiveTargets('orders'),
    projection: () =>
      new framework.ZLinkClientServerRuntimeProjection(() => ({
        clientServerTopology: (name) => ({
          localRole: 'client',
          descriptors: sockets.clientServerActiveTargets(name)
        }),
        observeClientServerTopology(name, changed) {
          const source = sockets.clientServerMonitoringSource(name);
          source.onChange(changed);
          return () => void source.dispose();
        }
      })),
    dispose: () => sockets.dispose()
  };
}

function monitorEvent(nativeEvent, remoteAddr, routingId, connectionId, value = 1n) {
  return {
    nativeEvent,
    readyEdge: nativeEvent === ZLinkSocketNativeEventType.ConnectionReady,
    routingId,
    remoteAddr,
    localAddr: '',
    value,
    connectionId
  };
}

test('switching to a manual alias does not report Ready from the removed connection', async () => {
  const { ConnectionReady } = ZLinkSocketNativeEventType;
  const numeric = 'tcp://127.0.0.1:9978';
  const alias = 'tcp://localhost:9978';
  const client = startFakeCoreClient(numeric);
  const readyTargets = () => client.targets().filter((target) => target.state === 'serving');
  try {
    // The first connection is up, but its ConnectionReady is still queued when the address changes.
    client.attempts.set(numeric, ConnectionAttemptState.Connected);
    client.events.push(monitorEvent(ConnectionReady, numeric, 'srv-switch', 1n));
    client.connections.disconnect(numeric);
    client.connections.connect(alias);
    assert.deepEqual([...client.attempts], [[alias, ConnectionAttemptState.Connecting]]);
    assert.deepEqual(
      readyTargets(),
      [],
      'the late event of the removed connection must not make the new endpoint Ready'
    );

    client.attempts.set(alias, ConnectionAttemptState.Connected);
    client.events.push(monitorEvent(ConnectionReady, alias, 'srv-switch', 2n));
    assert.deepEqual(readyTargets(), [
      { serverRoutingId: 'srv-switch', weight: 100, state: 'serving' }
    ]);

    // Core already lost the connection although its Disconnected event is not drained yet.
    client.attempts.set(alias, ConnectionAttemptState.AttemptFailed);
    assert.deepEqual(readyTargets(), []);
  } finally {
    await client.dispose();
  }
});

test('a Server restarted on the same endpoint is Ready only under the RID of the new connection', async () => {
  const { ConnectionReady, Disconnected, PeerAdmissionChanged } = ZLinkSocketNativeEventType;
  const endpoint = 'tcp://10.0.0.1:9979';
  // Core replays the peer weight before ConnectionReady only when it is not the default 100.
  for (const weight of [400, 100]) {
    const client = startFakeCoreClient(endpoint);
    try {
      client.attempts.set(endpoint, ConnectionAttemptState.Connected);
      client.events.push(
        monitorEvent(PeerAdmissionChanged, endpoint, 'srv-old', 1n, 250n),
        monitorEvent(ConnectionReady, endpoint, 'srv-old', 1n)
      );
      assert.deepEqual(client.targets(), [
        { serverRoutingId: 'srv-old', weight: 250, state: 'serving' }
      ]);

      client.attempts.set(endpoint, ConnectionAttemptState.AttemptFailed);
      client.events.push(monitorEvent(Disconnected, endpoint, 'srv-old', 1n, 0n));
      assert.deepEqual(client.targets(), [
        { serverRoutingId: 'srv-old', weight: 100, state: 'disconnected' }
      ]);

      // Core connected the new Server, but no event has named it yet.
      client.attempts.set(endpoint, ConnectionAttemptState.Connected);
      assert.deepEqual(
        client.targets(),
        [{ serverRoutingId: 'srv-old', weight: 100, state: 'preparing' }],
        'the row of the new connection must not make the old RID Ready'
      );

      const restarted = [{ serverRoutingId: 'srv-new', weight, state: 'serving' }];
      if (weight !== 100) {
        client.events.push(
          monitorEvent(PeerAdmissionChanged, endpoint, 'srv-new', 2n, BigInt(weight))
        );
        assert.deepEqual(client.targets(), restarted, 'the weight event must bring its own RID');
      }
      client.events.push(monitorEvent(ConnectionReady, endpoint, 'srv-new', 2n));
      assert.deepEqual(client.targets(), restarted);
    } finally {
      await client.dispose();
    }
  }
});

test('a Server restarted while its row is read is not Ready under the RID of the stopped one', async () => {
  const { ConnectionReady, Disconnected } = ZLinkSocketNativeEventType;
  const endpoint = 'tcp://10.0.0.1:9980';
  const client = startFakeCoreClient(endpoint);
  try {
    client.attempts.set(endpoint, ConnectionAttemptState.Connected);
    client.events.push(monitorEvent(ConnectionReady, endpoint, 'srv-old', 1n));
    assert.equal(client.targets()[0].state, 'serving');

    // Core lost the old connection and connected the new Server just before the rows are read.
    client.hooks.beforeSnapshot = () => {
      client.hooks.beforeSnapshot = () => {};
      client.events.push(monitorEvent(Disconnected, endpoint, 'srv-old', 1n, 0n));
    };
    assert.deepEqual(client.targets(), [
      { serverRoutingId: 'srv-old', weight: 100, state: 'preparing' }
    ]);
  } finally {
    await client.dispose();
  }
});

test('an observer gets Ready when the row connects after the ConnectionReady event', async () => {
  const { ConnectionReady } = ZLinkSocketNativeEventType;
  const endpoint = 'tcp://10.0.0.1:9981';
  const client = startFakeCoreClient(endpoint);
  const projection = client.projection();
  const statuses = projection.observe('orders')[Symbol.asyncIterator]();
  try {
    assert.equal((await statuses.next()).value.status.readyTargetCount, 0);

    // Core may queue the event before it marks the row. The event alone is not Ready.
    client.events.push(monitorEvent(ConnectionReady, endpoint, 'srv-late-row', 1n));
    client.signalRowChange();
    const early = (await statuses.next()).value.status;
    assert.equal(early.targets[0].state, framework.ZLinkPeerState.Connecting);
    assert.equal(early.readyTargetCount, 0);

    // No event follows. Core signals the row change itself.
    client.attempts.set(endpoint, ConnectionAttemptState.Connected);
    client.signalRowChange();
    const next = await Promise.race([
      statuses.next(),
      new Promise((resolve) => setImmediate(resolve))
    ]);
    assert.ok(next, 'the row change alone must reach the observer');
    const ready = next.value.status;
    assert.equal(ready.readyTargetCount, 1);

    // A signal without a change publishes nothing.
    client.signalRowChange();
    assert.equal(projection.snapshot('orders').sequence, ready.sequence);
  } finally {
    await statuses.return();
    projection.stopObservers();
    await client.dispose();
  }
});

test('a status read that drains ConnectionReady does not replace the Ready its observers got', async () => {
  const { ConnectionReady } = ZLinkSocketNativeEventType;
  const endpoint = 'tcp://10.0.0.1:9982';
  const client = startFakeCoreClient(endpoint);
  const projection = client.projection();
  const statuses = projection.observe('orders')[Symbol.asyncIterator]();
  try {
    const initial = (await statuses.next()).value.status;
    assert.equal(initial.readyTargetCount, 0);

    // Core connects after the read took the rows and before it drains the events.
    client.hooks.beforeDrain = () => {
      client.hooks.beforeDrain = () => {};
      client.attempts.set(endpoint, ConnectionAttemptState.Connected);
      client.events.push(monitorEvent(ConnectionReady, endpoint, 'srv-mid-read', 1n));
    };
    const read = projection.snapshot('orders');
    assert.equal(read.readyTargetCount, 1, 'the rows taken before the event must not win');
    const observed = (await statuses.next()).value.status;
    assert.equal(observed.readyTargetCount, 1);
    assert.equal(observed.sequence, initial.sequence + 1n);
    assert.equal(read.sequence, observed.sequence, 'no later status may follow Ready');
  } finally {
    await statuses.return();
    projection.stopObservers();
    await client.dispose();
  }
});

test('a request on a new connection succeeds while the Server still holds the old connection of the same Client RID', async () => {
  class Echo {
    constructor(n) {
      this.n = n;
    }
  }
  const hosts = [];
  const start = async (orders) => {
    const registration = framework.createFrameworkRegistration({ channels: { orders } });
    const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
    hosts.push(host);
    await host.start();
    const client = new framework.DefaultZLinkRouteClient(
      registration,
      host.routeTransport,
      host.spotRouterChannelIdForMesh,
      host.channelTransport,
      host.admission
    );
    return { host, client };
  };
  try {
    const { host: server } = await start({
      server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-same-rid' },
      requestHandlers: [
        { packetName: 'Echo', handler: { handle: (payload) => ({ n: payload.n }) } }
      ]
    });
    const endpoint = server.channelRuntime.clientServerServerSocket('orders').lastEndpoint;
    const clientOptions = () => ({
      routingId: 'cs-same-rid',
      client: { manualConnections: [endpoint] }
    });

    // The first connection stays open, so the Server cannot have cleaned it up when the
    // second one arrives. An endpoint switch passes through the same state for a short time.
    const first = await start(clientOptions());
    assert.deepEqual(
      await first.client.requestToChannel('orders', new Echo(1)).timeout(5_000).submit(),
      { n: 1 }
    );
    const second = await start(clientOptions());
    assert.deepEqual(
      await second.client.requestToChannel('orders', new Echo(2)).timeout(5_000).submit(),
      { n: 2 }
    );
  } finally {
    for (const host of hosts.reverse()) await host.stop();
  }
});

test('publishDrainingServers waits for in-flight publishServers and publishes Draining at latest revision+1', async () => {
  const store = new framework.ZLinkInMemoryLocationRepository();
  const stores = {
    locationStore: store,
    ownerLeaseStore: store,
    peerStore: store,
    spotStore: store,
    actorStore: store,
    routeStore: store,
    clientServerStore: store
  };
  const locationRuntime = new framework.ZLinkLocationRuntime({
    stores,
    ownerId: 'm9-owner'
  });
  await locationRuntime.start('host-m9');
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-m9', weight: 100 },
        sendHandlers: [{ packetName: 'Note', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new ZLinkInMemoryLocationStore() }
  });
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket: () => ({
        nativeInstance: {},
        lastEndpoint: 'tcp://127.0.0.1:9989',
        peerWeight: 100,
        lingerMs: 0,
        bind() {},
        setChannelName() {},
        setRoutingId() {},
        async dispose() {}
      })
    },
    {}
  );
  sockets.channelRouter('orders');

  const writeGate = deferred();
  const renewEntered = deferred();
  const seenWrites = [];
  const origUpdate = stores.clientServerStore.updateClientServer.bind(stores.clientServerStore);
  stores.clientServerStore.updateClientServer = async (descriptor, intent, signal) => {
    seenWrites.push({
      rev: descriptor.descriptorRevision,
      state: descriptor.state,
      weight: descriptor.weight
    });
    if (
      descriptor.descriptorRevision === 2n &&
      descriptor.state === framework.ZLinkFrameworkRuntimeState.Serving
    ) {
      renewEntered.resolve();
      await writeGate.promise;
    }
    return origUpdate(descriptor, intent, signal);
  };

  const csLocation = new ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    locationRuntime,
    stores,
    { pollingIntervalMs: 60_000 }
  );
  try {
    await csLocation.start();
    // Trigger weight change so tick() publishes Serving at rev 2 and pauses mid-write.
    sockets.setClientServerServerWeight('orders', 250);
    const tickPromise = csLocation.tick();
    await renewEntered.promise;

    // While rev 2 Serving publish is in flight, start publishDrainingServers.
    const drainPromise = csLocation.publishDrainingServers();
    await new Promise((resolve) => setTimeout(resolve, 20));

    // Release in-flight rev 2 write.
    writeGate.resolve();
    await Promise.all([tickPromise, drainPromise]);

    const rows = (await stores.clientServerStore.listClientServers('orders')).items;
    assert.equal(rows.length, 1);
    assert.equal(
      rows[0].state,
      framework.ZLinkFrameworkRuntimeState.Draining,
      `expected final store state Draining, got ${rows[0].state} (writes=${JSON.stringify(seenWrites, (_, v) => (typeof v === 'bigint' ? v.toString() : v))})`
    );
    assert.equal(rows[0].descriptorRevision, 3n);
    assert.equal(rows[0].weight, 0);
  } finally {
    writeGate.resolve();
    await csLocation.stop();
    await sockets.dispose();
    await locationRuntime.stop();
  }
});

test('wrong-channel message emits only zlink.runtime.client_server.wrong_channel ERROR log and does not double-report to dispatchErrors', async () => {
  const capturedLogs = [];
  const provider = new LoggerProvider({
    processors: [
      {
        onEmit(record) {
          capturedLogs.push({ eventName: record.eventName, severityNumber: record.severityNumber });
        },
        forceFlush: async () => {},
        shutdown: async () => {}
      }
    ]
  });
  logs.setGlobalLoggerProvider(provider);

  const reported = [];
  const dispatchErrors = new ZLinkDispatchErrorReporter();
  const origReport = dispatchErrors.report.bind(dispatchErrors);
  dispatchErrors.report = (event) => {
    reported.push(event);
    return origReport(event);
  };
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors,
    peerAddress: () => 'tcp://127.0.0.1:54321',
    handlers: new Map(),
    sendHandlers: new Map()
  });
  const router = {
    reply() {
      return { message() { return this; }, submit() { return true; } };
    }
  };
  const wrongReq = encodeChannelEnvelopeParts(1, 'billing', 'Ping', {}, undefined, undefined, undefined, 'corr-s6-1', false, undefined, 'record');
  const wrongSend = encodeChannelEnvelopeParts(3, 'billing', 'Note', {}, undefined, undefined, undefined, undefined, false, undefined, 'record');
  try {
    await dispatcher.dispatch({ parts: wrongReq, routingId: 'c1', replyToken: 'tok-s6' }, router);
    await dispatcher.dispatch({ parts: wrongSend, routingId: 'c1', replyToken: null }, router);
  } finally {
    closeMessages(wrongReq);
    closeMessages(wrongSend);
  }

  const wrongLogs = capturedLogs.filter((l) => l.eventName === 'zlink.runtime.client_server.wrong_channel');
  assert.equal(wrongLogs.length, 2);
  assert.equal(wrongLogs[0].severityNumber, SeverityNumber.ERROR);
  assert.equal(reported.length, 0, 'wrong-channel must not double-log via dispatchErrors.report');
});

test('CI-3: PeerAdmissionChanged arriving before ConnectionReady on reconnect updates weight while stale connectionId is fenced', async () => {
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://localhost:9977'] }
      }
    }
  });
  let emitMonitor;
  let attemptState = ConnectionAttemptState.Connecting;
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
        nativeInstance: {},
        immediate: false,
        lingerMs: 0,
        setChannelName() {},
        setRoutingId() {},
        connect() {},
        disconnect() {},
        connectionAttemptsSnapshot: () => [
          { endpoint: 'tcp://localhost:9977', state: attemptState }
        ],
        submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() }),
        submitRequest: () => ({
          result: SubmitResult.Ok,
          admitted: Promise.resolve(),
          reply: Promise.resolve([])
        }),
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        async dispose() {},
        drain: () => 0,
        onEvent(handler) {
          emitMonitor = handler;
        }
      })
    }
  );
  const clientConfig = registration.channels.get('orders').client;
  const handle = endpointConnections(clientConfig, clientConfig.manualConnections);
  try {
    sockets.startManualClientServerConnections();
    // Connection 1 connects with weight 250, then disconnects.
    attemptState = ConnectionAttemptState.Connected;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-1',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 1n,
      connectionId: 1n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'srv-lh-1',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 250n,
      connectionId: 1n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-1', weight: 250, state: 'serving' }
    ]);

    // Core records each loss as AttemptFailed before it raises Disconnected, and keeps that state
    // while it redials, until the next connection is up.
    attemptState = ConnectionAttemptState.AttemptFailed;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.Disconnected,
      readyEdge: false,
      routingId: 'srv-lh-1',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 0n,
      connectionId: 1n
    });

    // Stale PeerAdmissionChanged from closed connection 1 must be ignored.
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'srv-lh-1',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 999n,
      connectionId: 1n
    });

    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-1', weight: 100, state: 'disconnected' }
    ]);

    attemptState = ConnectionAttemptState.Connected;
    // Reconnect (connection 2): Core DEALER xattach_pipe emits PeerAdmissionChanged(400) BEFORE ConnectionReady!
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'srv-lh-2',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 400n,
      connectionId: 2n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-2',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 1n,
      connectionId: 2n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-2', weight: 400, state: 'serving' }
    ]);

    // Stale ConnectionReady and Disconnected from closed connection 1 must not clobber connection 2.
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-1',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 1n,
      connectionId: 1n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.Disconnected,
      readyEdge: false,
      routingId: 'srv-lh-1',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 0n,
      connectionId: 1n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-2', weight: 400, state: 'serving' }
    ]);

    // Reconnect race (a): PeerAdmissionChanged(C3, 50) arrives BEFORE Disconnected(C2), then ConnectionReady(C3).
    // By then Core has already moved the row from AttemptFailed(C2) to Connected(C3).
    attemptState = ConnectionAttemptState.AttemptFailed;
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-2', weight: 400, state: 'disconnected' }
    ]);
    attemptState = ConnectionAttemptState.Connected;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'srv-lh-2b',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 50n,
      connectionId: 3n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.Disconnected,
      readyEdge: false,
      routingId: 'srv-lh-2',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 0n,
      connectionId: 2n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-2b',
      remoteAddr: 'tcp://localhost:9977',
      localAddr: '',
      value: 1n,
      connectionId: 3n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-2b', weight: 50, state: 'serving' }
    ]);

    // CI2-2: Core v1.32.0 (before 31723f7418) reports resolved numeric loopback IP
    // (tcp://127.0.0.1:<port> or tcp://[::1]:<port>) in reconnect monitor events
    // for a manual connect intent registered as tcp://localhost:<port>.
    attemptState = ConnectionAttemptState.AttemptFailed;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.Disconnected,
      readyEdge: false,
      routingId: 'srv-lh-2b',
      remoteAddr: 'tcp://127.0.0.1:9977',
      localAddr: '',
      value: 0n,
      connectionId: 3n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-2b', weight: 100, state: 'disconnected' }
    ]);

    attemptState = ConnectionAttemptState.Connected;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'srv-lh-3',
      remoteAddr: 'tcp://127.0.0.1:9977',
      localAddr: '',
      value: 500n,
      connectionId: 4n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-3',
      remoteAddr: 'tcp://127.0.0.1:9977',
      localAddr: '',
      value: 1n,
      connectionId: 4n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-3', weight: 500, state: 'serving' }
    ]);

    // IPv6 loopback resolved remoteAddr on reconnect also maps back to tcp://localhost:9977.
    attemptState = ConnectionAttemptState.AttemptFailed;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.Disconnected,
      readyEdge: false,
      routingId: 'srv-lh-3',
      remoteAddr: 'tcp://[::1]:9977',
      localAddr: '',
      value: 0n,
      connectionId: 4n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-3', weight: 100, state: 'disconnected' }
    ]);
    attemptState = ConnectionAttemptState.Connected;
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-4',
      remoteAddr: 'tcp://[::1]:9977',
      localAddr: '',
      value: 1n,
      connectionId: 5n
    });
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'srv-lh-4',
      remoteAddr: 'tcp://[::1]:9977',
      localAddr: '',
      value: 600n,
      connectionId: 5n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), [
      { serverRoutingId: 'srv-lh-4', weight: 600, state: 'serving' }
    ]);

    // Removing tcp://localhost:9977 must still ignore late tcp://127.0.0.1:9977 events.
    handle.disconnect('tcp://localhost:9977');
    emitMonitor({
      nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true,
      routingId: 'srv-lh-late',
      remoteAddr: 'tcp://127.0.0.1:9977',
      localAddr: '',
      value: 1n,
      connectionId: 6n
    });
    assert.deepEqual(sockets.clientServerActiveTargets('orders'), []);
  } finally {
    await sockets.dispose();
  }
});

test('client DEALER event loop handler settles after connect and reconnect with no topology observer', async () => {
  class Echo {
    constructor(n) {
      this.n = n;
    }
  }
  const monitorEvents = [];
  let monitorWaiter;
  let handlerCalls = 0;
  let connectReadyCalls = 0;

  const recordMonitorEvent = (event) => {
    monitorEvents.push(event);
    if (monitorWaiter !== undefined) {
      const wake = monitorWaiter;
      monitorWaiter = undefined;
      wake();
    }
  };
  const waitForMonitorEvent = async (predicate, startIndex, label) => {
    const deadline = Date.now() + 10_000;
    let index = startIndex;
    for (;;) {
      while (index < monitorEvents.length) {
        const event = monitorEvents[index];
        index += 1;
        if (predicate(event)) return index;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new Error(`Timed out waiting for ${label}.`);
      await new Promise((resolve) => {
        const onEvent = () => {
          clearTimeout(timer);
          resolve();
        };
        const timer = setTimeout(() => {
          if (monitorWaiter === onEvent) monitorWaiter = undefined;
          resolve();
        }, remaining);
        monitorWaiter = onEvent;
      });
    }
  };

  // A handler that keeps being called never leaves 200 ms without a call.
  const waitForQuietHandler = async (label, connectReadyBefore) => {
    const deadline = Date.now() + 10_000;
    for (;;) {
      const calls = handlerCalls;
      await new Promise((resolve) => setTimeout(resolve, 200));
      if (handlerCalls === calls && connectReadyCalls > connectReadyBefore) return;
      assert.ok(Date.now() < deadline, `No connectReady followed by 200 quiet ms after ${label}.`);
    }
  };

  const backendAdapterFactory = new ZLinkNodeBackendAdapterFactory();
  const createChannelAdapter =
    backendAdapterFactory.createChannelAdapter.bind(backendAdapterFactory);
  const createMonitoringAdapter =
    backendAdapterFactory.createMonitoringAdapter.bind(backendAdapterFactory);
  backendAdapterFactory.createChannelAdapter = () => {
    const adapter = createChannelAdapter();
    const createDealerSocket = adapter.createDealerSocket.bind(adapter);
    adapter.createDealerSocket = (context) => {
      const dealer = createDealerSocket(context);
      const setEventLoopHandler = dealer.setEventLoopHandler.bind(dealer);
      dealer.setEventLoopHandler = (handler) => {
        setEventLoopHandler((receiveReady, connectReady) => {
          handlerCalls += 1;
          if (connectReady) connectReadyCalls += 1;
          handler(receiveReady, connectReady);
        });
      };
      return dealer;
    };
    return adapter;
  };
  backendAdapterFactory.createMonitoringAdapter = () => {
    const monitoring = createMonitoringAdapter();
    return {
      openSocketMonitor(socket) {
        const monitor = monitoring.openSocketMonitor(socket);
        monitor.onEvent(recordMonitorEvent);
        return monitor;
      }
    };
  };

  const startServer = async (bind, routingId) => {
    const registration = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind, routingId },
          requestHandlers: [
            { packetName: 'Echo', handler: { handle: (payload) => ({ n: payload.n }) } }
          ]
        }
      }
    });
    const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
    await host.start();
    return host;
  };

  let server;
  let client;
  try {
    server = await startServer('tcp://127.0.0.1:0', 'srv-settle-1');
    const endpoint = server.channelRuntime.clientServerServerSocket('orders').lastEndpoint;
    const clientRegistration = framework.createFrameworkRegistration({
      channels: { orders: { client: { manualConnections: [endpoint] } } }
    });
    client = new framework.ZLinkFrameworkRuntimeHost(
      { registration: clientRegistration },
      { backendAdapterFactory }
    );
    await client.start();

    let index = await waitForMonitorEvent(
      (event) =>
        event.nativeEvent === ZLinkSocketNativeEventType.ConnectionReady && event.readyEdge,
      0,
      'initial ConnectionReady'
    );
    await waitForQuietHandler('connect', 0);

    const connectBeforeReconnect = connectReadyCalls;
    const stoppedServer = server;
    server = undefined;
    await stoppedServer.stop();
    index = await waitForMonitorEvent(
      (event) => event.nativeEvent === ZLinkSocketNativeEventType.Disconnected,
      index,
      'Disconnected'
    );

    server = await startServer(endpoint, 'srv-settle-2');
    await waitForMonitorEvent(
      (event) =>
        event.nativeEvent === ZLinkSocketNativeEventType.ConnectionReady && event.readyEdge,
      index,
      'reconnect ConnectionReady'
    );
    await waitForQuietHandler('reconnect', connectBeforeReconnect);

    const routeClient = new framework.DefaultZLinkRouteClient(
      clientRegistration,
      client.routeTransport,
      client.spotRouterChannelIdForMesh,
      client.channelTransport,
      client.admission
    );
    assert.deepEqual(
      await routeClient.requestToChannel('orders', new Echo(42)).timeout(5_000).submit(),
      { n: 42 }
    );
  } finally {
    if (client !== undefined) await client.stop();
    if (server !== undefined) await server.stop();
  }
});

test('connectReady forwards connection attempt read failures to oneWayFailureSink', async () => {
  const registration = framework.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: ['tcp://127.0.0.1:9983'] } } }
  });
  const failure = new Error('row read failed');
  const reported = [];
  let eventLoopHandler;
  let notified = 0;
  let drained = 0;
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
        nativeInstance: {},
        setChannelName() {},
        setRoutingId() {},
        setEventLoopHandler(handler) {
          eventLoopHandler = handler;
        },
        connect() {},
        disconnect() {},
        connectionAttemptsSnapshot() {
          throw failure;
        },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent() {},
        drain() {
          drained += 1;
          return 0;
        },
        async dispose() {}
      })
    },
    (error) => reported.push(error)
  );
  const source = sockets.clientServerMonitoringSource('orders');
  source.onChange(() => {
    notified += 1;
  });
  try {
    sockets.startManualClientServerConnections();
    const notifiedBefore = notified;
    eventLoopHandler(false, true);
    assert.deepEqual(reported, [failure]);
    assert.equal(drained, 0);
    assert.equal(notified, notifiedBefore + 1);
  } finally {
    await source.dispose();
    await sockets.dispose();
  }
});
