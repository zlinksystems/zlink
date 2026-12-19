const assert = require('node:assert/strict');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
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

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function waitUntil(predicate, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('Timed out waiting for condition.');
}

async function sendDirectRawRequest(
  endpoint,
  channelName,
  packetName,
  payload,
  correlationId,
  options = {}
) {
  const timeoutMs = options.timeoutMs ?? 4_000;
  const ctx = zlink.createContext();
  const socket =
    options.targetRouterRid !== undefined
      ? zlink.createRouterSocket(ctx)
      : zlink.createDealerSocket(ctx);
  socket.options.linger = 0;
  socket.setRoutingId(zlink.RoutingId.from(`raw-client-${correlationId}`));
  if (options.targetRouterRid !== undefined) {
    socket.options.setConnectRoutingId(zlink.RoutingId.from(options.targetRouterRid));
  }
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(4);
  poller.add(socket, [zlink.PollEventFlag.PollIn, zlink.PollEventFlag.PollCompletion], 0);
  const readyMonitor =
    options.targetRouterRid !== undefined
      ? socket.monitorOpen([zlink.MonitorEventType.ConnectionReady])
      : undefined;
  socket.connect(endpoint);
  try {
    if (readyMonitor !== undefined) {
      const readyDeadline = Date.now() + 2_000;
      while (Date.now() < readyDeadline) {
        const evt = readyMonitor.recv(zlink.RecvFlags.DontWait);
        if (evt !== null && evt.value > 0n) break;
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      readyMonitor.close();
    }
    const parts = encodeChannelEnvelopeParts(
      1, // Request
      channelName,
      packetName,
      payload,
      undefined,
      undefined,
      undefined,
      correlationId,
      false,
      undefined,
      'record'
    );
    const reqOp =
      options.targetRouterRid !== undefined
        ? socket.request(zlink.RoutingId.from(options.targetRouterRid))
        : socket.request();
    const sub = reqOp.message(parts[0]).timeout(timeoutMs).submit();
    sub.admitted.catch(() => undefined);
    let settled = false;
    let result;
    let failure;
    const replyPromise = sub.reply.then(
      (replies) => {
        settled = true;
        result = replies;
      },
      (err) => {
        settled = true;
        failure = err;
      }
    );
    const deadline = Date.now() + timeoutMs + 1_000;
    while (!settled && Date.now() < deadline) {
      poller.wait(events, 10);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    await replyPromise;
    if (failure !== undefined) throw failure;
    try {
      return decodeChannelReply(result, undefined, undefined, undefined, true);
    } finally {
      closeMessages(result);
    }
  } finally {
    events.close();
    poller.close();
    socket.close();
    ctx.close();
  }
}

test('Manual Server drain sets peerWeight=0 immediately, keeps handler AbortSignal live, rejects new requests with Rejected, and finishes accepted reply', async () => {
  const started = deferred();
  const release = deferred();
  let capturedSignal;

  class CaptureSignalFilter {
    async invoke(_context, next, signal) {
      capturedSignal = signal;
      return next();
    }
  }

  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-manual-drain', weight: 300 },
        requestHandlers: [
          {
            packetName: 'SlowOrder',
            handler: {
              async handle(payload) {
                started.resolve();
                await release.promise;
                return { echoed: payload.id, abortedDuringRun: capturedSignal?.aborted ?? null };
              }
            }
          }
        ]
      }
    },
    filters: [CaptureSignalFilter]
  });

  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  await host.start();
  let firstReplyPromise;
  try {
    const router = host.channelRuntime.clientServerServerSocket('orders');
    const endpoint = router.lastEndpoint;
    assert.equal(router.peerWeight, 300);

    firstReplyPromise = sendDirectRawRequest(
      endpoint,
      'orders',
      'SlowOrder',
      { id: 1 },
      'corr-manual-1'
    );
    firstReplyPromise.catch(() => undefined);
    await started.promise;
    assert.ok(capturedSignal !== undefined, 'filter should have captured handler AbortSignal');
    assert.equal(capturedSignal.aborted, false);

    const shutdownPromise = host.shutdown({ deadlineMs: 5_000 });
    await waitUntil(() => router.peerWeight === 0);
    assert.equal(router.peerWeight, 0, 'Manual server must advertise peerWeight=0 immediately on drain');

    // Handler AbortSignal must NOT be aborted prematurely during drain.
    await new Promise((resolve) => setTimeout(resolve, 40));
    assert.equal(capturedSignal.aborted, false, 'accepted handler AbortSignal must remain live during drain');

    // Release accepted handler -> reply succeeds and shutdown drains cleanly.
    release.resolve();
    const reply = await firstReplyPromise;
    assert.deepEqual(reply, { echoed: 1, abortedDuringRun: false });

    const termination = await shutdownPromise;
    assert.equal(termination.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
    assert.equal(termination.reason, framework.ZLinkFrameworkTerminationReason.None);
  } finally {
    release.resolve();
    await firstReplyPromise?.catch(() => undefined);
    await host.stop();
  }
});

test('Store Server keeps Draining descriptor and owner lease alive until accepted handler finishes, then removes descriptor and releases lease', async () => {
  const started = deferred();
  const release = deferred();
  let capturedSignal;

  class CaptureSignalFilter {
    async invoke(_context, next, signal) {
      capturedSignal = signal;
      return next();
    }
  }

  const providerStore = new framework.ZLinkInMemoryProviderLocationStore();
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-store-drain', weight: 250 },
        requestHandlers: [
          {
            packetName: 'SlowStoreOrder',
            handler: {
              async handle(payload) {
                started.resolve();
                await release.promise;
                return { echoed: payload.id };
              }
            }
          }
        ]
      }
    },
    locations: { storeInstance: providerStore },
    filters: [CaptureSignalFilter]
  });

  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  await host.start();
  let firstReplyPromise;
  try {
    const stores = host.locationOwner.currentStores;
    const router = host.channelRuntime.clientServerServerSocket('orders');
    const endpoint = router.lastEndpoint;
    const initialRows = (await stores.clientServerStore.listClientServers('orders')).items;
    assert.equal(initialRows.length, 1);
    const ownerId = initialRows[0].ownerId;
    assert.equal(initialRows[0].state, framework.ZLinkFrameworkRuntimeState.Serving);

    firstReplyPromise = sendDirectRawRequest(
      endpoint,
      'orders',
      'SlowStoreOrder',
      { id: 7 },
      'corr-store-1'
    );
    firstReplyPromise.catch(() => undefined);
    await started.promise;

    const shutdownPromise = host.shutdown({ deadlineMs: 5_000 });
    await waitUntil(async () => {
      const rows = (await stores.clientServerStore.listClientServers('orders')).items;
      return rows.length === 1 && rows[0].state === framework.ZLinkFrameworkRuntimeState.Draining;
    });

    // While accepted handler is STILL in flight:
    // 1. peerWeight is 0
    // 2. descriptor is STILL present with state=Draining
    // 3. owner lease is STILL valid
    // 4. handler AbortSignal is NOT aborted
    await new Promise((resolve) => setTimeout(resolve, 40));
    assert.equal(router.peerWeight, 0);
    const duringRows = (await stores.clientServerStore.listClientServers('orders')).items;
    assert.equal(duringRows.length, 1, 'descriptor must remain in Store while accepted handler is running');
    assert.equal(duringRows[0].state, framework.ZLinkFrameworkRuntimeState.Draining);
    assert.equal(duringRows[0].weight, 0);
    const duringLease = await stores.ownerLeaseStore.readOwnerLease(ownerId);
    assert.equal(duringLease.kind, 'found', 'owner lease must stay alive while accepted handler is running');
    assert.equal(capturedSignal.aborted, false);

    // Finish accepted handler -> reply delivered, THEN descriptor removed and owner lease released.
    release.resolve();
    const reply = await firstReplyPromise;
    assert.deepEqual(reply, { echoed: 7 });

    const termination = await shutdownPromise;
    assert.equal(termination.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
    assert.equal(termination.reason, framework.ZLinkFrameworkTerminationReason.None);

    const afterRows = (await stores.clientServerStore.listClientServers('orders')).items;
    assert.equal(afterRows.length, 0, 'descriptor must be removed after accepted handler finishes');
    const afterLease = await stores.ownerLeaseStore.readOwnerLease(ownerId);
    assert.equal(afterLease.kind, 'missing', 'owner lease must be released after descriptor removal');
  } finally {
    release.resolve();
    await firstReplyPromise?.catch(() => undefined);
    await host.stop();
  }
});

test('Drain deadline expiration aborts in-flight handler AbortSignal only after deadline passes', async () => {
  const started = deferred();
  let capturedSignal;
  let abortedAtMs;

  class CaptureSignalFilter {
    async invoke(_context, next, signal) {
      capturedSignal = signal;
      return next();
    }
  }

  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-deadline', weight: 100 },
        requestHandlers: [
          {
            packetName: 'HangUntilAbort',
            handler: {
              async handle() {
                started.resolve();
                await new Promise((resolve) => {
                  if (capturedSignal.aborted) {
                    abortedAtMs = performance.now();
                    resolve();
                    return;
                  }
                  capturedSignal.addEventListener(
                    'abort',
                    () => {
                      abortedAtMs = performance.now();
                      resolve();
                    },
                    { once: true }
                  );
                });
                return { aborted: true };
              }
            }
          }
        ]
      }
    },
    filters: [CaptureSignalFilter]
  });

  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  await host.start();
  try {
    const router = host.channelRuntime.clientServerServerSocket('orders');
    const endpoint = router.lastEndpoint;

    const reqPromise = sendDirectRawRequest(
      endpoint,
      'orders',
      'HangUntilAbort',
      {},
      'corr-deadline-1'
    ).catch(() => undefined);
    await started.promise;

    const shutdownStartedAt = performance.now();
    const shutdownPromise = host.shutdown({ deadlineMs: 180 });

    // Early inside the deadline window: signal must NOT be aborted yet.
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(capturedSignal.aborted, false, 'signal must not abort before deadline expires');

    const termination = await shutdownPromise;
    await reqPromise;

    assert.equal(capturedSignal.aborted, true, 'signal must abort once deadline expires');
    assert.ok(abortedAtMs !== undefined && abortedAtMs - shutdownStartedAt >= 130);
    assert.equal(
      termination.outcome,
      framework.ZLinkFrameworkTerminationOutcome.ForceStopped
    );
    assert.equal(
      termination.reason,
      framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
    );
  } finally {
    await host.stop();
  }
});

test('Arriving request during drain receives Rejected, and after server queue stops receives ShuttingDown', async () => {
  const {
    ZLinkChannelSocketRegistry
  } = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9500',
    peerWeight: 100,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-reject-kind', weight: 100 },
        requestHandlers: [{ packetName: 'Ping', handler: { handle: () => ({ ok: true }) } }]
      }
    }
  });
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createRouterSocket: () => fakeRouter },
    {}
  );
  sockets.channelRouter('orders');

  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: new ZLinkDispatchErrorReporter(),
    isAcceptingWork: () => sockets.isClientServerServerAcceptingWork('orders'),
    rejectionErrorKind: () => sockets.clientServerServerRejectionKind(),
    handlers: new Map([
      ['Ping', { handler: { handle: () => ({ ok: true }) } }]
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
  const dispatchOnce = async (correlationId) => {
    const requestParts = encodeChannelEnvelopeParts(
      1,
      'orders',
      'Ping',
      {},
      undefined,
      undefined,
      undefined,
      correlationId,
      false,
      undefined,
      'record'
    );
    try {
      await dispatcher.dispatch(
        { parts: requestParts, routingId: 'client-1', replyToken: `tok-${correlationId}` },
        router
      );
    } finally {
      closeMessages(requestParts);
    }
  };

  // Phase 1: Drain -> peerWeight=0 and arriving request gets Rejected.
  sockets.beginClientServerServersDrain();
  assert.equal(fakeRouter.peerWeight, 0);
  await dispatchOnce('corr-draining-1');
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

  // Phase 2: Queue stopped -> arriving request gets ShuttingDown.
  sockets.markClientServerServersStopped();
  await dispatchOnce('corr-stopped-1');
  assert.equal(submittedReplies.length, 2);
  try {
    assert.throws(
      () => decodeChannelReply(submittedReplies[1], undefined, undefined, undefined, true),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown &&
        error.origin === 'framework'
    );
  } finally {
    closeMessages(submittedReplies[1]);
  }
  await sockets.dispose();
});

test('M1: requests already queued before drain/fencing complete normally while post-drain/fencing/stopped arrivals are rejected', async () => {
  const {
    ZLinkChannelReceiveLoop,
    ChannelDispatchQueue
  } = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
  const {
    ZLinkChannelSocketRegistry
  } = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
  const {
    ApplicationJobQueue,
    resolveApplicationJobQueueConfiguration
  } = require('../../packages/framework/dist/runtime/host/application-job-queue');

  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-m1', weight: 100 },
        requestHandlers: [{ packetName: 'Work', handler: { handle: () => ({ ok: true }) } }]
      }
    }
  });
  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9911',
    peerWeight: 100,
    lingerMs: 0,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    setReceiveFlowState() {},
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createRouterSocket: () => fakeRouter },
    {}
  );
  sockets.channelRouter('orders');

  const firstStarted = deferred();
  const releaseFirst = deferred();
  const repliesByToken = new Map();
  const executedIds = [];
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: new ZLinkDispatchErrorReporter(),
    isAcceptingWork: () => sockets.isClientServerServerAcceptingWork('orders'),
    rejectionErrorKind: () => sockets.clientServerServerRejectionKind(),
    handlers: new Map([
      [
        'Work',
        {
          handler: {
            async handle(payload) {
              executedIds.push(payload.id);
              if (payload.id === 1) {
                // Requests 2 and 3 were already received and are still sitting in
                // ChannelDispatchQueue when drain begins here.
                sockets.beginClientServerServersDrain();
                firstStarted.resolve();
                await releaseFirst.promise;
              }
              return { handled: payload.id };
            }
          }
        }
      ]
    ])
  });

  const inbound = [];
  let waitResolver;
  const pushRequest = (id) => {
    const parts = encodeChannelEnvelopeParts(
      1,
      'orders',
      'Work',
      { id },
      undefined,
      undefined,
      undefined,
      `corr-m1-${id}`,
      false,
      undefined,
      'record'
    );
    inbound.push({
      parts: [],
      payload: parts[0],
      routingId: 'client-m1',
      replyToken: `tok-${id}`,
      close() {}
    });
    if (waitResolver !== undefined) {
      const resolve = waitResolver;
      waitResolver = undefined;
      resolve(true);
    }
  };

  let recvCount = 0;
  const router = {
    recv() {
      if (inbound.length === 0) return null;
      recvCount += 1;
      return inbound.shift();
    },
    reply(_routingId, replyToken) {
      const buffered = [];
      return {
        message(part) {
          buffered.push(part);
          return this;
        },
        submit() {
          repliesByToken.set(replyToken, buffered);
          return true;
        }
      };
    }
  };
  const poller = {
    wait() {
      return inbound.length > 0;
    },
    async waitForReadable(signal) {
      if (inbound.length > 0) return true;
      if (signal?.aborted) return false;
      return new Promise((resolve) => {
        const onAbort = () => {
          waitResolver = undefined;
          resolve(false);
        };
        signal?.addEventListener('abort', onAbort, { once: true });
        waitResolver = (value) => {
          signal?.removeEventListener('abort', onAbort);
          resolve(value);
        };
      });
    },
    markDrained() {},
    dispose() {}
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
    new ChannelDispatchQueue(),
    undefined,
    undefined,
    () =>
      sockets.isClientServerServerAcceptingWork('orders')
        ? undefined
        : sockets.clientServerServerRejectionKind()
  );
  const loopController = new AbortController();
  const loopDone = loop.run(loopController.signal);

  try {
    // Receive 1, 2, 3 in one receive batch so all 3 are enqueued before dispatch starts.
    // Handler 1 starts drain synchronously while 2 and 3 are still queued in ChannelDispatchQueue.
    pushRequest(1);
    pushRequest(2);
    pushRequest(3);
    await firstStarted.promise;
    await waitUntil(() => recvCount >= 3);

    // Request 4 arrives AFTER drain started.
    pushRequest(4);
    await waitUntil(() => recvCount >= 4);

    // Mark queue stopped before 5 arrives.
    sockets.markClientServerServersStopped();
    pushRequest(5);
    await waitUntil(() => recvCount >= 5);

    // Unblock 1 -> 1, 2, 3 must ALL succeed; 4 must get Rejected; 5 must get ShuttingDown.
    releaseFirst.resolve();
    await waitUntil(() => repliesByToken.size === 5);

    assert.deepEqual(executedIds, [1, 2, 3]);
    for (const id of [1, 2, 3]) {
      const parts = repliesByToken.get(`tok-${id}`);
      try {
        assert.deepEqual(decodeChannelReply(parts, undefined, undefined, undefined, true), {
          handled: id
        });
      } finally {
        closeMessages(parts);
      }
    }
    const r4 = repliesByToken.get('tok-4');
    try {
      assert.throws(
        () => decodeChannelReply(r4, undefined, undefined, undefined, true),
        (err) =>
          err instanceof framework.ZLinkFrameworkException &&
          err.kind === framework.ZLinkFrameworkErrorKind.Rejected
      );
    } finally {
      closeMessages(r4);
    }
    const r5 = repliesByToken.get('tok-5');
    try {
      assert.throws(
        () => decodeChannelReply(r5, undefined, undefined, undefined, true),
        (err) =>
          err instanceof framework.ZLinkFrameworkException &&
          err.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
      );
    } finally {
      closeMessages(r5);
    }
  } finally {
    releaseFirst.resolve();
    loopController.abort();
    await loop.stop();
    await loopDone;
    await sockets.dispose();
  }
});
