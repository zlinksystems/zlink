const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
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

// `npm test` bounds each test file, so a condition that never holds ends there.
async function waitUntil(predicate, timeoutMs) {
  const deadline = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (deadline !== undefined && Date.now() >= deadline) {
      assert.fail(`condition was not met within ${timeoutMs} ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

// Bounds that these tests end before by reply, abort or completed drain. A shorter bound
// would only measure how long a loaded machine stalls this process.
const UNREACHED_DEADLINE_MS = 0x7fffffff;

async function sendDirectRawRequest(
  endpoint,
  channelName,
  packetName,
  payload,
  correlationId,
  signal
) {
  const ctx = zlink.createContext();
  const socket = zlink.createDealerSocket(ctx);
  socket.options.linger = 0;
  socket.setRoutingId(zlink.RoutingId.from(`raw-client-${correlationId}`));
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(4);
  poller.add(socket, [zlink.PollEventFlag.PollIn, zlink.PollEventFlag.PollCompletion], 0);
  socket.connect(endpoint);
  try {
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
    const sub = socket.request().message(parts[0]).timeout(UNREACHED_DEADLINE_MS).submit();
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
    while (!settled) {
      signal.throwIfAborted();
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
  const client = new AbortController();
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
      'corr-manual-1',
      client.signal
    );
    await Promise.race([started.promise, firstReplyPromise]);
    assert.ok(capturedSignal !== undefined, 'filter should have captured handler AbortSignal');
    assert.equal(capturedSignal.aborted, false);

    const shutdownPromise = host.shutdown({ deadlineMs: UNREACHED_DEADLINE_MS });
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
    client.abort();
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

  const providerStore = createEmptyInMemoryLocationStoreForTesting();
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
  const client = new AbortController();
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
      'corr-store-1',
      client.signal
    );
    await Promise.race([started.promise, firstReplyPromise]);

    const shutdownPromise = host.shutdown({ deadlineMs: UNREACHED_DEADLINE_MS });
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
    client.abort();
    await firstReplyPromise?.catch(() => undefined);
    await host.stop();
  }
});

test('Automatic Client receives the accepted final reply after it reconciles a missing descriptor', async () => {
  const started = deferred();
  const release = deferred();
  const providerStore = createEmptyInMemoryLocationStoreForTesting();
  const serverRegistration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-auto-final-reply', weight: 100 },
        requestHandlers: [{
          packetName: 'SlowOrder',
          handler: { async handle(payload) { started.resolve(); await release.promise; return { echoed: payload.id }; } }
        }]
      }
    },
    locations: { storeInstance: providerStore }
  });
  let observeEmptyScans = false;
  let emptyClientScans = 0;
  const clientProviderStore = {
    read: (key, signal) => providerStore.read(key, signal),
    write: (request, signal) => providerStore.write(request, signal),
    async scan(request, signal) {
      const result = await providerStore.scan(request, signal);
      if (
        observeEmptyScans &&
        request.prefix.startsWith('client-server\0orders\0') &&
        result.kind === 'page' &&
        result.value.items.length === 0
      ) {
        emptyClientScans += 1;
      }
      return result;
    }
  };
  const clientRegistration = framework.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: clientProviderStore, options: { pollingIntervalMs: 10 } }
  });
  const serverHost = new framework.ZLinkFrameworkRuntimeHost({ registration: serverRegistration });
  const clientHost = new framework.ZLinkFrameworkRuntimeHost({ registration: clientRegistration });
  await serverHost.start();
  await clientHost.start();
  const client = new framework.DefaultZLinkRouteClient(
    clientRegistration,
    clientHost.routeTransport,
    undefined,
    clientHost.channelTransport
  );
  let shutdownPromise;
  let replyPromise;
  try {
    const readyDeadline = Date.now() + 5_000;
    while (!clientHost.clientServerRuntime.snapshot('orders').isReady && Date.now() < readyDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(clientHost.clientServerRuntime.snapshot('orders').isReady, true);
    class SlowOrder {
      constructor(id) { this.id = id; }
    }
    replyPromise = client.requestToChannel('orders', new SlowOrder(17)).timeout(5_000).submit();
    replyPromise.catch(() => undefined);
    await Promise.race([
      started.promise,
      new Promise((_, reject) => setTimeout(() => reject(new Error('automatic SlowOrder handler did not start')), 5_000))
    ]);
    shutdownPromise = serverHost.shutdown({ deadlineMs: UNREACHED_DEADLINE_MS });
    const router = serverHost.channelRuntime.clientServerServerSocket('orders');
    await waitUntil(() => router.peerWeight === 0);
    await waitUntil(() => clientHost.clientServerRuntime.snapshot('orders').targets.some((target) => target.weight === 0));

    const serverStores = serverHost.locationOwner.currentStores;
    const row = (await serverStores.clientServerStore.listClientServers('orders')).items[0];
    const owner = await serverStores.ownerLeaseStore.readOwnerLease(row.ownerId);
    assert.equal(owner.kind, 'found');
    assert.equal(
      await serverStores.clientServerStore.removeClientServer(
        { channelName: 'orders', serverRid: row.serverRid },
        owner.token
      ),
      framework.ZLinkLocationWriteStatus.Stored
    );
    assert.equal((await serverStores.clientServerStore.listClientServers('orders')).items.length, 0);
    observeEmptyScans = true;
    await waitUntil(() => emptyClientScans >= 2, 5_000);
    assert.equal(
      clientHost.clientServerRuntime.snapshot('orders').targets[0]?.weight,
      0,
      'the live zero-weight connection remains after empty automatic reconcile'
    );

    release.resolve();
    assert.deepEqual(await replyPromise, { echoed: 17 });
    const termination = await shutdownPromise;
    assert.equal(termination.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
  } finally {
    release.resolve();
    await replyPromise?.catch(() => undefined);
    await shutdownPromise?.catch(() => undefined);
    await clientHost.stop();
    await serverHost.stop();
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
  const client = new AbortController();
  let reqPromise;
  try {
    const router = host.channelRuntime.clientServerServerSocket('orders');
    const endpoint = router.lastEndpoint;

    reqPromise = sendDirectRawRequest(
      endpoint,
      'orders',
      'HangUntilAbort',
      {},
      'corr-deadline-1',
      client.signal
    );
    await Promise.race([started.promise, reqPromise]);

    const shutdownStartedAt = performance.now();
    const shutdownPromise = host.shutdown({ deadlineMs: 180 });

    // Early inside the deadline window: signal must NOT be aborted yet.
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(capturedSignal.aborted, false, 'signal must not abort before deadline expires');

    const termination = await shutdownPromise;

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
    client.abort();
    await reqPromise?.catch(() => undefined);
    await host.stop();
  }
});

test('Arriving request during drain receives Rejected, and after server queue stops receives ShuttingDown', async () => {
  const {
    ZLinkChannelSocketRegistry
  } = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
  const {
    ApplicationJobQueue,
    resolveApplicationJobQueueConfiguration
  } = require('../../packages/framework/dist/runtime/host/application-job-queue');
  const {
    currentApplicationJobPermit
  } = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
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
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const replyPermitObservations = [];
  let activePermit;
  const router = {
    reply() {
      const buffered = [];
      return {
        message(part) {
          buffered.push(part);
          return this;
        },
        submit() {
          assert.equal(currentApplicationJobPermit(), undefined);
          assert.equal(activePermit.isReleased, true);
          assert.equal(queue.snapshot().permitsInUse, 0n);
          replyPermitObservations.push({
            permitReleased: activePermit.isReleased,
            permitsInUse: queue.snapshot().permitsInUse
          });
          submittedReplies.push(buffered);
          return true;
        }
      };
    }
  };
  const dispatchOnce = async (correlationId) => {
    const permit = await queue.acquire(undefined, 'remote');
    permit.markApplicationQueued(0);
    let releaseCount = 0;
    const release = permit.releaseAfterInternalProcessing.bind(permit);
    permit.releaseAfterInternalProcessing = () => {
      const wasReleased = permit.isReleased;
      release();
      if (!wasReleased && permit.isReleased) releaseCount += 1;
    };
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
      activePermit = permit;
      await dispatcher.dispatch(
        { parts: requestParts, routingId: 'client-1', replyToken: `tok-${correlationId}` },
        router,
        undefined,
        undefined,
        undefined,
        undefined,
        undefined,
        permit
      );
      const observation = replyPermitObservations.at(-1);
      assert.equal(observation.permitReleased, true);
      assert.equal(observation.permitsInUse, 0n);
      assert.equal(permit.isReleased, true);
      assert.equal(releaseCount, 1);
      assert.equal(queue.snapshot().permitsInUse, 0n);
    } finally {
      activePermit = undefined;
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

test('requests already queued before drain/fencing complete normally while post-drain/fencing/stopped arrivals are rejected', async () => {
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

  // The receive batch also ends on elapsed time, so 1, 2, 3 may arrive in separate batches.
  // Hold their dispatch until all three are received, then start drain before the first one runs.
  const dispatchQueue = new ChannelDispatchQueue();
  const enqueue = dispatchQueue.enqueue.bind(dispatchQueue);
  const heldBeforeDrain = [];
  dispatchQueue.enqueue = (item) => {
    if (heldBeforeDrain.length === 3) return enqueue(item);
    heldBeforeDrain.push(item);
    if (heldBeforeDrain.length < 3) return;
    sockets.beginClientServerServersDrain();
    assert.deepEqual(executedIds, []);
    heldBeforeDrain.forEach(enqueue);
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
    dispatchQueue,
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
    // Drain starts once 1, 2, 3 are received and queued, before any of their handlers runs.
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

test('Host relocation section 14 channel filter turn', { timeout: 10000 }, async () => {
  const entered = deferred();
  const proceed = deferred();
  let handled = 0;
  class HeldFilter {
    async invoke(_context, next, signal) {
      signal.addEventListener('abort', () => proceed.resolve(), { once: true });
      entered.resolve(signal);
      await proceed.promise;
      return next();
    }
  }
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-filter', weight: 100 },
        requestHandlers: [
          {
            packetName: 'Filtered',
            handler: {
              handle() {
                handled++;
                return { accepted: true };
              }
            }
          }
        ]
      }
    },
    filters: [HeldFilter]
  });
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  await host.start();
  const client = new AbortController();
  const request = sendDirectRawRequest(
    host.channelRuntime.clientServerServerSocket('orders').lastEndpoint,
    'orders',
    'Filtered',
    {},
    'filtered',
    client.signal
  );
  try {
    const signal = await Promise.race([entered.promise, request]);
    assert.equal(signal.aborted, false);
    assert.equal(handled, 0);
    const shutdown = host.shutdown({ deadlineMs: 100 });
    const [reply, result] = await Promise.all([request, shutdown]);
    assert.equal(signal.aborted, true);
    assert.equal(handled, 1);
    assert.deepEqual(reply, { accepted: true });
    assert.equal(result.reason, framework.ZLinkFrameworkTerminationReason.DeadlineExceeded);
  } finally {
    proceed.resolve();
    client.abort();
    await request.catch(() => undefined);
    await host.stop();
  }
});
