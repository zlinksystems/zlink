const {
  mapZLinkRequestReply,
  prepareZLinkRequestReply,
  identityRequestReply
} = require('../../packages/framework/dist/runtime/messaging/request-result');
const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const { ZLinkChannelSocketRegistry } = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  ZLinkChannelDispatchServices
} = require('../../packages/framework/dist/runtime/channels/channel-dispatch-services');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkBackendResultError,
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ApplicationJobReceiveFlowController
} = require('../../packages/framework/dist/runtime/application-jobs/receive-flow-controller');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node');
const {
  bindingRequestReply
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');

function descriptor(owner, overrides = {}) {
  return {
    channelName: 'orders',
    serverRid: 'server-a',
    lifecycleGeneration: 7n,
    descriptorRevision: 1n,
    endpoint: 'tcp://10.0.0.1:9401',
    weight: 100,
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'cluster-a',
    ownerId: owner.token.ownerId,
    leaseGeneration: owner.token.leaseGeneration,
    updatedAt: new Date(0),
    ...overrides
  };
}

function stores(store) {
  return {
    locationStore: store,
    clientServerStore: store,
    peerStore: store,
    spotStore: store,
    actorStore: store,
    routeStore: store,
    ownerLeaseStore: store
  };
}

test('dedicated ClientServer descriptor store fences immutable identity and mutable revision', async () => {
  const store = new internal.ZLinkInMemoryLocationRepository(
    () => new Date(Date.UTC(2026, 6, 23, 0, 0, 0))
  );
  const owner = await store.claimOwnerLease('server-owner', 30_000);
  assert.equal(owner.kind, 'claimed');

  const claimed = await store.updateClientServer(
    descriptor(owner),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(claimed.status, internal.ZLinkLocationWriteStatus.Stored);

  const stale = await store.updateClientServer(
    descriptor(owner, { descriptorRevision: 1n, weight: 50 }),
    internal.ZLinkLocationWriteIntent.Renew
  );
  assert.equal(stale.status, internal.ZLinkLocationWriteStatus.IgnoredStale);

  const renewed = await store.updateClientServer(
    descriptor(owner, { descriptorRevision: 2n, weight: 50 }),
    internal.ZLinkLocationWriteIntent.Renew
  );
  assert.equal(renewed.status, internal.ZLinkLocationWriteStatus.Stored);
  const page = await store.listClientServers('orders', { pageSize: 1 });
  assert.equal(page.items.length, 1);
  assert.equal(page.items[0].weight, 50);
  assert.equal(page.items[0].descriptorRevision, 2n);

  assert.equal(
    await store.removeClientServer({ channelName: 'orders', serverRid: 'server-a' }, owner.token),
    internal.ZLinkLocationWriteStatus.Stored
  );
  assert.equal((await store.listClientServers('orders')).items.length, 0);
});

test('automatic ClientServer startup requires the minimal Location Store provider SPI', () => {
  assert.throws(
    () =>
      internal.createFrameworkRegistration({
        channels: { orders: { client: { manualConnections: [] } } },
        locations: { storeInstance: {} }
      }),
    /Location Store must implement read, write, and scan/
  );
});

test('ClientServer socket identity defaults a wildcard bind to loopback with the concrete port', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: {
          bind: 'tcp://0.0.0.0:0'
        },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const router = {
    nativeInstance: {},
    lastEndpoint: undefined,
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setChannelName() {},
    setRoutingId(value) {
      this.routingId = value;
    },
    bind(endpoint) {
      assert.equal(endpoint, 'tcp://0.0.0.0:0');
      this.lastEndpoint = 'tcp://0.0.0.0:49152';
    },
    connect() {},
    disconnect() {},
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket() {
        return router;
      }
    },
    {}
  );

  const identity = sockets.clientServerServerIdentity('orders');
  assert.equal(identity.endpoint, 'tcp://127.0.0.1:49152');
  assert.equal(identity.serverRid, router.routingId);
  assert.ok(identity.lifecycleGeneration > 0n);
  await sockets.dispose();
});

test('ClientServer pressure applies to Server ROUTER and never to Client DEALER', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://127.0.0.1:9404'] },
        server: { bind: 'tcp://127.0.0.1:0' },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const calls = [];
  const socket = (kind) => ({
    nativeInstance: {},
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setChannelName() {},
    setRoutingId() {},
    bind() {
      calls.push(`${kind}:bind`);
    },
    connect() {},
    disconnect() {},
    async dispose() {
      calls.push(`${kind}:dispose`);
    }
  });
  const dealer = socket('dealer');
  let dealersCreated = 0;
  const router = socket('router');
  router.setReceiveFlowState = (state) => calls.push(`router:flow:${state}`);
  let now = 0;
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    ),
    () => now
  );
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        dealersCreated += 1;
        return dealer;
      },
      createRouterSocket() {
        return router;
      },
      createReadablePoller() {
        return { async dispose() {} };
      }
    },
    {},
    {
      openSocketMonitor() {
        return {
          onEvent() {},
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    },
    undefined,
    queue
  );

  sockets.startManualClientServerConnections();
  sockets.channelRouter('orders');
  assert.equal(dealersCreated, 1);
  assert.equal('setReceiveFlowState' in dealer, false);
  assert.deepEqual(
    calls.filter((call) => call.startsWith('router:')),
    ['router:flow:0', 'router:bind']
  );
  const permits = [];
  for (let index = 0; index < 4; index += 1) permits.push(queue.takeResident('remote'));
  for (const permit of [...permits]) permit.markApplicationQueued(0);
  assert.deepEqual(
    calls.filter((call) => call.startsWith('dealer:flow:')),
    []
  );
  assert.equal(calls.at(-1), 'router:flow:1');
  permits.pop().releaseAfterInternalProcessing();
  assert.equal(queue.pressureState(), 'paused');
  permits.pop().releaseAfterInternalProcessing();
  assert.equal(queue.pressureState(), 'running');
  assert.equal(calls.at(-1), 'router:flow:0');
  for (const permit of permits) permit.releaseAfterInternalProcessing();

  await sockets.dispose();
  const callCountAfterDispose = calls.length;
  const afterDispose = [];
  for (let index = 0; index < 4; index += 1) afterDispose.push(queue.takeResident('remote'));
  for (const permit of afterDispose) permit.markApplicationQueued(0);
  assert.equal(calls.length, callCountAfterDispose);
  for (const permit of afterDispose) permit.releaseAfterInternalProcessing();
});

test('queue-owned receive-flow transitions serialize reentrant listeners without duplicate native calls', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:9490' },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      },
      payments: {
        server: { bind: 'tcp://127.0.0.1:9491' },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const calls = [];
  const permits = [];
  let releaseDuringPause = true;
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    )
  );
  const router = (kind, reentrant) => ({
    nativeInstance: {},
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setReceiveFlowState(state) {
      calls.push(`${kind}:${state}`);
      if (reentrant && state === 1 && releaseDuringPause) {
        releaseDuringPause = false;
        permits.shift().releaseAfterInternalProcessing();
        permits.shift().releaseAfterInternalProcessing();
      }
    },
    setChannelName() {},
    setRoutingId() {},
    bind() {},
    connect() {},
    disconnect() {},
    async dispose() {}
  });
  const routers = [router('orders', true), router('payments', false)];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket() {
        return routers.shift();
      }
    },
    {},
    undefined,
    undefined,
    queue
  );
  sockets.channelRouter('orders');
  sockets.channelRouter('payments');
  for (let index = 0; index < 4; index += 1) permits.push(queue.takeResident('remote'));
  for (const permit of [...permits]) permit.markApplicationQueued(0);

  assert.equal(queue.pressureState(), 'running');
  assert.deepEqual(calls, ['orders:0', 'payments:0', 'orders:1', 'orders:0']);

  for (const permit of permits) permit.releaseAfterInternalProcessing();
  assert.deepEqual(calls, ['orders:0', 'payments:0', 'orders:1', 'orders:0']);
  await sockets.dispose();
});

test('initial receive-flow configuration failures are counted and prevent socket exposure', () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:9401' },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 5n }, () => 1n)
  );
  const failures = [];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket() {
        return {
          nativeInstance: {},
          setReceiveFlowState() {
            throw new Error('flow config failed');
          },
          async dispose() {}
        };
      }
    },
    {},
    undefined,
    (error) => failures.push(error),
    queue
  );
  assert.throws(() => sockets.channelRouter('orders'), /flow config failed/);
  assert.equal(queue.snapshot().flowStateConfigFailureCount, 1n);
  assert.deepEqual(
    failures.map((error) => error.message),
    ['flow config failed']
  );
});

test('receive-flow controller fences reentrant disposal during initial state apply', () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 5n }, () => 1n)
  );
  const controller = new ApplicationJobReceiveFlowController(queue, (state) =>
    state === 'paused' ? 1 : 0
  );
  let calls = 0;
  const target = {
    setReceiveFlowState() {
      calls += 1;
      controller.dispose();
    }
  };

  assert.throws(() => controller.register(target), /controller is disposed/);
  assert.equal(calls, 1);
  assert.throws(() => controller.register(target), /controller is disposed/);
  assert.equal(queue.snapshot().flowStateConfigFailureCount, 0n);
});

test('RouteMesh ROUTER receives current absolute pressure before connect and bind', async () => {
  const registration = internal.createFrameworkRegistration({
    routeChannels: [
      {
        routerChannelId: 'play.route',
        bind: 'tcp://127.0.0.1:9402',
        manualConnections: ['tcp://127.0.0.1:9403']
      }
    ]
  });
  const calls = [];
  const router = {
    nativeInstance: {},
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setReceiveFlowState(state) {
      calls.push(`flow:${state}`);
    },
    setChannelName() {},
    setRoutingId() {},
    setProbe() {},
    connect() {
      calls.push('connect');
    },
    bind() {
      calls.push('bind');
    },
    async dispose() {
      calls.push('dispose');
    }
  };
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    )
  );
  const permits = [];
  for (let index = 0; index < 4; index += 1) permits.push(queue.takeResident('remote'));
  for (const permit of [...permits]) permit.markApplicationQueued(0);
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket() {
        return router;
      }
    },
    {},
    undefined,
    undefined,
    queue
  );
  sockets.routeRouter('play.route');
  assert.deepEqual(calls.slice(0, 3), ['flow:1', 'connect', 'bind']);
  permits.pop().releaseAfterInternalProcessing();
  permits.pop().releaseAfterInternalProcessing();
  assert.equal(calls.at(-1), 'flow:0');
  for (const permit of permits) permit.releaseAfterInternalProcessing();
  await sockets.dispose();
});

test('same-process ClientServer uses local bound endpoint without a Location Store', async () => {
  const createLocal = (weight) => {
    const registration = internal.createFrameworkRegistration({
      channels: {
        orders: {
          client: { manualConnections: [] },
          server: { bind: 'tcp://0.0.0.0:0', advertiseHost: '127.0.0.1', weight },
          sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
        }
      }
    });
    const router = {
      ...fakeDealer('local-router'),
      bind() {
        this.lastEndpoint = 'tcp://0.0.0.0:49152';
      }
    };
    const dealer = fakeDealer('local-dealer');
    let dealerMonitor;
    dealer.connect = (endpoint) => {
      dealer.connected = endpoint;
    };
    dealer.attemptState = zlink.ConnectionAttemptState.Connecting;
    dealer.connectionAttemptsSnapshot = () => [
      { endpoint: dealer.connected, state: dealer.attemptState }
    ];
    const sockets = new ZLinkChannelSocketRegistry(
      registration,
      {
        createRouterSocket() {
          return router;
        },
        createDealerSocket() {
          return dealer;
        },
        createReadablePoller() {
          return readyPoller();
        }
      },
      {},
      {
        openSocketMonitor(socket) {
          return {
            nativeInstance: {},
            onEvent(handler) {
              if (socket === dealer) dealerMonitor = handler;
            },
            drain() {
              return 0;
            },
            async dispose() {}
          };
        }
      }
    );
    sockets.startLocalClientServerConnections();
    return { sockets, dealer, dealerMonitor };
  };

  for (const [weight, expectedReady] of [
    [75, true],
    [0, false]
  ]) {
    const local = createLocal(weight);
    const identity = local.sockets.clientServerServerIdentity('orders');
    assert.equal(local.dealer.connected, identity.endpoint);
    assert.equal(local.sockets.clientDealerForOutbound('orders'), local.dealer);

    // Before DEALER observes ConnectionReady, ClientAndServer must not report ready from local config alone.
    assert.equal(local.sockets.clientServerActiveTargets('orders').length, 0);

    local.dealer.attemptState = zlink.ConnectionAttemptState.Connected;
    local.dealerMonitor({
      nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
      routingId: identity.serverRid,
      remoteAddr: identity.endpoint,
      localAddr: '',
      value: 1n,
      readyEdge: true,
      connectionId: 1n
    });
    local.dealerMonitor({
      nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
      routingId: identity.serverRid,
      remoteAddr: identity.endpoint,
      localAddr: '',
      value: BigInt(weight),
      connectionId: 1n
    });
    const projection = new internal.ZLinkClientServerRuntimeProjection(
      () => ({
        clientServerTopology: (name) => ({
          localRole: 'clientAndServer',
          descriptors: local.sockets.clientServerActiveTargets(name)
        }),
        observeClientServerTopology() {
          return () => {};
        }
      }),
      () => framework.ZLinkFrameworkRuntimeState.Serving
    );
    const status = projection.snapshot('orders');
    assert.equal(status.readyTargetCount, 1);
    assert.equal(status.isReady, expectedReady);
    await local.sockets.dispose();
  }
});

test('ClientServer creation cleanup retains only the failed dealer', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const dealer = fakeDealer('monitor-failure');
  let dealerDisposed = false;
  let dealerCloseAttempts = 0;
  const closeFailure = new Error('first startup close failed');
  dealer.dispose = async () => {
    if (++dealerCloseAttempts === 1) throw closeFailure;
    dealerDisposed = true;
  };
  const reported = [];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        return dealer;
      },
      createReadablePoller() {
        return readyPoller();
      }
    },
    {},
    {
      openSocketMonitor() {
        throw new Error('monitor setup failed');
      }
    },
    (error) => reported.push(error)
  );

  assert.throws(() => sockets.clientDealer('orders'), /monitor setup failed/);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(reported, [closeFailure]);
  assert.equal(dealerDisposed, false);
  await sockets.dispose();
  assert.equal(dealerDisposed, true);
  assert.equal(dealerCloseAttempts, 2);
});

async function automaticServerFixture() {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const runtime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'local-owner'
  });
  await runtime.start('host-a');
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://0.0.0.0:0', advertiseHost: 'orders.internal', weight: 75 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const dealerCalls = [];
  const sockets = {
    serverWeight: 75,
    clientServerServerIdentity() {
      return {
        serverRid: 'server-a',
        lifecycleGeneration: 11n,
        endpoint: 'tcp://orders.internal:49152'
      };
    },
    clientDealer() {
      return {
        connect(endpoint) {
          dealerCalls.push(`connect:${endpoint}`);
        },
        disconnect(endpoint) {
          dealerCalls.push(`disconnect:${endpoint}`);
        }
      };
    },
    clientServerServerWeight() {
      return this.serverWeight;
    },
    setClientServerServerDescriptor() {},
    setClientServerServersFenced() {}
  };
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    runtime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );

  return { store, runtime, discovery, dealerCalls, sockets };
}

test(
  'ClientServer stop removes a server even when its claim is still returning',
  { timeout: 3000 },
  async () => {
    const { store, runtime, discovery } = await automaticServerFixture();
    const update = store.updateClientServer.bind(store);
    const entered = deferred();
    const release = deferred();
    store.updateClientServer = async (...args) => {
      store.updateClientServer = update;
      const result = await update(...args);
      entered.resolve();
      await release.promise;
      return result;
    };
    try {
      const starting = discovery.start();
      await entered.promise;
      const stopping = discovery.stop();
      release.resolve();
      await Promise.all([starting, stopping]);
      assert.deepEqual((await store.listClientServers('orders')).items, []);
    } finally {
      await discovery.stop();
      await runtime.stop();
    }
  }
);

test('ClientServer server publishes its concrete endpoint then drains and removes its descriptor', async () => {
  const { store, runtime, discovery, dealerCalls, sockets } = await automaticServerFixture();
  await discovery.start();
  const published = await store.listClientServers('orders');
  assert.equal(published.items.length, 1);
  assert.equal(published.items[0].endpoint, 'tcp://orders.internal:49152');
  assert.equal(published.items[0].serverRid, 'server-a');
  assert.equal(published.items[0].lifecycleGeneration, 11n);
  assert.deepEqual(dealerCalls, []);

  sockets.serverWeight = 25;
  await discovery.tick();
  const reweighted = await store.listClientServers('orders');
  assert.equal(reweighted.items[0].weight, 25);
  assert.equal(reweighted.items[0].descriptorRevision, 2n);
  await discovery.tick();
  assert.equal((await store.listClientServers('orders')).items[0].descriptorRevision, 2n);

  await discovery.stop();
  assert.equal((await store.listClientServers('orders')).items.length, 0);
  await runtime.stop();
});

test('same-process ClientServer Server is discovered through the normal DEALER transport', async () => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const runtime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'local-owner'
  });
  await runtime.start('local-host');
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [] },
        server: { bind: 'tcp://0.0.0.0:0', advertiseHost: '127.0.0.1', weight: 75 },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const sockets = automaticClientServerSockets();
  sockets.clientServerServerIdentity = () => ({
    serverRid: 'local-server',
    lifecycleGeneration: 11n,
    endpoint: 'tcp://127.0.0.1:49152'
  });
  sockets.clientServerServerSocket = () => ({ peerWeight: 75 });
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    runtime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );

  await discovery.start();
  assert.deepEqual(sockets.calls, ['connect:tcp://127.0.0.1:49152']);
  const published = (await store.listClientServers('orders')).items[0];
  assert.equal(published.ownerId, 'local-owner');
  assert.equal(discovery.activeTargets('orders')[0].serverRid, 'local-server');

  await discovery.stop();
  await runtime.stop();
});

test('automatic ClientServer client reconciles dedicated server descriptors by RID and lifecycle', async () => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
  assert.equal(remoteOwner.kind, 'claimed');
  await store.updateClientServer(
    descriptor(remoteOwner),
    internal.ZLinkLocationWriteIntent.NewClaim
  );

  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const sockets = automaticClientServerSockets();
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    localRuntime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );

  await discovery.start();
  assert.deepEqual(sockets.calls, ['connect:tcp://10.0.0.1:9401']);
  assert.equal(discovery.activeTargets('orders')[0].lifecycleGeneration, 7n);

  await store.updateClientServer(
    descriptor(remoteOwner, {
      descriptorRevision: 2n,
      endpoint: 'tcp://10.0.0.2:9401'
    }),
    internal.ZLinkLocationWriteIntent.Renew
  );
  // Endpoint is immutable in one lifecycle, so the store fences the mutation.
  await discovery.tick();
  assert.deepEqual(sockets.calls, ['connect:tcp://10.0.0.1:9401']);

  await store.removeClientServer(
    { channelName: 'orders', serverRid: 'server-a' },
    remoteOwner.token
  );
  await discovery.tick();
  assert.deepEqual(sockets.calls, [
    'connect:tcp://10.0.0.1:9401',
    'disconnect:tcp://10.0.0.1:9401'
  ]);

  await discovery.stop();
  await localRuntime.stop();
});

test('ClientServer discovery defers removals after Store recovery for one owner lease TTL', async () => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
  assert.equal(remoteOwner.kind, 'claimed');
  await store.updateClientServer(
    descriptor(remoteOwner),
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const sockets = automaticClientServerSockets();
  let nowMs = 0;
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    localRuntime,
    stores(store),
    { pollingIntervalMs: 60_000, ownerLeaseTtlMs: 30_000 },
    () => nowMs
  );
  await discovery.start();
  const originalList = store.listClientServers.bind(store);
  store.listClientServers = async () => {
    throw new Error('store-offline');
  };
  await assert.rejects(() => discovery.tick(), /store-offline/);
  assert.equal(
    await store.removeClientServer(
      { channelName: 'orders', serverRid: 'server-a' },
      remoteOwner.token
    ),
    internal.ZLinkLocationWriteStatus.Stored
  );
  const newDescriptor = descriptor(remoteOwner, {
    serverRid: 'server-b',
    endpoint: 'tcp://10.0.0.2:9401'
  });
  await store.updateClientServer(newDescriptor, internal.ZLinkLocationWriteIntent.NewClaim);
  assert.deepEqual(
    (await originalList('orders')).items.map((row) => row.serverRid),
    ['server-b'],
    'the Store has lost the prior row while recovery is deferred'
  );
  store.listClientServers = originalList;
  await discovery.tick();
  assert.equal(
    discovery.activeTargets('orders').length,
    2,
    'a new target connects while the prior target is retained'
  );
  assert.deepEqual(
    discovery
      .activeTargets('orders')
      .map((target) => target.serverRid)
      .sort(),
    ['server-a', 'server-b'],
    'recovery retains the missing prior row and adds the new row'
  );
  assert.ok(sockets.calls.includes('connect:tcp://10.0.0.2:9401'));

  // Start a full-list scan before TTL and let it finish after TTL: its start time
  // must decide whether it can remove the old endpoint.
  nowMs = 29_999;
  store.listClientServers = async () => {
    nowMs = 30_001;
    return { items: [], continuationToken: undefined };
  };
  await discovery.tick();
  assert.equal(
    discovery.activeTargets('orders').length,
    2,
    'a scan crossing the TTL boundary retains the prior list'
  );

  // A Store failure after recovery restarts the defer period from the next success.
  store.listClientServers = async () => {
    throw new Error('store-offline-again');
  };
  await assert.rejects(() => discovery.tick(), /store-offline-again/);
  nowMs = 31_000;
  store.listClientServers = async () => ({ items: [], continuationToken: undefined });
  await discovery.tick();
  // This scan is after the first recovery deadline (30s) but before the second (61s).
  nowMs = 40_000;
  await discovery.tick();
  assert.equal(
    discovery.activeTargets('orders').length,
    2,
    'recovery after a second outage starts a fresh TTL'
  );
  nowMs = 61_000;
  await discovery.tick();
  assert.equal(
    discovery.activeTargets('orders').length,
    0,
    'a scan started after the refreshed TTL applies §7 removal'
  );
  await discovery.stop();
  await localRuntime.stop();
});

test('ClientServer removes a nonzero-weight target when only its owner lease expires', async () => {
  let storeNowMs = Date.UTC(2026, 6, 23, 0, 0, 0);
  const store = new internal.ZLinkInMemoryLocationRepository(() => new Date(storeNowMs));
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
  assert.equal(remoteOwner.kind, 'claimed');
  const row = descriptor(remoteOwner);
  await store.updateClientServer(row, internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const sockets = automaticClientServerSockets();
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    localRuntime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );
  await discovery.start();
  storeNowMs += 30_001;
  await discovery.tick();
  assert.equal(
    (await store.listClientServers('orders')).items.length,
    1,
    'the descriptor row remains in Store'
  );
  assert.deepEqual(
    sockets.calls,
    ['connect:tcp://10.0.0.1:9401', 'disconnect:tcp://10.0.0.1:9401'],
    'only the expired owner lease removes the still-published endpoint'
  );
  await discovery.stop();
  await localRuntime.stop();
});

test('ClientServer recovery grace starts independently for each channel', async () => {
  let nowMs = 0;
  const store = new internal.ZLinkInMemoryLocationRepository(
    () => new Date(Date.UTC(2026, 6, 23) + nowMs)
  );
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 90_000);
  assert.equal(remoteOwner.kind, 'claimed');
  const rowA = descriptor(remoteOwner, {
    channelName: 'orders-a',
    serverRid: 'server-a',
    endpoint: 'tcp://10.0.0.1:9401'
  });
  const rowB = descriptor(remoteOwner, {
    channelName: 'orders-b',
    serverRid: 'server-b',
    endpoint: 'tcp://10.0.0.2:9401'
  });
  await store.updateClientServer(rowA, internal.ZLinkLocationWriteIntent.NewClaim);
  await store.updateClientServer(rowB, internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: {
      'orders-a': { client: { manualConnections: [] } },
      'orders-b': { client: { manualConnections: [] } }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const sockets = automaticClientServerSockets();
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    localRuntime,
    stores(store),
    { pollingIntervalMs: 60_000, ownerLeaseTtlMs: 30_000 },
    () => nowMs
  );
  await discovery.start();
  await store.removeClientServer(
    { channelName: 'orders-a', serverRid: 'server-a' },
    remoteOwner.token
  );
  await store.removeClientServer(
    { channelName: 'orders-b', serverRid: 'server-b' },
    remoteOwner.token
  );
  const originalList = store.listClientServers.bind(store);
  store.listClientServers = async () => {
    throw new Error('both-channels-offline');
  };
  await assert.rejects(() => discovery.tick(), /both-channels-offline/);

  store.listClientServers = async (channelName, page, signal) => {
    if (channelName === 'orders-b') throw new Error('channel-b-still-offline');
    return originalList(channelName, page, signal);
  };
  await assert.rejects(() => discovery.tick(), /channel-b-still-offline/);
  nowMs = 25_000;
  store.listClientServers = originalList;
  await discovery.tick();
  nowMs = 31_000;
  await discovery.tick();
  assert.equal(
    discovery.activeTargets('orders-a').length,
    0,
    'channel A expires from its own recovery time'
  );
  assert.equal(
    discovery.activeTargets('orders-b').length,
    1,
    'channel B retains its target through its later recovery TTL'
  );
  nowMs = 55_000;
  await discovery.tick();
  assert.equal(
    discovery.activeTargets('orders-b').length,
    0,
    'channel B removes after its own TTL and a later scan'
  );
  await discovery.stop();
  await localRuntime.stop();
});

test('periodic ClientServer discovery failures remain observable on location runtime status', async () => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const runtime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await runtime.start('client-host');
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    automaticClientServerSockets(),
    runtime,
    stores(store),
    { pollingIntervalMs: 1 }
  );
  await discovery.start();
  const originalList = store.listClientServers.bind(store);
  store.listClientServers = async () => {
    throw new Error('client-server-store-unavailable');
  };
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.match((await runtime.getStatus()).lastError, /client-server-store-unavailable/);
  store.listClientServers = originalList;
  await discovery.stop();
  await runtime.stop();
});

function readyWaitSockets(requestTimeoutMs, sendTimeoutMs) {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://10.0.0.1:9401'], sendTimeoutMs },
        requestTimeoutMs
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const dealer = fakeDealer('dealer-0');
  const created = [];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        created.push(dealer);
        return dealer;
      },
      createReadablePoller() {
        return readyPoller();
      }
    },
    {},
    {
      openSocketMonitor() {
        return {
          nativeInstance: {},
          onEvent() {},
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    }
  );
  sockets.startManualClientServerConnections();
  return { sockets, dealer, created, registration };
}

function readyWaitClient(t, channelTimeoutMs = 60_000, sendTimeoutMs) {
  const fixture = readyWaitSockets(channelTimeoutMs, sendTimeoutMs);
  const outbound = new ZLinkChannelOutboundOperations(
    fixture.sockets,
    { serializers: fixture.registration.messageSerializers },
    new ZLinkChannelDispatchServices(fixture.registration)
  );
  const client = new internal.DefaultZLinkChannelClient(fixture.registration, {
    request(...args) {
      return prepareZLinkRequestReply(outbound.request(...args), identityRequestReply);
    }
  });
  class Lookup {
    id = 1;
  }
  t.after(() => fixture.sockets.dispose());
  return {
    ...fixture,
    request: (timeoutMs) =>
      client.requestToChannel('orders', new Lookup()).timeout(timeoutMs).submit(t.signal)
  };
}

test('ClientServer request readiness is bounded by its whole request budget', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  t.after(() => t.mock.timers.runAll());
  t.mock.method(performance, 'now', () => Date.now());
  const { request, dealer } = readyWaitClient(t);
  dealer.submitRequest = () => ({
    result: zlink.SubmitResult.Backpressured,
    admitted: new Promise(() => {}),
    reply: new Promise(() => {})
  });
  const pending = request(5);
  const terminal = assert.rejects(pending, {
    kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  });
  t.mock.timers.tick(5);
  await terminal;
});

test('ClientServer readiness reduces the outbound request budget without moving the wire deadline', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  t.mock.method(Date, 'now', () => 1000 + now);
  const { request, dealer } = readyWaitClient(t);
  let releaseAdmission;
  let releaseReply;
  let submittedTimeoutMs;
  let capturedParts;
  dealer.submitRequest = (payload, timeoutMs) => {
    submittedTimeoutMs = timeoutMs;
    capturedParts = Array.isArray(payload) ? payload : [payload];
    return {
      result: zlink.SubmitResult.Backpressured,
      admitted: new Promise((resolve) => {
        releaseAdmission = resolve;
      }),
      reply: new Promise((resolve) => {
        releaseReply = resolve;
      })
    };
  };
  const pending = request(50);
  now = 20;
  t.mock.timers.tick(20);
  releaseAdmission();
  const messages = capturedParts.map((part) => zlink.Message.from(part));
  try {
    const header = channelEnvelope.decodeChannelHeader(messages, true, true);
    assert.equal(header.deadline, new Date(1050).toISOString());
    releaseReply(
      channelEnvelope
        .encodeChannelReplyParts(header, { found: true }, undefined, 'record')
        .map((part) => zlink.Message.from(part))
    );
  } finally {
    channelEnvelope.closeMessages(messages);
  }
  assert.deepEqual(await pending, { found: true });
  assert.equal(submittedTimeoutMs, 50);
});

test('ClientServer request uses the remaining reply budget and finishes once', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const { request, dealer } = readyWaitClient(t);
  let attempts = 0;
  let releaseAdmission;
  dealer.submitRequest = (_payload, timeoutMs) => {
    attempts += 1;
    assert.equal(timeoutMs, 50);
    return {
      result: zlink.SubmitResult.Backpressured,
      admitted: new Promise((resolve) => {
        releaseAdmission = resolve;
      }),
      reply: new Promise((_resolve, reject) => {
        setTimeout(
          () => reject(new ZLinkBackendResultError('request', RequestResult.TimedOut)),
          timeoutMs + 10
        );
      })
    };
  };
  const pending = request(50);
  const terminal = assert.rejects(pending, {
    kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  });
  now = 20;
  t.mock.timers.tick(20);
  releaseAdmission();
  let settled = false;
  pending.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    }
  );
  now = 49;
  t.mock.timers.tick(29);
  await Promise.resolve();
  assert.equal(settled, false);
  now = 50;
  t.mock.timers.tick(1);
  await terminal;
  assert.equal(attempts, 1);
});

for (const sendTimeoutMs of [undefined, 75]) {
  test(`classic fanout PUB exposes creation send timeout ${sendTimeoutMs ?? 'default'}`, async () => {
    const registration = internal.createFrameworkRegistration({
      channels: { events: { sendTimeoutMs, publisher: { bind: 'tcp://127.0.0.1:0' } } }
    });
    const adapter = new ZLinkNodeBackendAdapterFactory().createChannelAdapter();
    const context = adapter.createContext();
    const sockets = new ZLinkChannelSocketRegistry(registration, adapter, context);
    try {
      const publisher = sockets.publisher('events');
      assert.equal(publisher.sendTimeoutMs, sendTimeoutMs ?? 1_000);
      assert.equal(sockets.publisher('events'), publisher);
      assert.equal(publisher.sendTimeoutMs, sendTimeoutMs ?? 1_000);
    } finally {
      await sockets.dispose();
      await context.dispose();
    }
  });
}

test('ClientServer outbound readiness stays pending for send and request keeps its budget', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] }, requestTimeoutMs: 5 } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  let rejectPendingSend;
  const dealer = fakeDealer('pending-dealer');
  dealer.submitSend = () => ({
    result: zlink.SubmitResult.Backpressured,
    admitted: new Promise((_resolve, reject) => {
      rejectPendingSend = reject;
    })
  });
  dealer.submitRequest = () => ({
    result: zlink.SubmitResult.Backpressured,
    admitted: new Promise(() => {}),
    reply: new Promise(() => {})
  });
  dealer.dispose = async () => {
    rejectPendingSend?.(
      new framework.ZLinkFrameworkException(
        framework.ZLinkFrameworkErrorKind.ShuttingDown,
        'Dealer closed during shutdown.'
      )
    );
  };
  const manager = new internal.ZLinkChannelRuntimeManager(
    registration,
    {
      createDealerSocket() {
        return dealer;
      }
    },
    { nativeInstance: {}, shutdown() {}, async dispose() {} }
  );
  const send = manager.send('orders', 'Notice', { id: 1 });
  const shutdown = assert.rejects(send, { kind: framework.ZLinkFrameworkErrorKind.ShuttingDown });
  try {
    await assert.rejects(
      () => mapZLinkRequestReply(manager.request('orders', 'Lookup', { id: 1 }, 5)),
      { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded }
    );
    await manager.dispose();
    await shutdown;
  } finally {
    await manager.dispose();
  }
});

test('ClientServer outbound reports a missing Client role as NotConfigured', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'inproc://orders' },
        sendHandlers: [{ packetName: 'Notice', handler: { handle() {} } }]
      }
    }
  });
  const manager = new internal.ZLinkChannelRuntimeManager(
    registration,
    {},
    { nativeInstance: {}, shutdown() {}, async dispose() {} }
  );

  await assert.rejects(
    () => manager.send('orders', 'Notice', { id: 1 }),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.NotConfigured
  );
  await assert.rejects(
    () => mapZLinkRequestReply(manager.request('orders', 'Lookup', { id: 1 }, 60)),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.NotConfigured
  );
  await manager.dispose();
});

function automaticClientServerSockets() {
  const byChannel = new Map();
  const connected = new Map();
  const calls = [];
  return {
    calls,
    replaceAutomaticClientServerDescriptors(channelName, descriptors) {
      const nextMap = new Map();
      for (const item of descriptors) {
        nextMap.set(item.endpoint, item);
      }
      byChannel.set(channelName, [...nextMap.values()]);
      let endpoints = connected.get(channelName);
      if (endpoints === undefined) {
        endpoints = new Set();
        connected.set(channelName, endpoints);
      }
      for (const endpoint of nextMap.keys()) {
        if (!endpoints.has(endpoint)) {
          endpoints.add(endpoint);
          calls.push(`connect:${endpoint}`);
        }
      }
      for (const endpoint of [...endpoints]) {
        if (!nextMap.has(endpoint)) {
          endpoints.delete(endpoint);
          calls.push(`disconnect:${endpoint}`);
        }
      }
    },
    clearAutomaticClientServerDescriptors(channelName) {
      byChannel.delete(channelName);
      const endpoints = connected.get(channelName);
      if (endpoints !== undefined) {
        for (const endpoint of [...endpoints]) {
          endpoints.delete(endpoint);
          calls.push(`disconnect:${endpoint}`);
        }
      }
    },
    clientServerAutomaticDescriptors(channelName) {
      return byChannel.get(channelName) ?? [];
    },
    setClientServerServerDescriptor() {},
    setClientServerServersFenced() {},
    clientServerServerSocket() {
      return { peerWeight: 100 };
    }
  };
}

function fakeDealer(id) {
  return {
    id,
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
    submitSend() {
      return { result: zlink.SubmitResult.Ok, admitted: Promise.resolve() };
    },
    submitRequest() {
      return {
        result: zlink.SubmitResult.Ok,
        admitted: Promise.resolve(),
        reply: Promise.resolve([])
      };
    },
    async send() {},
    async request() {
      return [];
    },
    recv() {
      return undefined;
    },
    async dispose() {}
  };
}

function readyPoller() {
  let ready = true;
  return {
    wait() {
      return ready;
    },
    waitForReadable() {
      return new Promise((resolve) =>
        setImmediate(() => {
          ready = true;
          resolve(true);
        })
      );
    },
    wake() {},
    markDrained() {
      ready = false;
    },
    dispose() {
      ready = false;
    }
  };
}

test('ClientServer admission and disconnect publish after their facts change', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: ['tcp://10.0.0.1:9401'] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const dealer = fakeDealer('status-source');
  let attemptState = zlink.ConnectionAttemptState.Connecting;
  dealer.connectionAttemptsSnapshot = () => [
    { endpoint: 'tcp://10.0.0.1:9401', state: attemptState }
  ];
  let emit;
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        return dealer;
      },
      createReadablePoller() {
        return readyPoller();
      }
    },
    {},
    {
      openSocketMonitor() {
        return {
          nativeInstance: {},
          onEvent(callback) {
            emit = callback;
          },
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    }
  );
  sockets.startManualClientServerConnections();
  const projection = new internal.ZLinkClientServerRuntimeProjection(() => ({
    clientServerTopology: (name) => ({
      localRole: 'client',
      descriptors: sockets.clientServerActiveTargets(name)
    }),
    observeClientServerTopology(name, callback) {
      const monitor = sockets.clientServerMonitoringSource(name);
      monitor.onChange(callback);
      return () => {
        void monitor.dispose();
      };
    }
  }));
  const first = projection.snapshot('orders');
  assert.equal(first.sequence, 1n);
  const events = projection.observe('orders')[Symbol.asyncIterator]();
  assert.equal((await events.next()).value.status.sequence, 1n);
  let rawReady;
  const raw = sockets.clientServerMonitoringSource('orders');
  raw.onEvent(() => {
    rawReady = sockets.clientServerActiveTargets('orders')[0]?.state;
  });
  attemptState = zlink.ConnectionAttemptState.Connected;
  emit({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 1n,
    readyEdge: true,
    connectionId: 1n
  });
  const admitted = (await events.next()).value.status;
  assert.equal(admitted.sequence, 2n);
  assert.equal(admitted.targets[0].state, framework.ZLinkPeerState.Ready);
  attemptState = zlink.ConnectionAttemptState.AttemptFailed;
  emit({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-a',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 0n,
    connectionId: 1n
  });
  // Core marks the connection row as failed before it raises the event, so no observer sees Ready.
  assert.equal(rawReady, 'disconnected');
  const disconnected = (await events.next()).value.status;
  assert.equal(disconnected.sequence, 3n);
  assert.equal(disconnected.targets[0].state, framework.ZLinkPeerState.NotConnected);
  assert.equal(
    disconnected.targets[0].unavailableReason,
    framework.ZLinkTopologyReason.NoReadyTarget
  );
  attemptState = zlink.ConnectionAttemptState.Connected;
  emit({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 1n,
    readyEdge: true,
    connectionId: 2n
  });
  assert.equal((await events.next()).value.status.sequence, 4n);
  assert.equal(projection.snapshot('orders').sequence, 4n);
  await events.return();
  projection.stopObservers();
  await raw.dispose();
  await sockets.dispose();
});

// Keep the Node 20 runtime matrix green without depending on
// Promise.withResolvers; that arrived in Node 22.
function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function clientDiscoveryFixture(t) {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const provider = stores(store);
  const local = new internal.ZLinkLocationRuntime({ stores: provider, ownerId: 'client-owner' });
  await local.start('client-host');
  t.after(() => local.stop());
  const owner = await store.claimOwnerLease('remote-owner', 30_000);
  await store.updateClientServer(descriptor(owner), internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const calls = [];
  const sockets = automaticClientServerSockets();
  const replace = sockets.replaceAutomaticClientServerDescriptors.bind(sockets);
  sockets.replaceAutomaticClientServerDescriptors = (channelName, descriptors) => {
    calls.push(descriptors.map((item) => item.serverRid));
    replace(channelName, descriptors);
  };
  let listCalls = 0;
  const originalList = store.listClientServers.bind(store);
  store.listClientServers = async (...args) => {
    listCalls += 1;
    return originalList(...args);
  };
  const runtime = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    local,
    provider,
    { pollingIntervalMs: 60_000 }
  );
  t.after(() => runtime.stop());
  return { runtime, store, owner, calls, listCallCount: () => listCalls };
}

function pauseNextListing(store) {
  const list = store.listClientServers.bind(store);
  const entered = deferred();
  const pending = deferred();
  store.listClientServers = async (...args) => {
    store.listClientServers = list;
    const page = await list(...args);
    entered.resolve(page);
    return pending.promise;
  };
  return { entered, pending };
}

test('client-server ignores discovery completing after stop', { timeout: 3000 }, async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { runtime, store, calls, listCallCount } = await clientDiscoveryFixture(t);
  const { entered, pending } = pauseNextListing(store);
  const starting = runtime.start();
  const page = await entered.promise;
  await runtime.stop();
  pending.resolve(page);
  await starting;
  assert.deepEqual(calls, []);
  const callsBeforeTick = listCallCount();
  t.mock.timers.tick(60_000);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(listCallCount(), callsBeforeTick);
  assert.deepEqual(calls, []);
});

test(
  'client-server isolates restarted discovery from late success and failure',
  { timeout: 3000 },
  async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const { runtime, store, owner, calls, listCallCount } = await clientDiscoveryFixture(t);
    await runtime.start();
    const success = pauseNextListing(store);
    const oldTick = runtime.tick();
    await success.entered.promise;
    const failure = pauseNextListing(store);
    const failedTick = runtime.tick();
    const page = await failure.entered.promise;
    await runtime.stop();
    await runtime.start();
    calls.length = 0;
    success.pending.resolve({ ...page, items: [] });
    await oldTick;
    failure.pending.reject(new Error('old scan failed'));
    await assert.rejects(failedTick, /old scan failed/);
    assert.deepEqual(calls, []);
    await store.removeClientServer({ channelName: 'orders', serverRid: 'server-a' }, owner.token);
    const callsBeforeTick = listCallCount();
    t.mock.timers.tick(60_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(listCallCount(), callsBeforeTick + 1);
    assert.deepEqual(calls, [[]]);
  }
);
