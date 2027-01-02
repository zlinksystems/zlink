const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');
const assert = require('node:assert/strict');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const { ZLinkNodeBackendAdapterFactory } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');
const {
  decodeChannelEnvelope,
  encodeChannelReplyParts,
  closeMessages
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { RecordKind, decodeRecordKind } = require('../../packages/framework/dist/runtime/foundation/record-envelope');

async function waitUntil(predicate, timeoutMs = 5_000, describeFailure) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
  const detail = describeFailure === undefined ? '' : ` (${describeFailure()})`;
  throw new Error(`Timed out waiting for condition.${detail}`);
}

function observeDealer(onCreate) {
  const {
    ZLinkNodeBackendAdapterFactory
  } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');
  const factory = new ZLinkNodeBackendAdapterFactory();
  const adapter = factory.createChannelAdapter();
  const createDealer = adapter.createDealerSocket.bind(adapter);
  adapter.createDealerSocket = (context) => {
    const dealer = createDealer(context);
    onCreate(dealer.nativeInstance, context.nativeInstance);
    return dealer;
  };
  factory.createChannelAdapter = () => adapter;
  return factory;
}

test('Single DEALER connects to multiple raw ROUTERs with zero hello frames and sends 0x02 business records', async () => {
  const ctx = zlink.createContext();
  const r1 = zlink.createRouterSocket(ctx);
  const r2 = zlink.createRouterSocket(ctx);
  r1.options.linger = 0;
  r2.options.linger = 0;
  r1.setRoutingId(zlink.RoutingId.from('raw-srv-1'));
  r2.setRoutingId(zlink.RoutingId.from('raw-srv-2'));
  r1.bind('tcp://127.0.0.1:0');
  r2.bind('tcp://127.0.0.1:0');
  const ep1 = r1.options.lastEndpoint;
  const ep2 = r2.options.lastEndpoint;

  let dealerCreations = 0;
  const countingFactory = observeDealer(() => { dealerCreations += 1; });

  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [ep1, ep2] }
      }
    }
  });
  const host = new framework.ZLinkFrameworkRuntimeHost(
    { registration },
    { backendAdapterFactory: countingFactory }
  );
  await host.start();
  const client = new framework.DefaultZLinkRouteClient(
    registration,
    host.routeTransport,
    undefined,
    host.channelTransport
  );
  let stopReplyLoop = false;
  let serverTask;
  try {
    assert.equal(dealerCreations, 1, 'ClientServer must create exactly one DEALER socket per channel');

    // Wait until both servers are observed ready on the single DEALER.
    await waitUntil(() => host.clientServerRuntime.snapshot('orders').readyTargetCount === 2);

    // Send 4 requests and verify EVERY raw ROUTER receives 0x02 Channel records (never 0x01 hello).
    const recvKinds = [];
    const replyLoop = async () => {
      const received = new zlink.Received();
      const deadline = Date.now() + 4_000;
      let replied = 0;
      try {
        while (!stopReplyLoop && replied < 4 && Date.now() < deadline) {
          for (const [label, router] of [['r1', r1], ['r2', r2]]) {
            if (stopReplyLoop) break;
            if (router.recv(received, zlink.RecvFlags.DontWait)) {
              const firstBytes = received.parts[0].data();
              const kind = decodeRecordKind([], firstBytes);
              recvKinds.push({ label, kind });
              assert.equal(kind, 2, 'first received record must be 0x02 Channel, never 0x01 hello');
              const env = decodeChannelEnvelope([], undefined, false, true, firstBytes);
              const replyParts = encodeChannelReplyParts(
                env.header,
                { handledBy: label },
                undefined,
                'record'
              );
              router.reply(received.routingId, received.replyToken).message(replyParts[0]).submit();
              replied += 1;
            }
          }
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
      } finally {
        received.close();
      }
    };

    serverTask = replyLoop();
    class OrderReq {
      constructor(seq) {
        this.seq = seq;
      }
    }
    const responses = [];
    for (let i = 0; i < 4; i += 1) {
      const res = await client.requestToChannel('orders', new OrderReq(i)).timeout(3_000).submit();
      responses.push(res.handledBy);
    }
    await serverTask;
    assert.equal(responses.length, 4);
    assert.ok(responses.includes('r1') && responses.includes('r2'), `expected distribution across r1 and r2, got ${JSON.stringify(responses)}`);
  } finally {
    stopReplyLoop = true;
    await serverTask?.catch(() => undefined);
    await host.stop();
    r1.close();
    r2.close();
    ctx.close();
  }
});

test('automatic endpoint removal prevents Core reconnect after same-port listener restart', async () => {
  const context = zlink.createContext();
  const router1 = zlink.createRouterSocket(context);
  router1.options.linger = 0;
  router1.setRoutingId(zlink.RoutingId.from('restart-server-1'));
  router1.peerWeight = 100;
  router1.bind('tcp://127.0.0.1:0');
  const endpoint = router1.options.lastEndpoint;
  const registration = framework.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } }, },
    locations: { storeInstance: new ZLinkInMemoryLocationStore() }
  });
  const factory = new ZLinkNodeBackendAdapterFactory();
  const channelAdapter = factory.createChannelAdapter();
  const backendContext = channelAdapter.createContext();
  const nativeMonitoringAdapter = factory.createMonitoringAdapter();
  let emitMonitor;
  const monitoringAdapter = {
    openSocketMonitor(socket) {
      const nativeMonitor = nativeMonitoringAdapter.openSocketMonitor(socket);
      let handler;
      nativeMonitor.onEvent((event) => handler?.(event));
      emitMonitor = (event) => handler?.(event);
      return {
        nativeInstance: nativeMonitor.nativeInstance,
        onEvent(next) { handler = next; },
        drain() { return nativeMonitor.drain(); },
        async dispose() { await nativeMonitor.dispose(); }
      };
    }
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    channelAdapter,
    backendContext,
    monitoringAdapter
  );
  const descriptor = {
    channelName: 'orders', serverRid: 'restart-server-1', lifecycleGeneration: 1n,
    descriptorRevision: 1n, endpoint, weight: 100,
    state: framework.ZLinkFrameworkRuntimeState.Serving, securityIdentity: 'default',
    ownerId: 'owner-1', leaseGeneration: 1n, updatedAt: new Date()
  };
  const connected = () => sockets.clientServerClientChannel('orders').dealer.connectionAttemptsSnapshot()
    .some((attempt) => attempt.endpoint === endpoint && attempt.state === zlink.ConnectionAttemptState.Connected);
  let disconnected = false;
  const monitor = sockets.clientServerMonitoringSource('orders');
  monitor.onEvent((event) => {
    if (event.nativeEvent === framework.ZLinkSocketNativeEventType.Disconnected) disconnected = true;
  });
  let router2;
  try {
    sockets.replaceAutomaticClientServerDescriptors('orders', [descriptor]);
    await waitUntil(connected, 2_000, () => JSON.stringify(sockets.clientServerClientChannel('orders').dealer.connectionAttemptsSnapshot()));
    const clientChannel = sockets.clientServerClientChannel('orders');
    await waitUntil(() => clientChannel.peersByEndpoint.has(endpoint), 2_000);
    emitMonitor({
      nativeEvent: framework.ZLinkSocketNativeEventType.PeerAdmissionChanged,
      readyEdge: false,
      routingId: 'restart-server-1',
      remoteAddr: endpoint,
      localAddr: '',
      value: 0n,
      connectionId: clientChannel.peersByEndpoint.get(endpoint).connectionId
    });
    await waitUntil(() => sockets.clientServerActiveTargets('orders')[0]?.weight === 0, 2_000, () => JSON.stringify({ targets: sockets.clientServerActiveTargets('orders'), peers: [...sockets.clientServerClientChannel('orders').peersByEndpoint] }, (_key, value) => typeof value === 'bigint' ? value.toString() : value));
    sockets.replaceAutomaticClientServerDescriptors('orders', []);
    assert.equal(sockets.clientServerAutomaticDescriptors('orders').length, 0);
    assert.equal(connected(), true, 'descriptor removal keeps the live zero-weight connection for its final reply');
    router1.close();
    await waitUntil(() => disconnected, 2_000);
    sockets.replaceAutomaticClientServerDescriptors('orders', []);
    assert.equal(connected(), false, 'the next reconciliation removes the registration after Core disconnects');
    assert.equal(
      sockets
        .clientServerClientChannel('orders')
        .dealer.connectionAttemptsSnapshot()
        .some((attempt) => attempt.endpoint === endpoint),
      false,
      'the removed endpoint has no retry registration'
    );
    router2 = zlink.createRouterSocket(context);
    router2.options.linger = 0;
    router2.setRoutingId(zlink.RoutingId.from('restart-server-2'));
    router2.bind(endpoint);
    await new Promise((resolve) => setTimeout(resolve, 450));
    assert.equal(connected(), false, 'same-port listener restart must not restore a removed endpoint');
    assert.equal(
      sockets
        .clientServerClientChannel('orders')
        .dealer.connectionAttemptsSnapshot()
        .some((attempt) => attempt.endpoint === endpoint),
      false,
      'the removed endpoint remains absent from retry registration after the restart window'
    );
  } finally {
    await monitor.dispose();
    await sockets.dispose();
    router2?.close();
    router1.close();
    backendContext.shutdown();
    context.close();
  }
});

test('owner lease release removes only that automatic Server and subsequent requests use the other Ready Server', async () => {
  const providerStore = createEmptyInMemoryLocationStoreForTesting();
  const makeServer = (routingId, serverName, ownerLeaseTtlMs) => {
    const registration = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: 'tcp://127.0.0.1:0', routingId, weight: 100 },
          requestHandlers: [{ packetName: 'Ping', handler: { handle: payload => ({ serverName, id: payload.id }) } }]
        }
      },
      locations: {
        storeInstance: providerStore,
        options: { ownerLeaseTtlMs }
      }
    });
    return new framework.ZLinkFrameworkRuntimeHost({ registration });
  };
  const serverA = makeServer('srv-lease-a', 'A', 30_000);
  const serverB = makeServer('srv-lease-b', 'B', 60_000);
  const clientRegistration = framework.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: {
      storeInstance: providerStore,
      options: { ownerLeaseTtlMs: 60_000, pollingIntervalMs: 25 }
    }
  });
  const clientHost = new framework.ZLinkFrameworkRuntimeHost({ registration: clientRegistration });
  await serverA.start();
  await serverB.start();
  await clientHost.start();
  const client = new framework.DefaultZLinkRouteClient(
    clientRegistration,
    clientHost.routeTransport,
    undefined,
    clientHost.channelTransport
  );
  try {
    await waitUntil(() => clientHost.clientServerRuntime.snapshot('orders').readyTargetCount === 2);
    class Ping {
      constructor(id) { this.id = id; }
    }
    const clientStore = clientHost.locationOwner.currentStores.clientServerStore;
    const rows = (await clientStore.listClientServers('orders')).items;
    assert.equal(rows.length, 2);
    const rowA = rows.find(row => row.serverRid === 'srv-lease-a');
    assert.ok(rowA);

    const ownerLeaseStore = clientHost.locationOwner.currentStores.ownerLeaseStore;
    const ownerLease = await ownerLeaseStore.readOwnerLease(rowA.ownerId);
    assert.equal(ownerLease.kind, 'found');
    assert.equal(await ownerLeaseStore.releaseOwnerLease(ownerLease.token), 'released');
    assert.equal((await ownerLeaseStore.renewOwnerLease(ownerLease.token, 30_000)).kind, 'stale');
    assert.equal((await ownerLeaseStore.readOwnerLease(rowA.ownerId)).kind, 'missing');
    const stillStored = (await clientStore.listClientServers('orders')).items;
    assert.ok(stillStored.some(row => row.serverRid === 'srv-lease-a'), 'lease release leaves its descriptor row in Store');
    await waitUntil(() => {
      const snapshot = clientHost.clientServerRuntime.snapshot('orders');
      const readyTargets = snapshot.targets.filter(
        (target) => target.state === framework.ZLinkPeerState.Ready
      );
      return (
        snapshot.readyTargetCount === 1 &&
        readyTargets.length === 1 &&
        readyTargets[0].nodeRid === 'srv-lease-b' &&
        !snapshot.targets.some((target) => target.nodeRid === 'srv-lease-a')
      );
    }, 5_000, () => JSON.stringify(clientHost.clientServerRuntime.snapshot('orders'), (_key, value) => typeof value === 'bigint' ? value.toString() : value));
    const converged = clientHost.clientServerRuntime.snapshot('orders');
    assert.deepEqual(
      converged.targets
        .filter((target) => target.state === framework.ZLinkPeerState.Ready)
        .map((target) => target.nodeRid),
      ['srv-lease-b']
    );
    assert.equal(
      converged.targets.some((target) => target.nodeRid === 'srv-lease-a'),
      false,
      'A is removed from the client registration'
    );
    assert.ok(
      (await clientStore.listClientServers('orders')).items.some(
        (row) => row.serverRid === 'srv-lease-a'
      ),
      'the original A row remains in Store after lease release'
    );
    for (let id = 0; id < 4; id += 1) {
      assert.deepEqual(
        await client.requestToChannel('orders', new Ping(id)).timeout(2_000).submit(),
        { serverName: 'B', id }
      );
    }
  } finally {
    await clientHost.stop();
    await serverA.stop();
    await serverB.stop();
  }
});

test('same-endpoint automatic descriptor replacement keeps the connection and the replacement Server receives a request', async () => {
  const providerStore = createEmptyInMemoryLocationStoreForTesting();
  const makeServer = (routingId, generation) => {
    const registration = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: `tcp://127.0.0.1:${generation === 1 ? 0 : port}`, routingId, weight: 100 },
          requestHandlers: [{ packetName: 'Ping', handler: { handle: payload => ({ generation, id: payload.id }) } }]
        }
      },
      locations: { storeInstance: providerStore }
    });
    return new framework.ZLinkFrameworkRuntimeHost({ registration });
  };
  const serverA = makeServer('srv-same-endpoint-a', 1);
  await serverA.start();
  const endpoint = serverA.channelRuntime.clientServerServerSocket('orders').lastEndpoint;
  const port = Number(endpoint.slice(endpoint.lastIndexOf(':') + 1));
  const clientRegistration = framework.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: providerStore, options: { pollingIntervalMs: 10 } }
  });
  let disconnectCalls = 0;
  class DisconnectTrackingFactory extends ZLinkNodeBackendAdapterFactory {
    createChannelAdapter() {
      const adapter = super.createChannelAdapter();
      const createDealerSocket = adapter.createDealerSocket.bind(adapter);
      adapter.createDealerSocket = (context) => {
        const dealer = createDealerSocket(context);
        const disconnect = dealer.disconnect.bind(dealer);
        dealer.disconnect = (...args) => {
          disconnectCalls += 1;
          return disconnect(...args);
        };
        return dealer;
      };
      return adapter;
    }
  }
  const clientHost = new framework.ZLinkFrameworkRuntimeHost(
    { registration: clientRegistration },
    { backendAdapterFactory: new DisconnectTrackingFactory() }
  );
  await clientHost.start();
  const client = new framework.DefaultZLinkRouteClient(
    clientRegistration,
    clientHost.routeTransport,
    undefined,
    clientHost.channelTransport
  );
  let serverB;
  try {
    class Ping {
      constructor(id) { this.id = id; }
    }
    await waitUntil(() => clientHost.clientServerRuntime.snapshot('orders').isReady);
    assert.deepEqual(await client.requestToChannel('orders', new Ping(1)).timeout(2_000).submit(), { generation: 1, id: 1 });
    await serverA.stop();
    serverB = makeServer('srv-same-endpoint-b', 2);
    await serverB.start();
    await waitUntil(async () => {
      const stored = (
        await clientHost.locationOwner.currentStores.clientServerStore.listClientServers('orders')
      ).items;
      return (
        stored.some((row) => row.serverRid === 'srv-same-endpoint-b') &&
        !stored.some((row) => row.serverRid === 'srv-same-endpoint-a')
      );
    }, 5_000);
    await waitUntil(() => {
      const snapshot = clientHost.clientServerRuntime.snapshot('orders');
      return snapshot.readyTargetCount === 1 && snapshot.targets.some(target => target.nodeRid === 'srv-same-endpoint-b');
    });
    assert.equal(disconnectCalls, 0, 'same-endpoint Store replacement does not disconnect the dealer');
    assert.deepEqual(await client.requestToChannel('orders', new Ping(2)).timeout(2_000).submit(), { generation: 2, id: 2 });
  } finally {
    await clientHost.stop();
    await serverA.stop();
    if (serverB !== undefined) await serverB.stop();
  }
});

test('Endpoint normalization, Manual+Automatic merge, loopback dedup, and malformed automatic endpoint isolation', async () => {
  const connected = [];
  const disconnected = [];
  const fakeDealer = {
    nativeInstance: {},
    immediate: false,
    lingerMs: 0,
    setChannelName() {},
    setRoutingId() {},
    connect(ep) {
      if (ep.includes('bad://')) throw new Error('malformed endpoint');
      connected.push(ep);
    },
    disconnect(ep) {
      disconnected.push(ep);
    },
    connectionAttemptsSnapshot() {
      return [];
    },
    async dispose() {}
  };
  const fakeRouter = (lastEndpoint) => ({
    nativeInstance: {},
    lastEndpoint,
    peerWeight: 100,
    lingerMs: 0,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    setReceiveFlowState() {},
    async dispose() {}
  });

  // 1. Wildcard bind + Manual localhost:<port> -> dedup to 1 connection using manual localhost address.
  {
    connected.length = 0;
    disconnected.length = 0;
    const reg = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: 'tcp://0.0.0.0:0', routingId: 'srv-local' },
          client: { manualConnections: ['TCP://LOCALHOST:07200/'] },
          sendHandlers: [{ packetName: 'n', handler: { handle() {} } }]
        }
      }
    });
    const sockets = new ZLinkChannelSocketRegistry(
      reg,
      {
        createDealerSocket: () => fakeDealer,
        createRouterSocket: () => fakeRouter('tcp://0.0.0.0:7200')
      },
      {}
    );
    sockets.startLocalClientServerConnections();
    sockets.startManualClientServerConnections();
    assert.deepEqual(connected, ['tcp://localhost:7200']);

    // Manual does NOT skip Automatic; normalized duplicate is NOT re-connected; malformed endpoint does NOT block valid ones.
    const errors = [];
    sockets.replaceAutomaticClientServerDescriptors(
      'orders',
      [
        {
          channelName: 'orders',
          serverRid: 'srv-auto-dup',
          lifecycleGeneration: 1n,
          descriptorRevision: 1n,
          endpoint: 'tcp://localhost:7200',
          weight: 100,
          state: framework.ZLinkFrameworkRuntimeState.Serving,
          securityIdentity: 'default',
          ownerId: 'o1',
          leaseGeneration: 1n,
          updatedAt: new Date()
        },
        {
          channelName: 'orders',
          serverRid: 'srv-bad',
          lifecycleGeneration: 1n,
          descriptorRevision: 1n,
          endpoint: 'bad://invalid-endpoint',
          weight: 100,
          state: framework.ZLinkFrameworkRuntimeState.Serving,
          securityIdentity: 'default',
          ownerId: 'o2',
          leaseGeneration: 1n,
          updatedAt: new Date()
        },
        {
          channelName: 'orders',
          serverRid: 'srv-auto-2',
          lifecycleGeneration: 1n,
          descriptorRevision: 1n,
          endpoint: 'TCP://127.0.0.1:07201/',
          weight: 100,
          state: framework.ZLinkFrameworkRuntimeState.Serving,
          securityIdentity: 'default',
          ownerId: 'o3',
          leaseGeneration: 1n,
          updatedAt: new Date()
        }
      ],
      (err) => errors.push(err)
    );
    assert.equal(errors.length, 1, 'malformed automatic endpoint error should be reported');
    assert.deepEqual(connected, ['tcp://localhost:7200', 'tcp://127.0.0.1:7201']);

    // Removing automatic descriptor disconnects only the automatic-only endpoint (manual stays).
    sockets.replaceAutomaticClientServerDescriptors('orders', []);
    assert.deepEqual(disconnected, ['tcp://127.0.0.1:7201']);
    await sockets.dispose();
  }

  // 2. IPv4-only loopback bind + Manual [::1]:<port> -> NOT deduplicated (different IP family).
  {
    connected.length = 0;
    const reg = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-v4' },
          client: { manualConnections: ['tcp://[::1]:7300'] },
          sendHandlers: [{ packetName: 'n', handler: { handle() {} } }]
        }
      }
    });
    const sockets = new ZLinkChannelSocketRegistry(
      reg,
      {
        createDealerSocket: () => fakeDealer,
        createRouterSocket: () => fakeRouter('tcp://127.0.0.1:7300')
      },
      {}
    );
    sockets.startLocalClientServerConnections();
    sockets.startManualClientServerConnections();
    assert.equal(connected.length, 2, 'IPv4-only server and [::1] manual endpoint must not be deduplicated');
    await sockets.dispose();
  }

  // 3. Non-loopback bind + Manual localhost:<port> -> NOT deduplicated.
  {
    connected.length = 0;
    const reg = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: 'tcp://10.0.0.5:7400', routingId: 'srv-lan' },
          client: { manualConnections: ['tcp://localhost:7400'] },
          sendHandlers: [{ packetName: 'n', handler: { handle() {} } }]
        }
      }
    });
    const sockets = new ZLinkChannelSocketRegistry(
      reg,
      {
        createDealerSocket: () => fakeDealer,
        createRouterSocket: () => fakeRouter('tcp://10.0.0.5:7400')
      },
      {}
    );
    sockets.startLocalClientServerConnections();
    sockets.startManualClientServerConnections();
    assert.equal(connected.length, 2, 'non-loopback server and localhost manual endpoint must not be deduplicated');
    await sockets.dispose();
  }
});

test('All servers at weight 0 wait until positive weight or DeadlineExceeded, and readyTargetCount counts weight 0 while isReady requires weight>0', async () => {
  const srvReg = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-w0', weight: 0 },
        requestHandlers: [{ packetName: 'Echo', handler: { handle: (p) => ({ ok: p.v }) } }],
        sendHandlers: [{ packetName: 'Note', handler: { handle: () => {} } }]
      }
    }
  });
  const srvHost = new framework.ZLinkFrameworkRuntimeHost({ registration: srvReg });
  await srvHost.start();
  const endpoint = srvHost.channelRuntime.clientServerServerSocket('orders').lastEndpoint;

  const cliReg = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [endpoint] }
      }
    }
  });
  const cliHost = new framework.ZLinkFrameworkRuntimeHost({ registration: cliReg });
  await cliHost.start();
  const client = new framework.DefaultZLinkRouteClient(
    cliReg,
    cliHost.routeTransport,
    undefined,
    cliHost.channelTransport
  );

  try {
    // Wait until client observes server ready with weight 0.
    await waitUntil(() => {
      const snap = cliHost.clientServerRuntime.snapshot('orders');
      return snap.targets.length === 1 && snap.targets[0].state === framework.ZLinkPeerState.Ready && snap.targets[0].weight === 0;
    });
    const w0Snap = cliHost.clientServerRuntime.snapshot('orders');
    assert.equal(w0Snap.readyTargetCount, 1, 'readyTargetCount must include weight=0 ready targets');
    assert.equal(w0Snap.isReady, false, 'isReady must be false when only weight=0 targets exist');

    // Server-only role also reports readyTargetCount=1, isReady=false at weight=0.
    const srvSnap0 = srvHost.clientServerRuntime.snapshot('orders');
    assert.equal(srvSnap0.readyTargetCount, 1);
    assert.equal(srvSnap0.isReady, false);

    // Request while weight=0 must NOT fail immediately as Unavailable; it waits until DeadlineExceeded.
    class Echo {
      constructor(v) {
        this.v = v;
      }
    }
    const t0 = performance.now();
    await assert.rejects(
      () => client.requestToChannel('orders', new Echo(1)).timeout(180).submit(),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
    assert.ok(performance.now() - t0 >= 120, 'request must wait until deadline rather than failing immediately');

    // Start a waiting request, then raise server weight to 100 -> request succeeds!
    const waitingReq = client.requestToChannel('orders', new Echo(42)).timeout(3_000).submit();
    waitingReq.catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 40));
    srvHost.channelRuntimeOptions.serverChannel('orders').weight = 100;
    const reply = await waitingReq;
    assert.deepEqual(reply, { ok: 42 });

    await waitUntil(() => cliHost.clientServerRuntime.snapshot('orders').isReady === true);
    assert.equal(srvHost.clientServerRuntime.snapshot('orders').isReady, true);
  } finally {
    await cliHost.stop();
    await srvHost.stop();
  }
});

test('In-flight server disconnect finishes that request with Unavailable (not NotFound) while healthy server continues', async () => {
  const ctxA = zlink.createContext();
  const routerA = zlink.createRouterSocket(ctxA);
  routerA.options.linger = 0;
  routerA.setRoutingId(zlink.RoutingId.from('srv-disc-A'));
  routerA.bind('tcp://127.0.0.1:0');
  const epA = routerA.options.lastEndpoint;

  const srvRegB = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-disc-B', weight: 100 },
        requestHandlers: [
          {
            packetName: 'Work',
            handler: {
              handle() {
                return { from: 'B' };
              }
            }
          }
        ]
      }
    }
  });
  const hostB = new framework.ZLinkFrameworkRuntimeHost({ registration: srvRegB });
  await hostB.start();
  const epB = hostB.channelRuntime.clientServerServerSocket('orders').lastEndpoint;

  const cliReg = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [epA, epB] }
      }
    }
  });
  const cliHost = new framework.ZLinkFrameworkRuntimeHost({ registration: cliReg });
  await cliHost.start();
  const client = new framework.DefaultZLinkRouteClient(
    cliReg,
    cliHost.routeTransport,
    undefined,
    cliHost.channelTransport
  );

  class Work {
    constructor(i) {
      this.i = i;
    }
  }

  let closedA = false;
  try {
    await waitUntil(() => cliHost.clientServerRuntime.snapshot('orders').readyTargetCount === 2);

    // Issue requests until raw Server A receives one, then abruptly close Server A without replying.
    let reqOnA;
    const received = new zlink.Received();
    try {
      for (let i = 0; i < 10; i += 1) {
        const candidate = client.requestToChannel('orders', new Work(i)).timeout(3_000).submit();
        const deadline = Date.now() + 1_000;
        let replied = false;
        let replyVal;
        candidate.then((val) => { replied = true; replyVal = val; }, () => {});
        while (!replied && Date.now() < deadline) {
          if (routerA.recv(received, zlink.RecvFlags.DontWait)) {
            reqOnA = candidate;
            break;
          }
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
        if (reqOnA !== undefined) break;
        assert.deepEqual(replyVal, { from: 'B' });
      }
    } finally {
      received.close();
    }
    assert.ok(reqOnA !== undefined, 'expected at least one request to hit Server A');

    // Abruptly close Server A while reqOnA is in flight -> must finish with Unavailable (NOT NotFound).
    routerA.close();
    ctxA.close();
    closedA = true;

    await assert.rejects(
      () => reqOnA,
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
    );

    // Server B continues serving cleanly.
    const okB = await client.requestToChannel('orders', new Work(99)).timeout(3_000).submit();
    assert.deepEqual(okB, { from: 'B' });
  } finally {
    await cliHost.stop();
    if (!closedA) {
      routerA.close();
      ctxA.close();
    }
    await hostB.stop();
  }
});

test('PAUSED server is bypassed while both servers are ready', async (t) => {
  const ctx = zlink.createContext();
  const routerA = zlink.createRouterSocket(ctx);
  t.after(() => {
    routerA.close();
    ctx.close();
  });
  routerA.setRoutingId(zlink.RoutingId.from('paused-A'));
  routerA.bind('tcp://127.0.0.1:0');
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [routerA.options.lastEndpoint] },
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'healthy-B' },
        requestHandlers: [{ packetName: 'Ping', handler: { handle: ({ n }) => ({ from: 'B', n }) } }]
      }
    }
  });
  let monitor;
  const backendAdapterFactory = observeDealer((dealer) => {
    // Read the DEALER's existing monitor without consuming its events.
    const open = dealer.monitorOpen.bind(dealer);
    dealer.monitorOpen = (...args) => {
      monitor = open(...args);
      return monitor;
    };
  });
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration }, { backendAdapterFactory });
  await host.start();
  t.after(() => host.stop());
  const client = new framework.DefaultZLinkRouteClient(
    registration, host.routeTransport, undefined, host.channelTransport
  );
  class Ping {
    constructor(n) { this.n = n; }
  }

  await waitUntil(() => host.clientServerRuntime.snapshot('orders').readyTargetCount === 2);
  routerA.setReceiveFlowState(zlink.ReceiveFlowState.PAUSED);
  await waitUntil(() => monitor.status().flowPausedConnections === 1n);
  for (let n = 1; n <= 10; n++) {
    const reply = await client.requestToChannel('orders', new Ping(n)).timeout(3_000).submit();
    assert.deepEqual(reply, { from: 'B', n });
  }
  assert.equal(host.clientServerRuntime.snapshot('orders').readyTargetCount, 2);
});

test('Blocked server is bypassed to healthy server and unsolicited server push logs protocol error without disconnecting', async () => {
  const epA = 'inproc://blocked-a';
  const epB = 'inproc://healthy-b';
  let routerA;
  let routerB;
  let dealerMonitor;
  function setup(socket, ctx) {
    dealer = socket;
    const openMonitor = socket.monitorOpen.bind(socket);
    socket.monitorOpen = (...args) => {
      dealerMonitor = openMonitor(...args);
      return dealerMonitor;
    };
    routerA = zlink.createRouterSocket(ctx);
    routerB = zlink.createRouterSocket(ctx);
    routerA.options.linger = 0;
    routerB.options.linger = 0;
    routerA.setRoutingId(zlink.RoutingId.from('srv-block-A'));
    routerB.setRoutingId(zlink.RoutingId.from('srv-block-B'));
    routerA.options.recvHwm = 1n;
    routerA.options.peerWeight = 100;
    routerB.options.peerWeight = 0;
    routerA.bind(epA);
    routerB.bind(epB);
  }

  const runtimeErrors = [];
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [epA, epB] }
      }
    }
  });
  let dealer;
  const cliHost = new framework.ZLinkFrameworkRuntimeHost(
    { registration },
    { backendAdapterFactory: observeDealer(setup) }
  );
  await cliHost.start();
  cliHost.errorSink.onRuntimeTaskException(({ error }) => {
    runtimeErrors.push(error);
  });
  const client = new framework.DefaultZLinkRouteClient(
    registration,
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
    const readyWithB = (weight) => {
      const status = cliHost.clientServerRuntime.snapshot('orders');
      return status.readyTargetCount === 2 &&
        status.targets.some(t => t.nodeRid === 'srv-block-A' && t.weight === 100) &&
        status.targets.some(t => t.nodeRid === 'srv-block-B' && t.weight === weight);
    };
    await waitUntil(() => readyWithB(0));

    // In-process pipes have no TCP buffers that can restore A's write capacity
    // while it remains unread. Right after connect, A may briefly have no write
    // capacity, so wait for at least one probe to enter A before treating
    // Backpressured as full. B has zero weight until the first blocked probe.
    const probe = Buffer.alloc(64 * 1024);
    const deadline = Date.now() + 5_000;
    let pending;
    let probesAccepted = 0;
    while (true) {
      assert.ok(Date.now() < deadline, 'A never backpressured the DEALER');
      const { result, admitted } = dealer.send().message(probe).submit();
      if (result === zlink.SubmitResult.Backpressured) {
        if (probesAccepted > 0) {
          pending = admitted;
          break;
        }
        await admitted;
        probesAccepted += 1;
        continue;
      }
      assert.equal(result, zlink.SubmitResult.Ok);
      probesAccepted += 1;
      await admitted;
    }

    let pendingState = 'pending';
    let pendingSettledAt = null;
    let pendingError = null;
    pending.then(
      () => {
        pendingState = 'resolved';
        pendingSettledAt = Date.now();
      },
      (err) => {
        pendingState = 'rejected';
        pendingSettledAt = Date.now();
        pendingError = err instanceof Error ? err.message : String(err);
      }
    );

    const received = new zlink.Received();
    try {
      routerB.options.peerWeight = 100;
      const weightAppliedAt = Date.now();
      await waitUntil(() => readyWithB(100));
      const readyWithB100At = Date.now();
      const serializeDiag = (value) =>
        JSON.stringify(value, (_key, entry) => (typeof entry === 'bigint' ? entry.toString() : entry));
      const describeProbeTimeout = () => {
        // 1. Non-mutating reads first, before any manual poll or socket recv.
        const timedOutAt = Date.now();
        let snapshot;
        try {
          snapshot = cliHost.clientServerRuntime.snapshot('orders');
        } catch (err) {
          snapshot = { error: err instanceof Error ? err.message : String(err) };
        }
        let dealerMonitorStatus = null;
        if (dealerMonitor !== undefined) {
          try {
            const st = dealerMonitor.status();
            dealerMonitorStatus = {
              isReady: st.isReady(),
              stateFlags: st.stateFlags,
              detailFlags: st.detailFlags,
              sndPendingMsgs: st.sndPendingMsgs,
              rcvPendingMsgs: st.rcvPendingMsgs,
              sndPendingBytes: st.sndPendingBytes,
              rcvPendingBytes: st.rcvPendingBytes,
              sndBytesInFlight: st.sndBytesInFlight,
              rcvBytesInFlight: st.rcvBytesInFlight,
              flowPausedConnections: st.flowPausedConnections
            };
          } catch (err) {
            dealerMonitorStatus = { error: err instanceof Error ? err.message : String(err) };
          }
        }
        const nonMutating = serializeDiag({
          elapsedSinceWeightMs: timedOutAt - weightAppliedAt,
          elapsedSinceReadyMs: timedOutAt - readyWithB100At,
          probesAccepted,
          pending: {
            state: pendingState,
            settledAfterWeightMs: pendingSettledAt === null ? null : pendingSettledAt - weightAppliedAt,
            error: pendingError
          },
          snapshot,
          runtimeErrors: runtimeErrors.map((err) => ({
            name: err?.name,
            kind: err?.kind,
            message: err instanceof Error ? err.message : String(err)
          })),
          dealerMonitorStatus
        });

        // 2. Mutating/socket checks only after all non-mutating state is captured.
        let manualPoll;
        try {
          const poller = zlink.createPoller();
          const pollEvents = zlink.createPollEvents(4);
          try {
            const flags = [
              zlink.PollEventFlag.PollIn,
              zlink.PollEventFlag.PollOut,
              zlink.PollEventFlag.PollErr
            ];
            poller.add(dealer, flags, 1);
            poller.add(routerA, flags, 2);
            poller.add(routerB, flags, 3);
            const readyCount = poller.wait(pollEvents, 0);
            const slotNames = { 1: 'dealer', 2: 'routerA', 3: 'routerB' };
            const ready = [];
            for (let i = 0; i < readyCount; i += 1) {
              const slot = pollEvents.slot(i);
              ready.push({ socket: slotNames[slot] ?? slot, revents: pollEvents.revents(i) });
            }
            manualPoll = { readyCount, ready };
          } finally {
            pollEvents.close();
            poller.close();
          }
        } catch (err) {
          manualPoll = { error: err instanceof Error ? err.message : String(err) };
        }

        let socketRecheck;
        try {
          const diagReceived = new zlink.Received();
          try {
            let routerADrained = 0;
            let routerAProbeMatches = 0;
            const maxDrain = 64;
            while (routerADrained < maxDrain && routerA.recv(diagReceived, zlink.RecvFlags.DontWait)) {
              routerADrained += 1;
              if (diagReceived.parts.length === 1 && diagReceived.parts[0].data().equals(probe)) {
                routerAProbeMatches += 1;
              }
            }
            const routerBReceived = routerB.recv(diagReceived, zlink.RecvFlags.DontWait);
            socketRecheck = {
              routerADrained,
              routerAProbeMatches,
              routerADrainCapped: routerADrained === maxDrain,
              routerBRecheck: routerBReceived,
              routerBParts: routerBReceived ? diagReceived.parts.length : 0
            };
          } finally {
            diagReceived.close();
          }
        } catch (err) {
          socketRecheck = { error: err instanceof Error ? err.message : String(err) };
        }

        const postCheck = serializeDiag({ manualPoll, socketRecheck });
        return `nonMutating=${nonMutating} postCheck=${postCheck}`;
      };
      // The binding retries the pending probe when B gains weight. Drain it before requests.
      await Promise.all([
        pending,
        waitUntil(
          () => routerB.recv(received, zlink.RecvFlags.DontWait),
          2_000,
          describeProbeTimeout
        )
      ]);
      assert.deepEqual(received.parts[0].data(), probe);
      const clientRidFromB = received.routingId;

      async function requestViaB(n) {
        const request = client.requestToChannel('orders', new Ping(n)).timeout(3_000).submit();
        request.catch(() => undefined);
        await waitUntil(() => routerB.recv(received, zlink.RecvFlags.DontWait), 2_000);
        const env = decodeChannelEnvelope([], undefined, false, true, received.parts[0].data());
        assert.equal(env.header.kind, 1);
        const replyParts = encodeChannelReplyParts(env.header, { from: 'B', n }, undefined, 'record');
        routerB.reply(received.routingId, received.replyToken).message(replyParts[0]).submit();
        assert.deepEqual(await request, { from: 'B', n });
      }

      for (let n = 1; n <= 10; n++) await requestViaB(n);
      assert.ok(readyWithB(100));

      // Push an unsolicited DATA frame from Server B to Client DEALER -> Client reports ProtocolError and stays connected.
      assert.ok(clientRidFromB !== undefined);
      routerB.send(clientRidFromB).message(zlink.Message.from('unsolicited-push')).submit();
      await waitUntil(() => runtimeErrors.length >= 1, 2_000);
      assert.ok(
        runtimeErrors.some(
          (err) =>
            err instanceof framework.ZLinkFrameworkException &&
            err.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
        ),
        'unsolicited push must report ProtocolError'
      );

      // Follow-up request on the SAME connection succeeds (connection was NOT closed).
      await requestViaB(11);
      while (routerA.recv(received, zlink.RecvFlags.DontWait)) {
        assert.equal(received.parts.length, 1);
        assert.deepEqual(received.parts[0].data(), probe);
      }
    } finally {
      received.close();
    }
  } finally {
    routerA.close();
    routerB.close();
    await cliHost.stop();
  }
});

test('Never-connected manual target is omitted from monitoring targets and localhost reconnect restores RID and weight', async () => {
  // 1. Unreachable manual endpoint must never appear in targets with endpoint as nodeRid.
  const unreachableReg = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: ['tcp://127.0.0.1:1'] }
      }
    }
  });
  const unreachableHost = new framework.ZLinkFrameworkRuntimeHost({ registration: unreachableReg });
  await unreachableHost.start();
  try {
    const snap = unreachableHost.clientServerRuntime.snapshot('orders');
    assert.deepEqual(snap.targets, [], 'never-connected manual target with unknown RID must not be listed');
    assert.equal(snap.isReady, false);
  } finally {
    await unreachableHost.stop();
  }

  // 2. Server restart on same localhost:<port> restores ready, nodeRid, and weight (Core 31723f7418).
  const srvReg1 = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-lh-1', weight: 250 },
        requestHandlers: [{ packetName: 'Ping', handler: { handle: () => ({ gen: 1 }) } }]
      }
    }
  });
  const srvHost1 = new framework.ZLinkFrameworkRuntimeHost({ registration: srvReg1 });
  await srvHost1.start();
  const boundPort = Number(
    srvHost1.channelRuntime.clientServerServerSocket('orders').lastEndpoint.split(':').pop()
  );
  const localhostEp = `tcp://localhost:${boundPort}`;

  const cliReg = framework.createFrameworkRegistration({
    channels: {
      orders: {
        client: { manualConnections: [localhostEp] }
      }
    }
  });
  const cliHost = new framework.ZLinkFrameworkRuntimeHost({ registration: cliReg });
  await cliHost.start();
  const observedMonitorEvents = [];
  let monitorSource;
  let srvHost2;
  try {
    monitorSource = cliHost.channelRuntime.openMonitoringSource('orders.client');
    monitorSource.onEvent((evt) => {
      observedMonitorEvents.push({
        event: evt.nativeEvent,
        readyEdge: evt.readyEdge,
        remoteAddr: evt.remoteAddr,
        rid: evt.routingId === undefined ? undefined : String(evt.routingId),
        value: evt.value.toString(),
        connId: evt.connectionId === undefined ? undefined : evt.connectionId.toString()
      });
    });
    const describeState = () =>
      `snap=${JSON.stringify(cliHost.clientServerRuntime.snapshot('orders'))} events=${JSON.stringify(observedMonitorEvents)}`;
    await waitUntil(
      () => {
        const snap = cliHost.clientServerRuntime.snapshot('orders');
        return (
          snap.isReady &&
          snap.targets.length === 1 &&
          snap.targets[0].nodeRid === 'srv-lh-1' &&
          snap.targets[0].weight === 250
        );
      },
      5_000,
      describeState
    );

    await srvHost1.stop();
    await waitUntil(
      () => cliHost.clientServerRuntime.snapshot('orders').isReady === false,
      5_000,
      describeState
    );

    // Restart server on the exact same port with a new RID and weight.
    const srvReg2 = framework.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: `tcp://127.0.0.1:${boundPort}`, routingId: 'srv-lh-2', weight: 400 },
          requestHandlers: [{ packetName: 'Ping', handler: { handle: () => ({ gen: 2 }) } }]
        }
      }
    });
    srvHost2 = new framework.ZLinkFrameworkRuntimeHost({ registration: srvReg2 });
    await srvHost2.start();

    await waitUntil(
      () => {
        const snap = cliHost.clientServerRuntime.snapshot('orders');
        return (
          snap.isReady &&
          snap.targets.length === 1 &&
          snap.targets[0].nodeRid === 'srv-lh-2' &&
          snap.targets[0].weight === 400
        );
      },
      5_000,
      describeState
    );
  } finally {
    if (monitorSource !== undefined) await monitorSource.dispose();
    await cliHost.stop();
    await srvHost1.stop();
    if (srvHost2 !== undefined) await srvHost2.stop();
  }
});
