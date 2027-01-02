const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  endpointConnections
} = require('../../packages/framework/dist/contracts/Configuration/RuntimeEndpointConnections');

test('3.1 Server receive loop and Client monitor dispatch survive throwing monitor/subscriber callbacks', async () => {
  // Part A: ZLinkChannelReceiveLoop must NOT terminate when beforeRecv (monitor drain) throws.
  let beforeRecvCalls = 0;
  let dispatchedCount = 0;
  const recvQueue = [{ id: 1 }];
  const reportedErrors = [];
  const fakeRouter = {
    recv() {
      const next = recvQueue.shift();
      if (next === undefined) return undefined;
      return {
        parts: [],
        payload: Buffer.from('x'),
        routingId: 'peer-1',
        replyToken: null,
        close() {}
      };
    },
    reply() {
      return { message() { return this; }, submit() {} };
    }
  };
  let waitReadableResolve;
  const poller = {
    wait() {
      return recvQueue.length > 0;
    },
    waitForReadable(signal) {
      if (recvQueue.length > 0) return Promise.resolve(true);
      return new Promise((resolve) => {
        waitReadableResolve = resolve;
        signal?.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {}
  };
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    fakeRouter,
    {
      dispatch() {
        dispatchedCount += 1;
        if (dispatchedCount === 1) {
          // Trigger a second wakeup batch so beforeRecv runs again after batch 1's throw.
          recvQueue.push({ id: 2 });
          if (waitReadableResolve !== undefined) {
            const wake = waitReadableResolve;
            waitReadableResolve = undefined;
            wake(true);
          }
        } else if (dispatchedCount === 2) {
          void loop.stop();
        }
      },
      flowEnabled: () => false
    },
    undefined,
    undefined,
    poller,
    queue,
    (error) => reportedErrors.push(error),
    undefined,
    undefined,
    undefined,
    () => {
      beforeRecvCalls += 1;
      if (beforeRecvCalls === 1) throw new Error('monitor-drain-boom');
    }
  );

  await loop.run();
  assert.ok(beforeRecvCalls >= 2, 'receive loop must keep running after a throwing beforeRecv');
  assert.equal(dispatchedCount, 2, 'both queued messages must be dispatched despite monitor throw');
  assert.equal(reportedErrors.length, 1);

  // Part B: Client DEALER monitor subscriber throw must not prevent peer state update or second subscriber.
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: ['tcp://10.0.0.1:9401'] } } }
  });
  let emitMonitor;
  const sinkErrors = [];
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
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
        connectionAttemptsSnapshot: () => [
          { endpoint: 'tcp://10.0.0.1:9401', state: zlink.ConnectionAttemptState.Connected }
        ],
        recv() { return undefined; },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent(cb) { emitMonitor = cb; },
        drain() { return 0; },
        async dispose() {}
      })
    },
    (error) => sinkErrors.push(error)
  );
  sockets.startManualClientServerConnections();
  const badSub = sockets.clientServerMonitoringSource('orders');
  badSub.onEvent(() => {
    throw new Error('bad-monitor-subscriber');
  });
  badSub.onChange(() => {
    throw new Error('bad-change-subscriber');
  });
  let goodChangeCalls = 0;
  const goodSub = sockets.clientServerMonitoringSource('orders');
  goodSub.onChange(() => {
    goodChangeCalls += 1;
  });

  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'srv-1',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 1n,
    readyEdge: true,
    connectionId: 1n
  });

  const targets = sockets.clientServerActiveTargets('orders');
  assert.equal(targets.length, 1, 'peer state must still update when a subscriber throws');
  assert.equal(targets[0].serverRoutingId, 'srv-1');
  assert.equal(goodChangeCalls, 1, 'healthy subscriber must still be notified when another throws');
  assert.ok(sinkErrors.length >= 1, 'subscriber exceptions must be reported to failure sink');
  await badSub.dispose();
  await goodSub.dispose();
  await sockets.dispose();
});

test('ClientServer automatic descriptor removal follows Core weight and waits only for a live zero-weight peer', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const disconnects = [];
  let emitMonitor;
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
        nativeInstance: {},
        peerWeight: 100,
        sendHighWaterMark: 0,
        receiveHighWaterMark: 0,
        sendTimeoutMs: -1,
        maxMessageSize: -1,
        setChannelName() {},
        setRoutingId() {},
        connect() {},
        disconnect(endpoint) {
          disconnects.push(endpoint);
        },
        connectionAttemptsSnapshot: () => [
          { endpoint, state: zlink.ConnectionAttemptState.Connected }
        ],
        recv() {
          return undefined;
        },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent(cb) {
          emitMonitor = cb;
        },
        drain() {
          return 0;
        },
        async dispose() {}
      })
    }
  );
  const endpoint = 'tcp://127.0.0.1:9401';
  const descriptor = {
    channelName: 'orders',
    serverRid: 'server-1',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    endpoint,
    weight: 100,
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'default',
    ownerId: 'owner-1',
    leaseGeneration: 1n,
    updatedAt: new Date()
  };
  sockets.replaceAutomaticClientServerDescriptors('orders', [descriptor]);
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
    routingId: 'server-1',
    localAddr: '',
    remoteAddr: endpoint,
    value: 0n,
    readyEdge: false,
    connectionId: 1n
  });
  assert.equal(
    sockets.clientServerActiveTargets('orders')[0].weight,
    0,
    'target snapshots use Core weight'
  );
  sockets.replaceAutomaticClientServerDescriptors('orders', [
    { ...descriptor, serverRid: 'server-2', descriptorRevision: 2n }
  ]);
  assert.deepEqual(
    disconnects,
    [],
    'a live descriptor for the same endpoint replaces the old descriptor'
  );
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  assert.deepEqual(disconnects, [], 'Core weight zero keeps a live connection for final replies');
  assert.equal(
    sockets.clientServerAutomaticDescriptors('orders').length,
    0,
    'the automatic descriptor map is the latest full list'
  );
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
    routingId: 'server-1',
    localAddr: '',
    remoteAddr: endpoint,
    value: 100n,
    readyEdge: false,
    connectionId: 1n
  });
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  assert.deepEqual(
    disconnects,
    [endpoint],
    'a restored nonzero Core weight removes the descriptorless connection'
  );
  sockets.replaceAutomaticClientServerDescriptors('orders', [descriptor]);
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  assert.deepEqual(
    disconnects,
    [endpoint, endpoint],
    'an unobserved Core weight removes the endpoint immediately'
  );

  sockets.replaceAutomaticClientServerDescriptors('orders', [descriptor]);
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
    routingId: 'server-1',
    localAddr: '',
    remoteAddr: endpoint,
    value: 0n,
    readyEdge: false,
    connectionId: 2n
  });
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
    routingId: 'server-2',
    localAddr: '',
    remoteAddr: endpoint,
    value: 0n,
    readyEdge: false,
    connectionId: 3n
  });
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-1',
    localAddr: '',
    remoteAddr: endpoint,
    value: 0n,
    readyEdge: false,
    connectionId: 2n
  });
  const newerDescriptor = {
    ...descriptor,
    serverRid: 'server-2',
    lifecycleGeneration: 2n,
    descriptorRevision: 3n
  };
  sockets.replaceAutomaticClientServerDescriptors('orders', [newerDescriptor]);
  assert.deepEqual(
    disconnects,
    [endpoint, endpoint],
    'a new same-address connection survives an old disconnect event'
  );
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-1',
    localAddr: '',
    remoteAddr: endpoint,
    value: 0n,
    readyEdge: false,
    connectionId: 2n
  });
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  assert.deepEqual(
    disconnects,
    [endpoint, endpoint],
    'an older connection end does not retire the newer zero-weight peer'
  );
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-2',
    localAddr: '',
    remoteAddr: endpoint,
    value: 0n,
    readyEdge: false,
    connectionId: 3n
  });
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  assert.deepEqual(
    disconnects,
    [endpoint, endpoint, endpoint],
    'connection end removes an already-confirmed descriptorless registration'
  );
  sockets.replaceAutomaticClientServerDescriptors('orders', []);
  assert.deepEqual(
    disconnects,
    [endpoint, endpoint, endpoint],
    'later empty scans do not restore a removed registration'
  );
  await sockets.dispose();
});

test('manual endpoint removal disconnects only that endpoint while an automatic zero-weight peer stays connected', async () => {
  const automaticEndpoint = 'tcp://127.0.0.1:9401';
  const manualEndpoint = 'tcp://127.0.0.1:9402';
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [manualEndpoint] } } }
  });
  const manualHandle = endpointConnections(registration.channels.get('orders').client, [manualEndpoint]);
  const disconnects = [];
  let emitMonitor;
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
        nativeInstance: {}, peerWeight: 100, sendHighWaterMark: 0, receiveHighWaterMark: 0,
        sendTimeoutMs: -1, maxMessageSize: -1, setChannelName() {}, setRoutingId() {},
        connect() {}, disconnect(endpoint) { disconnects.push(endpoint); },
        connectionAttemptsSnapshot: () => [], recv() { return undefined; }, async dispose() {}
      })
    },
    {},
    { openSocketMonitor: () => ({ nativeInstance: {}, onEvent(cb) { emitMonitor = cb; }, drain() { return 0; }, async dispose() {} }) }
  );
  sockets.startManualClientServerConnections();
  sockets.replaceAutomaticClientServerDescriptors('orders', [{
    channelName: 'orders', serverRid: 'server-1', lifecycleGeneration: 1n,
    descriptorRevision: 1n, endpoint: automaticEndpoint, weight: 100,
    state: framework.ZLinkFrameworkRuntimeState.Serving, securityIdentity: 'default',
    ownerId: 'owner-1', leaseGeneration: 1n, updatedAt: new Date()
  }]);
  emitMonitor({ nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
    routingId: 'server-1', localAddr: '', remoteAddr: automaticEndpoint, value: 0n, readyEdge: false, connectionId: 1n });
  manualHandle.disconnect(manualEndpoint);
  assert.deepEqual(disconnects, [manualEndpoint]);
  assert.equal(sockets.clientServerAutomaticDescriptors('orders').length, 1);
  await sockets.dispose();
});

test('3.2 Two manual loopback endpoints for same-process Server open only one connection using the first-registered address', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'local-srv', weight: 100 },
        client: { manualConnections: ['tcp://localhost:49152', 'tcp://127.0.0.1:49152'] },
        sendHandlers: [{ packetName: 'Notice', handler: { handle() {} } }]
      }
    }
  });
  const connected = [];
  const disconnected = [];
  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: undefined,
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setChannelName() {},
    setRoutingId() {},
    bind() {
      this.lastEndpoint = 'tcp://127.0.0.1:49152';
    },
    connect() {},
    disconnect() {},
    async dispose() {}
  };
  const fakeDealer = {
    nativeInstance: {},
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: -1,
    setChannelName() {},
    setRoutingId() {},
    connect(ep) {
      connected.push(ep);
    },
    disconnect(ep) {
      disconnected.push(ep);
    },
    recv() { return undefined; },
    async dispose() {}
  };
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket: () => fakeRouter,
      createDealerSocket: () => fakeDealer
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent() {},
        drain() { return 0; },
        async dispose() {}
      })
    }
  );
  const clientConfig = registration.channels.get('orders').client;
  const connections = endpointConnections(clientConfig, clientConfig.manualConnections);
  sockets.startLocalClientServerConnections();
  sockets.startManualClientServerConnections();

  assert.deepEqual(
    connected,
    ['tcp://localhost:49152'],
    'two manual loopback endpoints pointing to the same-process Server must collapse to one connection using the first-registered address'
  );

  // Removing the first-registered manual endpoint promotes the second manual alias.
  connections.disconnect('tcp://localhost:49152');
  assert.deepEqual(disconnected, ['tcp://localhost:49152']);
  assert.deepEqual(connected, ['tcp://localhost:49152', 'tcp://127.0.0.1:49152']);
  await sockets.dispose();
});

for (const weight of [100, 0]) {
  test(`3.2 Same-process Server loopback alias replacement removes the old connection at weight ${weight}`, async () => {
    const registration = internal.createFrameworkRegistration({
      channels: {
        orders: {
          server: { bind: 'tcp://127.0.0.1:0', routingId: 'local-srv', weight: 100 },
          client: { manualConnections: [] },
          sendHandlers: [{ packetName: 'Notice', handler: { handle() {} } }]
        }
      }
    });
    const connected = [];
    const disconnected = [];
    const active = new Set();
    let maximumActive = 0;
    let emitMonitor;
    const fakeRouter = {
      nativeInstance: {},
      lastEndpoint: undefined,
      peerWeight: 100,
      sendHighWaterMark: 0,
      receiveHighWaterMark: 0,
      sendTimeoutMs: -1,
      maxMessageSize: -1,
      setChannelName() {},
      setRoutingId() {},
      bind() {
        this.lastEndpoint = 'tcp://127.0.0.1:49152';
      },
      connect() {},
      disconnect() {},
      async dispose() {}
    };
    const fakeDealer = {
      nativeInstance: {},
      peerWeight: 100,
      sendHighWaterMark: 0,
      receiveHighWaterMark: 0,
      sendTimeoutMs: -1,
      maxMessageSize: -1,
      setChannelName() {},
      setRoutingId() {},
      connect(endpoint) {
        connected.push(endpoint);
        active.add(endpoint);
        maximumActive = Math.max(maximumActive, active.size);
      },
      disconnect(endpoint) {
        disconnected.push(endpoint);
        active.delete(endpoint);
      },
      recv() {
        return undefined;
      },
      async dispose() {}
    };
    const sockets = new internal.ZLinkChannelSocketRegistry(
      registration,
      { createRouterSocket: () => fakeRouter, createDealerSocket: () => fakeDealer },
      {},
      {
        openSocketMonitor: () => ({
          nativeInstance: {},
          onEvent(cb) {
            emitMonitor = cb;
          },
          drain() {
            return 0;
          },
          async dispose() {}
        })
      }
    );
    const clientConfig = registration.channels.get('orders').client;
    const connections = endpointConnections(clientConfig, clientConfig.manualConnections);
    sockets.startLocalClientServerConnections();
    sockets.startManualClientServerConnections();
    const oldEndpoint = connected[0];
    assert.ok(oldEndpoint, 'the local Server endpoint is connected first');
    emitMonitor({
      nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
      routingId: 'local-srv',
      localAddr: '',
      remoteAddr: oldEndpoint,
      value: BigInt(weight),
      readyEdge: false,
      connectionId: 1n
    });

    connections.connect('tcp://localhost:49152');

    assert.deepEqual(
      disconnected,
      [oldEndpoint],
      'remove the old endpoint before connecting its alias'
    );
    assert.deepEqual(connected, [oldEndpoint, 'tcp://localhost:49152']);
    assert.equal(maximumActive, 1, 'the old and replacement connections never overlap');
    await sockets.dispose();
  });
}

test('3.3 Status snapshot query never swallows state-change notifications for active observers', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: ['tcp://10.0.0.1:9401'] } } }
  });
  let pendingMonitorEvent;
  let onMonitorEvent;
  let attemptState = zlink.ConnectionAttemptState.Connecting;
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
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
        connectionAttemptsSnapshot: () => [
          { endpoint: 'tcp://10.0.0.1:9401', state: attemptState }
        ],
        recv() { return undefined; },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent(cb) { onMonitorEvent = cb; },
        drain() {
          if (pendingMonitorEvent === undefined) return 0;
          const ev = pendingMonitorEvent;
          pendingMonitorEvent = undefined;
          onMonitorEvent(ev);
          return 1;
        },
        async dispose() {}
      })
    }
  );
  sockets.startManualClientServerConnections();

  const projection = new internal.ZLinkClientServerRuntimeProjection(() => ({
    clientServerTopology: (name) => ({
      localRole: 'client',
      descriptors: sockets.clientServerActiveTargets(name)
    }),
    observeClientServerTopology(name, cb) {
      const src = sockets.clientServerMonitoringSource(name);
      src.onChange(cb);
      return () => {
        void src.dispose();
      };
    }
  }));

  const events = projection.observe('orders')[Symbol.asyncIterator]();
  const initial = (await events.next()).value.status;
  assert.equal(initial.sequence, 1n);
  assert.equal(initial.readyTargetCount, 0);

  // Queue a monitor event that has not been drained yet, then call snapshot() directly!
  attemptState = zlink.ConnectionAttemptState.Connected;
  pendingMonitorEvent = {
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'srv-a',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 1n,
    readyEdge: true,
    connectionId: 1n
  };
  const snap = projection.snapshot('orders');
  assert.equal(snap.sequence, 2n);
  assert.equal(snap.readyTargetCount, 1);

  // Active observer MUST still receive sequence 2 (snapshot did NOT swallow the notification).
  const observed = (await events.next()).value.status;
  assert.equal(observed.sequence, 2n);
  assert.equal(observed.readyTargetCount, 1);

  await events.return();
  projection.stopObservers();
  await sockets.dispose();
});

test('3.4 Late monitor events for an endpoint removed from the connected set are ignored', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: ['tcp://10.0.0.1:9401'] } } }
  });
  let emitMonitor;
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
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
        connectionAttemptsSnapshot: () => [
          { endpoint: 'tcp://10.0.0.1:9401', state: zlink.ConnectionAttemptState.Connecting }
        ],
        recv() { return undefined; },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent(cb) { emitMonitor = cb; },
        drain() { return 0; },
        async dispose() {}
      })
    }
  );
  const clientConfig = registration.channels.get('orders').client;
  const connections = endpointConnections(clientConfig, clientConfig.manualConnections);
  sockets.startManualClientServerConnections();

  // Remove the endpoint from the connected set.
  connections.disconnect('tcp://10.0.0.1:9401');
  assert.equal(sockets.clientServerActiveTargets('orders').length, 0);

  // Late ConnectionReady and PeerAdmissionChanged for the removed endpoint arrive from Core monitor.
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'stale-srv',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 1n,
    readyEdge: true,
    connectionId: 9n
  });
  emitMonitor({
    nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
    routingId: 'stale-srv',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 50n,
    connectionId: 9n
  });

  // Connect a DIFFERENT endpoint; stale-srv must NOT appear or contaminate peer state!
  assert.equal(sockets.clientServerActiveTargets('orders').length, 0);
  connections.connect('tcp://10.0.0.1:9401');
  // Re-adding the endpoint before a fresh ConnectionReady must start clean (no stale ready/RID).
  assert.equal(
    sockets.clientServerActiveTargets('orders').length,
    0,
    'late monitor events after disconnect must not resurrect stale RID/ready state on re-add'
  );
  await sockets.dispose();
});

test('3.5 Continuous unsolicited server messages are capped per drain turn so completions are not starved and every message logs ProtocolError', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: ['tcp://10.0.0.1:9401'] } } }
  });
  const TOTAL_UNSOLICITED = 200;
  let remaining = TOTAL_UNSOLICITED;
  let eventLoopHandler;
  const reported = [];
  let completionRanBeforeAllDrained = false;

  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
        nativeInstance: {},
        peerWeight: 100,
        sendHighWaterMark: 0,
        receiveHighWaterMark: 0,
        sendTimeoutMs: -1,
        maxMessageSize: -1,
        setChannelName() {},
        setRoutingId() {},
        setEventLoopHandler(handler) {
          eventLoopHandler = handler;
        },
        connect() {},
        disconnect() {},
        recv() {
          if (remaining <= 0) return undefined;
          remaining -= 1;
          return { close() {} };
        },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent() {},
        drain() { return 0; },
        async dispose() {}
      })
    },
    (error) => reported.push(error)
  );
  sockets.startManualClientServerConnections();

  // Schedule a completion callback on setImmediate right before triggering the receive flood.
  const completionDone = new Promise((resolve) => {
    setImmediate(() => {
      if (reported.length > 0 && reported.length < TOTAL_UNSOLICITED) {
        completionRanBeforeAllDrained = true;
      }
      resolve();
    });
  });

  // Trigger receiveReady on the DEALER socket while 200 unsolicited messages are queued.
  eventLoopHandler(true, false);

  // One synchronous wakeup must NOT drain all 200 messages at once (must yield after batch cap).
  assert.ok(
    reported.length > 0 && reported.length < TOTAL_UNSOLICITED,
    `expected bounded batch per wakeup (< ${TOTAL_UNSOLICITED}), synchronously drained ${reported.length}`
  );
  await completionDone;
  assert.equal(
    completionRanBeforeAllDrained,
    true,
    'queued completion turn must execute before draining all unsolicited messages'
  );

  // Remaining turns drain all 200 and log ProtocolError for EVERY single message.
  const deadline = Date.now() + 2_000;
  while (reported.length < TOTAL_UNSOLICITED && Date.now() < deadline) {
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.equal(reported.length, TOTAL_UNSOLICITED, 'every unsolicited message must report ProtocolError');
  assert.ok(
    reported.every(
      (err) =>
        err instanceof framework.ZLinkFrameworkException &&
        err.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
    )
  );
  await sockets.dispose();
});

test('ClientServer automatic Draining descriptor before any Core weight event reports default weight 100', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { storeInstance: new internal.ZLinkInMemoryLocationStore() }
  });
  let emitMonitor;
  const endpoint = 'tcp://127.0.0.1:9402';
  const sockets = new internal.ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket: () => ({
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
        connectionAttemptsSnapshot: () => [
          { endpoint, state: zlink.ConnectionAttemptState.Connected }
        ],
        recv() {
          return undefined;
        },
        async dispose() {}
      })
    },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent(cb) {
          emitMonitor = cb;
        },
        drain() {
          return 0;
        },
        async dispose() {}
      })
    }
  );
  try {
    const baseDescriptor = {
      channelName: 'orders',
      serverRid: 'server-draining',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      endpoint,
      weight: 0,
      state: framework.ZLinkFrameworkRuntimeState.Draining,
      securityIdentity: 'default',
      ownerId: 'owner-1',
      leaseGeneration: 1n,
      updatedAt: new Date()
    };
    sockets.replaceAutomaticClientServerDescriptors('orders', [baseDescriptor]);
    let targets = sockets.clientServerActiveTargets('orders');
    assert.equal(targets.length, 1);
    assert.equal(targets[0].state, 'retiring');
    assert.equal(
      targets[0].weight,
      100,
      'before Core reports PeerAdmissionChanged, weight must remain default 100 even for a weight-0 Draining descriptor'
    );

    sockets.replaceAutomaticClientServerDescriptors('orders', [
      {
        ...baseDescriptor,
        descriptorRevision: 2n,
        state: framework.ZLinkFrameworkRuntimeState.Serving
      }
    ]);
    targets = sockets.clientServerActiveTargets('orders');
    assert.equal(targets.length, 1);
    assert.equal(
      targets[0].weight,
      100,
      'before Core reports PeerAdmissionChanged, weight must remain default 100 even for a weight-0 Serving descriptor'
    );

    emitMonitor({
      nativeEvent: internal.ZLinkSocketNativeEventType.PeerAdmissionChanged,
      routingId: 'server-draining',
      localAddr: '',
      remoteAddr: endpoint,
      value: 0n,
      readyEdge: false,
      connectionId: 1n
    });
    targets = sockets.clientServerActiveTargets('orders');
    assert.equal(targets[0].weight, 0, 'once Core reports weight 0, snapshot must reflect 0');
  } finally {
    await sockets.dispose();
  }
});
