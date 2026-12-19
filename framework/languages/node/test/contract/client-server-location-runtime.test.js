const { allocateRecordBuffer, serviceRecord, serviceHead } = require('./helpers/framework-record');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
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
  ZLinkChannelReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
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
const clientServerWire = require('../../packages/framework/dist/runtime/channels/client-server-service-wire');
const protobufServiceWire = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  CONSTANTS: serviceWireConstants
} = require('../../packages/framework/dist/runtime/protocol/generated/service_wire_validator.generated');

function decodeClientServerFrame(frame) {
  return clientServerWire.decodeClientServerControl([frame]);
}

function truncatedClientServerProbe() {
  const probe = clientServerWire.encodeClientServerLivenessProbe(1n);
  // Preserve both message lengths and leave the probeId varint unterminated.
  probe[probe.length - 1] |= 0x80;
  return probe;
}

function assertTruncatedProbeError(error) {
  assert.ok(error instanceof protobufServiceWire.ServiceWireParseError);
  assert.equal(error.message, 'Could not parse service wire ServiceRecord.');
  assert.ok(error.cause instanceof RangeError);
  assert.match(error.cause.message, /^index out of range: \d+ \+ 1 > \d+$/);
}

const submissionResult = require('../../packages/framework/dist/runtime/messaging/submission-result');
const routingIds = require('../../packages/framework/dist/runtime/routing-id');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node');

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

test('ClientServer service wire preserves opaque server RID bytes and rejects malformed UTF-8 text', () => {
  const owner = { token: { ownerId: 'owner', leaseGeneration: 1n } };
  const opaqueRid = routingIds.decodeRoutingId('opaque-server', 'ff00fe');
  const admitted = decodeClientServerFrame(
    clientServerWire.encodeClientServerAdmit(descriptor(owner, { serverRid: opaqueRid }), 4096)
  );
  assert.equal(admitted.kind, 'admit');
  assert.equal(routingIds.encodeRoutingIdStorageHex(admitted.admission.serverRid), 'ff00fe');

  const channelName = 'canonical-utf8-channel';
  const malformed = Buffer.from(
    clientServerWire.encodeClientServerHello({
      channelName,
      securityIdentity: 'cluster-a',
      normalizedEffectiveMaxMessageBytes: 4096
    })
  );
  const channelOffset = malformed.indexOf(Buffer.from(channelName, 'utf8'));
  assert.ok(channelOffset > 0);
  malformed[channelOffset] = 0xff;
  assert.throws(
    () => decodeClientServerFrame(malformed),
    (error) =>
      error instanceof protobufServiceWire.ServiceWireParseError &&
      error.cause instanceof TypeError &&
      error.cause.code === 'ERR_ENCODING_INVALID_ENCODED_DATA'
  );

  const invalidChannelName = {
    name: 'ServiceWireValidationError',
    field: 'hello.admission.case_2.clientServer.case_1.channelName',
    rule: 'text8'
  };
  for (const invalid of ['', 'nul\0channel', '\ud800']) {
    assert.throws(
      () => clientServerWire.encodeClientServerHello({
        channelName: invalid,
        securityIdentity: 'cluster-a',
        normalizedEffectiveMaxMessageBytes: 4096
      }),
      invalidChannelName
    );
  }

  const nulText = Buffer.from(
    clientServerWire.encodeClientServerHello({
      channelName: 'nul-channel',
      securityIdentity: 'cluster-a',
      normalizedEffectiveMaxMessageBytes: 4096
    })
  );
  const nulOffset = nulText.indexOf(Buffer.from('nul-channel', 'utf8'));
  assert.ok(nulOffset > 0);
  nulText[nulOffset] = 0;
  assert.throws(() => decodeClientServerFrame(nulText), invalidChannelName);

  assert.throws(
    () =>
      clientServerWire.encodeClientServerAdmit(
        descriptor(owner, { serverRid: { toHex: () => 'aa'.repeat(256) } }),
        4096
      ),
    {
      name: 'ServiceWireValidationError',
      field: 'admit.admission.case_2.clientServer.case_2.serverRid',
      rule: 'rid'
    }
  );
});

test('ClientServer v2 accepts HELLO and observes invalid records without guessing a reply', () => {
  const server = descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } });
  const replies = [];
  const diagnostics = [];
  const sockets = Object.assign(Object.create(ZLinkChannelSocketRegistry.prototype), {
    clientServerServerPeers: new Map(),
    clientServerServerDescriptors: new Map([['orders', server]]),
    ensureClientServerLivenessTimer() {},
    oneWayFailureSink: (error) => diagnostics.push(error)
  });
  const router = {
    maxMessageSize: 8192,
    reply(_rid, token, message) {
      replies.push({ token, control: decodeClientServerFrame(message.data()) });
    }
  };
  const token = {};
  const hello = clientServerWire.encodeClientServerHello({
    channelName: 'orders',
    securityIdentity: 'cluster-a',
    normalizedEffectiveMaxMessageBytes: 4096
  });
  const value = protobufServiceWire.parseServiceWireMessage('ServiceRecord', serviceHead([hello]));
  assert.equal(value.command, 'hello');
  assert.equal(value.hello.wireMajor, serviceWireConstants.wireMajor);
  const wrongVersion = protobufServiceWire.encodeServiceWireMessage('ServiceRecord', {
    hello: { ...value.hello, wireMajor: serviceWireConstants.wireMajor - 1 }
  });
  function receive(frames, replyToken = token) {
    const parts = frames.map((bytes) => zlink.Message.from(bytes));
    try {
      assert.equal(sockets.tryHandleClientServerControl('orders', {
        parts, replyToken, routingId: 'client'
      }, router), true);
    } finally {
      for (const part of parts) part.close();
    }
  }

  receive(serviceRecord([serviceHead([hello]), Buffer.from('unexpected payload')]));
  receive(serviceRecord([Buffer.from([0x0a, 0x7f])]));
  receive([hello], null);
  assert.equal(replies.length, 0);
  assert.equal(sockets.clientServerServerPeersForChannel('orders').has('client'), false);
  assert.equal(diagnostics.length, 3);
  assert.equal(diagnostics[0].cause.rule, 'payload-descriptor-frame');
  assert.equal(diagnostics[1].cause.name, 'ServiceWireParseError');
  assert.match(diagnostics[2].cause.message, /Unexpected hello/);

  receive(serviceRecord([wrongVersion]));
  assert.deepEqual(replies[0], {
    token,
    control: {
      kind: 'reject',
      reason: clientServerWire.ClientServerRejectReason.ProtocolVersionUnsupported
    }
  });
  assert.equal(diagnostics[3].cause.rule, 'wire-major');
  receive([hello]);
  assert.equal(replies.length, 2);
  assert.equal(replies[1].token, token);
  assert.equal(replies[1].control.kind, 'admit');
  assert.equal(replies[1].control.admission.normalizedEffectiveMaxMessageBytes, 4096);
});

test('dedicated ClientServer descriptor store fences immutable identity and mutable revision', async () => {
  const store = new internal.ZLinkInMemoryLocationStore(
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
        client: { manualConnections: [] },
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
  const connectionDealer = socket('connection-dealer');
  let socketsCreated = 0;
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
        return socketsCreated++ === 0 ? dealer : connectionDealer;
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
        return { onEvent() {}, async dispose() {} };
      }
    },
    undefined,
    queue
  );

  sockets.clientDealer('orders');
  sockets.openClientServerConnection('orders', 'pressure-connection', 'tcp://127.0.0.1:9404', {
    onTransportReady() {},
    onTransportUnavailable() {}
  });
  sockets.channelRouter('orders');
  assert.equal('setReceiveFlowState' in dealer, false);
  assert.equal('setReceiveFlowState' in connectionDealer, false);
  assert.deepEqual(
    calls.filter((call) => call.startsWith('router:')),
    ['router:flow:0', 'router:bind']
  );
  const permits = [];
  for (let index = 0; index < 4; index += 1) permits.push(await queue.acquire(undefined, 'remote'));
  assert.deepEqual(
    calls.filter((call) => call.startsWith('dealer:flow:')),
    []
  );
  assert.deepEqual(
    calls.filter((call) => call.startsWith('connection-dealer:flow:')),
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
  for (let index = 0; index < 4; index += 1)
    afterDispose.push(await queue.acquire(undefined, 'remote'));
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
  for (let index = 0; index < 4; index += 1) permits.push(await queue.acquire(undefined, 'remote'));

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
  for (let index = 0; index < 4; index += 1) permits.push(await queue.acquire(undefined, 'remote'));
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
    const requests = [];
    let dealerMonitor;
    dealer.connect = (endpoint) => {
      dealer.connected = endpoint;
    };
    dealer.request = physicalRequest(
      (message) =>
        new Promise((resolve, reject) => {
          requests.push({ frame: Buffer.from(message.data()), resolve, reject });
        })
    );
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
            async dispose() {}
          };
        }
      }
    );
    sockets.startLocalClientServerConnections();
    return { sockets, dealer, requests, dealerMonitor };
  };

  for (const [weight, expectedReady] of [
    [75, true],
    [0, false]
  ]) {
    const local = createLocal(weight);
    const identity = local.sockets.clientServerServerIdentity('orders');
    assert.equal(local.dealer.connected, identity.endpoint);
    assert.equal(local.sockets.clientDealerForOutbound('orders'), undefined);

    local.dealerMonitor({
      nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
      routingId: identity.serverRid,
      remoteAddr: identity.endpoint
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(decodeClientServerFrame(local.requests[0].frame).kind, 'hello');
    local.requests[0].resolve([
      zlink.Message.from(
        clientServerWire.encodeClientServerAdmit(
          {
            ...descriptor({ token: { ownerId: 'local', leaseGeneration: 1n } }),
            serverRid: identity.serverRid,
            lifecycleGeneration: identity.lifecycleGeneration,
            endpoint: identity.endpoint,
            weight,
            securityIdentity: 'default'
          },
          4096
        )
      )
    ]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(local.sockets.clientDealerForOutbound('orders') === local.dealer, expectedReady);
    await local.sockets.dispose();
  }
});

test('production ClientServer outbound socket selection uses admitted descriptor weights', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const dealers = [];
  const adapter = {
    createDealerSocket() {
      const dealer = fakeDealer(`dealer-${dealers.length}`);
      dealers.push(dealer);
      return dealer;
    },
    createReadablePoller() {
      return readyPoller();
    }
  };
  const monitoringAdapter = {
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
  };
  const sockets = new ZLinkChannelSocketRegistry(registration, adapter, {}, monitoringAdapter);
  sockets.openClientServerConnection('orders', 'orders-a:7', 'tcp://10.0.0.1:9401', {
    onTransportReady() {},
    onTerminated() {}
  });
  sockets.openClientServerConnection('orders', 'orders-b:7', 'tcp://10.0.0.2:9401', {
    onTransportReady() {},
    onTerminated() {}
  });
  assert.equal(sockets.clientDealerForOutbound('orders'), undefined);
  sockets.admitClientServerConnection(discoveryDescriptor('server-a', 1), 'orders-a:7');
  sockets.admitClientServerConnection(discoveryDescriptor('server-b', 3), 'orders-b:7');

  const selected = Array.from({ length: 8 }, () => sockets.clientDealerForOutbound('orders').id);
  assert.deepEqual(selected, [
    'dealer-1',
    'dealer-0',
    'dealer-1',
    'dealer-1',
    'dealer-1',
    'dealer-0',
    'dealer-1',
    'dealer-1'
  ]);
  sockets.admitClientServerConnection(
    {
      ...discoveryDescriptor('server-a', 0),
      descriptorRevision: 2n
    },
    'orders-a:7'
  );
  assert.deepEqual(
    Array.from({ length: 4 }, () => sockets.clientDealerForOutbound('orders').id),
    ['dealer-1', 'dealer-1', 'dealer-1', 'dealer-1']
  );
  sockets.admitClientServerConnection(
    {
      ...discoveryDescriptor('server-b', 3),
      descriptorRevision: 2n,
      state: 'retiring'
    },
    'orders-b:7'
  );
  assert.equal(sockets.clientDealerForOutbound('orders'), undefined);
  await sockets.dispose();
});

test('ClientServer creation cleanup retains only the failed dealer', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const dealer = fakeDealer('monitor-failure');
  let dealerDisposed = false;
  let dealerCloseAttempts = 0;
  const closeFailure = new Error('first startup close failed');
  dealer.dispose = async () => {
    if (++dealerCloseAttempts === 1) throw closeFailure;
    dealerDisposed = true;
  };
  let pollerDisposed = 0;
  const reported = [];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        return dealer;
      },
      createReadablePoller() {
        return {
          wait() {
            return false;
          },
          waitForReadable(signal) {
            return new Promise((resolve) => {
              if (signal?.aborted === true) resolve(false);
              else signal?.addEventListener('abort', () => resolve(false), { once: true });
            });
          },
          markDrained() {},
          dispose() {
            pollerDisposed += 1;
          }
        };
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

  assert.throws(
    () =>
      sockets.openClientServerConnection('orders', 'monitor-failure', 'tcp://10.0.0.1:9401', {
        onTransportReady() {},
        onTerminated() {}
      }),
    /monitor setup failed/
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(reported, [closeFailure]);
  assert.equal(dealerDisposed, false);
  assert.equal(pollerDisposed, 1);
  await sockets.dispose();
  assert.equal(dealerDisposed, true);
  assert.equal(dealerCloseAttempts, 2);
  assert.equal(pollerDisposed, 1);
});

test('automatic and manual ClientServer sources share one physical connection until the last alias closes', async () => {
  const createSockets = () => {
    const registration = internal.createFrameworkRegistration({
      channels: { orders: { client: { manualConnections: [] } } },
      locations: { useInMemoryStores: true }
    });
    const dealers = [];
    const sockets = new ZLinkChannelSocketRegistry(
      registration,
      {
        createDealerSocket() {
          const dealer = fakeDealer(`physical-${dealers.length}`);
          dealer.disposed = false;
          dealer.dispose = async () => {
            dealer.disposed = true;
          };
          dealers.push(dealer);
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
    return { sockets, dealers };
  };
  const descriptor = discoveryDescriptor('server-a', 100);

  const forward = createSockets();
  forward.sockets.openClientServerConnection('orders', 'automatic', descriptor.advertisedEndpoint, {
    onTransportReady() {},
    onTerminated() {}
  });
  forward.sockets.openClientServerConnection('orders', 'manual', descriptor.advertisedEndpoint, {
    onTransportReady() {},
    onTerminated() {}
  });
  assert.equal(forward.sockets.admitClientServerConnection(descriptor, 'automatic'), true);
  assert.equal(forward.sockets.admitClientServerConnection(descriptor, 'manual'), true);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(forward.dealers[1].disposed, true);
  assert.equal(forward.sockets.clientDealerForOutbound('orders'), forward.dealers[0]);
  await forward.sockets.closeClientServerConnection('manual');
  assert.equal(forward.dealers[0].disposed, false);
  assert.equal(forward.sockets.clientDealerForOutbound('orders'), forward.dealers[0]);
  await forward.sockets.dispose();

  const reverse = createSockets();
  reverse.sockets.openClientServerConnection('orders', 'manual', descriptor.advertisedEndpoint, {
    onTransportReady() {},
    onTerminated() {}
  });
  reverse.sockets.openClientServerConnection('orders', 'automatic', descriptor.advertisedEndpoint, {
    onTransportReady() {},
    onTerminated() {}
  });
  assert.equal(reverse.sockets.admitClientServerConnection(descriptor, 'manual'), true);
  assert.equal(reverse.sockets.admitClientServerConnection(descriptor, 'automatic'), true);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(reverse.dealers[1].disposed, true);
  await reverse.sockets.closeClientServerConnection('manual');
  assert.equal(reverse.dealers[0].disposed, false);
  assert.equal(reverse.sockets.clientDealerForOutbound('orders'), reverse.dealers[0]);
  await reverse.sockets.dispose();
});

test('manual ClientServer endpoints use dedicated monitored admission and reconnect', async () => {
  const endpoint = 'tcp://10.0.0.1:9401';
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [endpoint] } } }
  });
  const dealers = [];
  const connects = [];
  let monitorHandler;
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        const dealer = fakeDealer(`manual-${dealers.length}`);
        dealer.requests = [];
        dealer.connect = (value) => {
          dealer.connected = value;
          connects.push(value);
        };
        dealer.request = physicalRequest(
          (message) =>
            new Promise((resolve, reject) => {
              dealer.requests.push({ frame: Buffer.from(message.data()), resolve, reject });
            })
        );
        dealers.push(dealer);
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
          onEvent(handler) {
            monitorHandler = handler;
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
  assert.equal(dealers.length, 1);
  assert.equal(dealers[0].connected, endpoint);
  assert.equal(sockets.clientDealerForOutbound('orders'), undefined);

  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(
    decodeClientServerFrame(dealers[0].requests[0].frame).kind,
    'hello'
  );
  dealers[0].requests[0].resolve([
    zlink.Message.from(
      clientServerWire.encodeClientServerAdmit(
        {
          ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
          securityIdentity: 'default'
        },
        4096
      )
    )
  ]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(sockets.clientDealerForOutbound('orders'), dealers[0]);

  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  assert.equal(sockets.clientDealerForOutbound('orders'), undefined);
  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(dealers[0].requests.length, 2);
  assert.deepEqual(connects, [endpoint]);
  await sockets.dispose();
});

test('manual ClientServer admission accepts an opaque binary server RID', async () => {
  const endpoint = 'tcp://10.0.0.1:9401';
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [endpoint] } } }
  });
  const dealers = [];
  const failures = [];
  let monitorHandler;
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createDealerSocket() {
        const dealer = fakeDealer('manual-binary');
        dealer.requests = [];
        dealer.connect = () => {};
        dealer.request = physicalRequest(
          (message) =>
            new Promise((resolve, reject) => {
              dealer.requests.push({ frame: Buffer.from(message.data()), resolve, reject });
            })
        );
        dealers.push(dealer);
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
          onEvent(handler) {
            monitorHandler = handler;
          },
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    },
    (error) => failures.push(error)
  );

  sockets.startManualClientServerConnections();
  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  await new Promise((resolve) => setImmediate(resolve));
  const opaqueRid = routingIds.decodeRoutingId('opaque-server', 'ff00fe0102');
  assert.equal(typeof opaqueRid, 'object');
  dealers[0].requests[0].resolve([
    zlink.Message.from(
      clientServerWire.encodeClientServerAdmit(
        {
          ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
          serverRid: opaqueRid,
          securityIdentity: 'default'
        },
        4096
      )
    )
  ]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(failures, []);
  assert.equal(sockets.clientDealerForOutbound('orders'), dealers[0]);
  await sockets.dispose();
});

test('manual ClientServer admission timeout retries hello on the same physical connection', async () => {
  const endpoint = 'tcp://10.0.0.1:9401';
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [endpoint] } } }
  });
  const dealer = fakeDealer('manual-timeout');
  const requests = [];
  const connects = [];
  dealer.connect = (value) => connects.push(value);
  dealer.request = physicalRequest(
    (message) =>
      new Promise((resolve, reject) => {
        requests.push({ frame: Buffer.from(message.data()), resolve, reject });
      })
  );
  let monitorHandler;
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
          onEvent(handler) {
            monitorHandler = handler;
          },
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    }
  );
  try {
    sockets.startManualClientServerConnections();
    monitorHandler({
      nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
      routingId: 'server-a',
      remoteAddr: endpoint,
      value: 1n
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(requests.length, 1);

    requests[0].reject(new ZLinkBackendResultError('request', RequestResult.TimedOut));
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(requests.length, 2);
    assert.equal(decodeClientServerFrame(requests[1].frame).kind, 'hello');
    assert.deepEqual(connects, [endpoint]);

    requests[1].resolve([
      zlink.Message.from(
        clientServerWire.encodeClientServerAdmit(
          {
            ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
            securityIdentity: 'default'
          },
          4096
        )
      )
    ]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(sockets.clientDealerForOutbound('orders'), dealer);
    assert.deepEqual(connects, [endpoint]);
  } finally {
    await sockets.dispose();
  }
});

for (const cause of ['malformed control', 'invalid pushed control', 'liveness deadline']) {
  test(`ClientServer ${cause} restarts admission on the retained connect intent`, async () => {
    const endpoint = 'tcp://10.0.0.1:9401';
    const registration = internal.createFrameworkRegistration({
      channels: { orders: { client: { manualConnections: [endpoint] } } }
    });
    const dealer = fakeDealer('termination');
    const calls = [];
    const inbound = [];
    const diagnostics = [];
    const requests = [];
    dealer.connect = (value) => calls.push(`connect:${value}`);
    dealer.disconnect = (value) => calls.push(`disconnect:${value}`);
    dealer.recv = () => inbound.shift();
    dealer.request = physicalRequest(
      (message) =>
        new Promise((resolve) => {
          requests.push({ frame: Buffer.from(message.data()), resolve });
        })
    );
    let onEvent;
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
            onEvent(handler) {
              onEvent = handler;
            },
            drain() {
              return 0;
            },
            async dispose() {}
          };
        }
      },
      (error) => diagnostics.push(error)
    );
    const emit = (nativeEvent, remoteAddr = endpoint, value = 1n) =>
      onEvent({
        nativeEvent,
        remoteAddr,
        value,
        routingId: 'server-a'
      });
    const events = internal.ZLinkSocketNativeEventType;
    const admit = async (index) => {
      assert.equal(decodeClientServerFrame(requests[index].frame).kind, 'hello');
      requests[index].resolve([
        zlink.Message.from(
          clientServerWire.encodeClientServerAdmit(
            descriptor(
              { token: { ownerId: 'owner', leaseGeneration: 1n } },
              {
                securityIdentity: 'default'
              }
            ),
            4096
          )
        )
      ]);
      await new Promise((resolve) => setImmediate(resolve));
    };
    try {
      sockets.startManualClientServerConnections();
      emit(events.ConnectionReady);
      await admit(0);
      assert.equal(sockets.clientDealerForOutbound('orders'), dealer);
      if (cause !== 'liveness deadline') {
        if (cause === 'malformed control') {
          assert.throws(
            () => decodeClientServerFrame(serviceRecord([serviceHead([clientServerWire.encodeClientServerLivenessProbe(1n)]).subarray(0, -1)])[0]),
            (error) =>
              error instanceof protobufServiceWire.ServiceWireParseError &&
              error.cause instanceof RangeError &&
              error.cause.message === 'index out of range'
          );
        }
        inbound.push(
          receivedControl(
            cause === 'malformed control'
              ? truncatedClientServerProbe()
              : clientServerWire.encodeClientServerReject(
                  clientServerWire.ClientServerRejectReason.ProtocolVersionUnsupported
                )
          )
        );
        sockets.tickClientServerLiveness();
        assert.equal(diagnostics.length, 1);
        if (cause === 'malformed control') {
          assertTruncatedProbeError(diagnostics[0]);
        } else {
          assert.equal(diagnostics[0].name, 'ZLinkConfigurationException');
          assert.match(diagnostics[0].message, /invalid pushed control record/);
        }
      } else {
        sockets.tickClientServerLiveness(performance.now() + 15_001);
      }
      // Only the logical admission ends. Core keeps the endpoint connect
      // intent (transport liveness §6), and the handshake restarts at once on
      // the existing admission path.
      assert.equal(sockets.clientDealerForOutbound('orders'), undefined);
      assert.deepEqual(calls, [`connect:${endpoint}`]);
      assert.equal(requests.length, 2);
      await admit(1);
      assert.equal(sockets.clientDealerForOutbound('orders'), dealer);

      // A transport disconnect fences the admission; the Framework neither
      // disconnects nor reconnects the endpoint, and the next READY re-admits.
      emit(events.Disconnected);
      assert.equal(sockets.clientDealerForOutbound('orders'), undefined);
      emit(events.ConnectionReady, endpoint, 0n);
      assert.equal(requests.length, 2);
      emit(events.ConnectionReady);
      assert.equal(requests.length, 3);
      await admit(2);
      assert.equal(sockets.clientDealerForOutbound('orders'), dealer);
      assert.deepEqual(calls, [`connect:${endpoint}`]);
    } finally {
      await sockets.dispose();
    }
  });
}

for (const transport of ['inproc', 'tcp']) {
  test(`native ${transport} ClientServer readmits malformed pushed control without a connect loop`, async () => {
    const factory = new ZLinkNodeBackendAdapterFactory();
    const adapter = factory.createChannelAdapter();
    const monitoring = factory.createMonitoringAdapter();
    const context = adapter.createContext();
    const router = adapter.createRouterSocket(context);
    const calls = [];
    const diagnostics = [];
    let dealerCount = 0;
    let helloCount = 0;
    let clientRid;
    router.nativeInstance.options.handover = true;
    router.setRoutingId('server-a');
    router.bind(transport === 'tcp' ? 'tcp://127.0.0.1:0' : 'inproc://cs-reconnect-intent');
    const endpoint = router.lastEndpoint;
    const registration = internal.createFrameworkRegistration({
      channels: { orders: { client: { manualConnections: [endpoint] } } }
    });
    const createDealer = adapter.createDealerSocket.bind(adapter);
    adapter.createDealerSocket = (value) => {
      dealerCount += 1;
      const dealer = createDealer(value);
      for (const action of ['connect', 'disconnect']) {
        const perform = dealer[action].bind(dealer);
        dealer[action] = (address) => {
          calls.push({ kind: action, endpoint: address });
          perform(address);
        };
      }
      return dealer;
    };
    const openMonitor = monitoring.openSocketMonitor.bind(monitoring);
    monitoring.openSocketMonitor = (socket) => {
      const monitor = openMonitor(socket);
      monitor.onEvent((event) =>
        calls.push({
          kind: event.nativeEvent,
          endpoint: event.remoteAddr,
          value: String(event.value)
        })
      );
      return monitor;
    };
    const sockets = new ZLinkChannelSocketRegistry(
      registration,
      adapter,
      context,
      monitoring,
      (error) => diagnostics.push(error)
    );
    const readmit = async (expectedHellos) => {
      for (;;) {
        sockets.tickClientServerLiveness();
        const received = router.recv(1);
        if (received !== undefined) {
          try {
            assert.equal(received.parts.length, 1);
            const control = clientServerWire.decodeClientServerControl(received.parts.map((part) => part.data()));
            // Transport liveness §3: admission makes the first probe due immediately.
            // This raw Server must answer probes as well as the Hello exchange.
            if (control.kind === 'livenessProbe') {
              assert.ok(control.probeId > 0n);
              const ack = zlink.Message.from(
                clientServerWire.encodeClientServerLivenessAck(control.probeId)
              );
              try {
                router.reply(received.routingId, received.replyToken, ack);
              } finally {
                ack.close();
              }
              continue;
            }
            assert.equal(control.kind, 'hello');
            clientRid = received.routingId;
            helloCount += 1;
            const reply = zlink.Message.from(
              clientServerWire.encodeClientServerAdmit(
                descriptor(
                  { token: { ownerId: 'owner', leaseGeneration: 1n } },
                  {
                    endpoint,
                    securityIdentity: 'default'
                  }
                ),
                4096
              )
            );
            try {
              router.reply(received.routingId, received.replyToken, reply);
            } finally {
              reply.close();
            }
          } finally {
            received.close();
          }
        }
        if (
          helloCount === expectedHellos &&
          sockets.clientDealerForOutbound('orders') !== undefined
        )
          return;
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    };
    try {
      sockets.startManualClientServerConnections();
      await readmit(1);
      const malformed = zlink.Message.from(truncatedClientServerProbe());
      try {
        await router.send(clientRid, malformed);
      } finally {
        malformed.close();
      }
      await readmit(2);
      assert.equal(dealerCount, 1);
      assert.equal(helloCount, 2);
      assert.equal(diagnostics.length, 1);
      assertTruncatedProbeError(diagnostics[0]);
      // Core owns the endpoint reconnect (transport liveness §6): the
      // Framework re-admitted on the same connect intent without a
      // disconnect/connect of its own.
      assert.deepEqual(
        calls.filter((value) => value.kind === 'connect' || value.kind === 'disconnect'),
        [{ kind: 'connect', endpoint }]
      );
    } finally {
      await sockets.dispose();
      await router.dispose();
      await context.dispose();
    }
  });
}

test('manual ClientServer reconnect fences a late admission from the previous physical pipe', async () => {
  const endpoint = 'tcp://10.0.0.1:9401';
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [endpoint] } } }
  });
  const dealer = fakeDealer('manual-race');
  const requests = [];
  dealer.request = physicalRequest(
    (message) =>
      new Promise((resolve, reject) => {
        requests.push({ frame: Buffer.from(message.data()), resolve, reject });
      })
  );
  let monitorHandler;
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
          onEvent(handler) {
            monitorHandler = handler;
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
  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(requests.length, 1);

  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  monitorHandler({
    nativeEvent: internal.ZLinkSocketNativeEventType.ConnectionReady,
    routingId: 'server-a',
    remoteAddr: endpoint
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(requests.length, 2);

  const admitted = {
    ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
    securityIdentity: 'default'
  };
  requests[0].resolve([
    zlink.Message.from(clientServerWire.encodeClientServerAdmit(admitted, 4096))
  ]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(sockets.clientDealerForOutbound('orders'), undefined);

  requests[1].resolve([
    zlink.Message.from(clientServerWire.encodeClientServerAdmit(admitted, 4096))
  ]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(sockets.clientDealerForOutbound('orders'), dealer);
  await sockets.dispose();
});

test('ClientServer liveness ACK is fenced to the current probe and application traffic does not refresh it', async (t) => {
  const receivedAt = performance.now();
  t.mock.method(performance, 'now', () => receivedAt);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const dealer = fakeDealer('liveness');
  const requests = [];
  const inbound = [];
  const sent = [];
  const diagnostics = [];
  dealer.recv = () => inbound.shift();
  dealer.send = async (message) => {
    sent.push(Buffer.from(message.data()));
  };
  dealer.request = physicalRequest(
    (message) =>
      new Promise((resolve, reject) => {
        requests.push({ frame: Buffer.from(message.data()), resolve, reject });
      })
  );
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
          onEvent() {},
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    },
    (error) => diagnostics.push(error)
  );
  sockets.openClientServerConnection('orders', 'connection-a', 'tcp://10.0.0.1:9401', {
    onTransportReady() {},
    onTerminated() {}
  });
  sockets.admitClientServerConnection(discoveryDescriptor('server-a', 100), 'connection-a');

  const base = performance.now();
  inbound.push(receivedControl(clientServerWire.encodeClientServerLivenessProbe(91n)));
  await sockets.tickClientServerLiveness(base);
  const serverProbeAck = decodeClientServerFrame(sent[0]);
  assert.equal(serverProbeAck.kind, 'livenessAck');
  assert.equal(serverProbeAck.probeId, 91n);
  await sockets.tickClientServerLiveness(base + 5_001);
  const probe = decodeClientServerFrame(requests[0].frame);
  assert.equal(probe.kind, 'livenessProbe');
  await sockets.tickClientServerLiveness(base + 10_002);
  const retransmit = decodeClientServerFrame(requests[1].frame);
  assert.equal(retransmit.kind, 'livenessProbe');
  assert.equal(retransmit.probeId, probe.probeId);
  requests[0].resolve([
    zlink.Message.from(clientServerWire.encodeClientServerLivenessAck(probe.probeId + 1n))
  ]);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(diagnostics.length, 1);
  assert.match(diagnostics[0].message, /stale or duplicate liveness ACK/);
  await sockets.tickClientServerLiveness(base + 15_001);
  assert.equal(sockets.clientDealerForOutbound('orders'), undefined);
  await sockets.dispose();
});

test('ClientServer pushed descriptor updates reject stale and conflicting revisions as protocol errors', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const dealer = fakeDealer('updates');
  const inbound = [];
  dealer.recv = () => inbound.shift();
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
          onEvent() {},
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    }
  );
  sockets.openClientServerConnection('orders', 'connection-a', 'tcp://10.0.0.1:9401', {
    onTransportReady() {},
    onTerminated() {}
  });
  sockets.admitClientServerConnection(discoveryDescriptor('server-a', 100), 'connection-a');
  inbound.push(
    receivedControl(
      clientServerWire.encodeClientServerUpdate(
        {
          ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
          descriptorRevision: 2n,
          weight: 25,
          securityIdentity: 'cluster-a'
        },
        1024
      )
    )
  );
  await sockets.tickClientServerLiveness();
  assert.equal(sockets.clientServerActiveTargets('orders')[0].weight, 25);

  const connection = sockets.clientServerConnections.get('connection-a');
  assert.throws(
    () =>
      sockets.applyClientServerDescriptorUpdate(
        'connection-a',
        connection,
        decodeClientServerFrame(
          clientServerWire.encodeClientServerUpdate(
            {
              ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
              descriptorRevision: 3n,
              weight: 25,
              securityIdentity: 'cluster-a'
            },
            2048
          )
        ).admission
      ),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError &&
      /message bound/.test(error.message)
  );
  assert.equal(sockets.clientServerActiveTargets('orders')[0].weight, 25);

  assert.throws(
    () =>
      sockets.applyClientServerDescriptorUpdate(
        'connection-a',
        connection,
        decodeClientServerFrame(
          clientServerWire.encodeClientServerUpdate(
            {
              ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
              descriptorRevision: 1n,
              weight: 100,
              securityIdentity: 'cluster-a'
            },
            1024
          )
        ).admission
      ),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError && /stale/.test(error.message)
  );
  assert.equal(sockets.clientServerActiveTargets('orders')[0].weight, 25);

  assert.throws(
    () =>
      sockets.applyClientServerDescriptorUpdate(
        'connection-a',
        connection,
        decodeClientServerFrame(
          clientServerWire.encodeClientServerUpdate(
            {
              ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
              descriptorRevision: 2n,
              weight: 50,
              securityIdentity: 'cluster-a'
            },
            1024
          )
        ).admission
      ),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError && /conflicts/.test(error.message)
  );
  assert.equal(sockets.clientServerActiveTargets('orders')[0].weight, 25);
  await sockets.dispose();
});

test('ClientServer admits HELLO and dispatches the separate ChannelHeader record once', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:9401' },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const server = {
    ...descriptor({
      token: { ownerId: 'server-owner', leaseGeneration: 5n }
    }),
    updatedAt: new Date()
  };
  const hello = zlink.Message.from(
    clientServerWire.encodeClientServerHello({
      channelName: 'orders',
      securityIdentity: 'cluster-a',
      normalizedEffectiveMaxMessageBytes: 1024
    })
  );
  let reply;
  const pushedFrames = [];
  const application = channelEnvelope
    .encodeChannelEnvelopeParts(3, 'orders', 'notice', { value: 'application' }, undefined, undefined, undefined, undefined, false, undefined, allocateRecordBuffer)
    .map((part) => zlink.Message.from(part.data()));
  const received = [[hello], application].map((parts) => ({
    parts,
    replyToken: parts === application ? null : {},
    routingId: 'client-a',
    close() {
      for (const part of parts) part.close();
    }
  }));
  const router = {
    setChannelName() {},
    setRoutingId() {},
    bind() {},
    maxMessageSize: 4096,
    recv() {
      return received.shift();
    },
    reply(_routingId, _replyToken, message) {
      reply = Buffer.from(message.data());
    },
    async send(_routingId, message) {
      pushedFrames.push(Buffer.from(message.data()));
    },
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createRouterSocket: () => router },
    {}
  );
  assert.equal(sockets.channelRouter('orders'), router);
  sockets.setClientServerServerDescriptor(server, 'orders');
  const applicationDispatches = [];
  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    {
      async dispatch(record) {
        assert.equal(record.parts, application);
        const decodedHeader = channelEnvelope.decodeChannelHeader(record.parts, false, true);
        assert.equal(decodedHeader.channelName, 'orders');
        applicationDispatches.push(decodedHeader.messageName);
      }
    },
    undefined,
    (record, socket) => sockets.tryHandleClientServerControl('orders', record, socket),
    readyPoller(),
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration())
  );
  const controller = new AbortController();
  const running = loop.run(controller.signal);
  await new Promise((resolve) => setImmediate(resolve));
  controller.abort();
  await loop.stop();
  await running;

  assert.deepEqual(applicationDispatches, ['notice']);
  const decoded = decodeClientServerFrame(reply);
  assert.equal(decoded.kind, 'admit');
  assert.equal(decoded.admission.serverRid, String(server.serverRid));
  assert.equal(decoded.admission.lifecycleGeneration, server.lifecycleGeneration);
  assert.equal(decoded.admission.securityIdentity, server.securityIdentity);
  assert.equal(decoded.admission.normalizedEffectiveMaxMessageBytes, 1024);
  sockets.setClientServerServerDescriptor(
    {
      ...server,
      descriptorRevision: 2n
    },
    'orders'
  );
  await new Promise((resolve) => setImmediate(resolve));
  //  The real-time liveness timer may push a probe before or after the update; select the update by kind.
  const updates = pushedFrames
    .map((frame) => decodeClientServerFrame(frame))
    .filter((control) => control.kind === 'update');
  assert.equal(updates.length, 1);
  const update = updates[0];
  assert.equal(update.admission.normalizedEffectiveMaxMessageBytes, 1024);
  await sockets.dispose();
});

test('ClientServer server probes each admitted client and fences ACK by routing identity', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:9401' },
        sendHandlers: [{ packetName: 'notice', handler: { handle() {} } }]
      }
    }
  });
  const sent = [];
  const disconnected = [];
  const diagnostics = [];
  const router = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9401',
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: -1,
    maxMessageSize: 4096,
    setChannelName() {},
    setRoutingId() {},
    bind() {},
    async send(routingId, message) {
      sent.push({ routingId, frame: Buffer.from(message.data()) });
    },
    disconnectPeer(routingId) {
      disconnected.push(routingId);
    },
    reply() {},
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createRouterSocket() {
        return router;
      },
      createReadablePoller() {
        return readyPoller();
      }
    },
    {},
    undefined,
    (error) => diagnostics.push(error)
  );
  sockets.clientServerServerIdentity('orders');
  const server = {
    ...descriptor({ token: { ownerId: 'owner', leaseGeneration: 1n } }),
    securityIdentity: 'default'
  };
  sockets.setClientServerServerDescriptor(server, 'orders');
  const hello = zlink.Message.from(
    clientServerWire.encodeClientServerHello({
      channelName: 'orders',
      securityIdentity: 'default',
      normalizedEffectiveMaxMessageBytes: 4096
    })
  );
  sockets.tryHandleClientServerControl(
    'orders',
    {
      parts: [hello],
      replyToken: {},
      routingId: 'client-a'
    },
    router
  );
  hello.close();

  const base = performance.now();
  await sockets.tickClientServerLiveness(base + 5_001);
  const probe = decodeClientServerFrame(sent.at(-1).frame);
  assert.equal(probe.kind, 'livenessProbe');
  await sockets.tickClientServerLiveness(base + 10_002);
  const retransmit = decodeClientServerFrame(sent.at(-1).frame);
  assert.equal(retransmit.kind, 'livenessProbe');
  assert.equal(retransmit.probeId, probe.probeId);
  const wrongAck = zlink.Message.from(
    clientServerWire.encodeClientServerLivenessAck(probe.probeId)
  );
  assert.equal(
    sockets.tryHandleClientServerControl(
      'orders',
      {
        parts: [wrongAck],
        replyToken: null,
        routingId: 'client-b'
      },
      router
    ),
    true
  );
  wrongAck.close();
  assert.equal(diagnostics.length, 1);
  assert.match(diagnostics[0].message, /stale or duplicate liveness ACK/);
  await sockets.tickClientServerLiveness(base + 15_001);
  assert.deepEqual(disconnected, ['client-a']);

  const beforeUpdate = sent.length;
  sockets.setClientServerServerDescriptor(
    {
      ...server,
      descriptorRevision: 2n,
      weight: 25
    },
    'orders'
  );
  assert.equal(sent.length, beforeUpdate);
  await sockets.dispose();
});

test('ClientServer server publishes its concrete endpoint then drains and removes its descriptor', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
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
    locations: { useInMemoryStores: true }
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
    setClientServerServerDescriptor() {}
  };
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    runtime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );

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
  const store = new internal.ZLinkInMemoryLocationStore();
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
    locations: { useInMemoryStores: true }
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
  await sockets.admit(published);
  assert.equal(discovery.activeTargets('orders')[0].serverRid, 'local-server');

  await discovery.stop();
  await runtime.stop();
});

test('automatic ClientServer client reconciles dedicated server descriptors by RID and lifecycle', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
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
    locations: { useInMemoryStores: true }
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
  assert.equal(discovery.activeTargets('orders').length, 0);
  await sockets.admit(descriptor(remoteOwner));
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

test('automatic ClientServer admission timeout retries hello on the same physical connection', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
  const expected = descriptor(remoteOwner);
  await store.updateClientServer(expected, internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const sockets = automaticClientServerSockets();
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    localRuntime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );
  try {
    await discovery.start();
    const connection = [...sockets.connections.values()][0];
    connection.callbacks.onTransportReady(expected.serverRid, expected.endpoint);
    await new Promise((resolve) => setImmediate(resolve));
    const firstReply = connection.reply;
    assert.notEqual(firstReply, undefined);

    connection.reject(new ZLinkBackendResultError('request', RequestResult.TimedOut));
    await new Promise((resolve) => setImmediate(resolve));
    assert.notEqual(connection.reply, firstReply);
    assert.equal(decodeClientServerFrame(connection.hello).kind, 'hello');
    assert.deepEqual(sockets.calls, [`connect:${expected.endpoint}`]);

    connection.reply([
      zlink.Message.from(clientServerWire.encodeClientServerAdmit(expected, 0x7fff_ffff))
    ]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(discovery.activeTargets('orders').length, 1);
    assert.deepEqual(sockets.calls, [`connect:${expected.endpoint}`]);
    assert.equal(sockets.connections.size, 1);
  } finally {
    await discovery.stop();
    await localRuntime.stop();
  }
});

test('same ClientServer RID and endpoint reset transport readiness on a new lifecycle', async () => {
  let nowMs = Date.UTC(2026, 6, 23, 0, 0, 0);
  const store = new internal.ZLinkInMemoryLocationStore(() => new Date(nowMs));
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const oldOwner = await store.claimOwnerLease('old-server-owner', 100);
  assert.equal(oldOwner.kind, 'claimed');
  await store.updateClientServer(descriptor(oldOwner), internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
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
  await sockets.admit(descriptor(oldOwner));

  nowMs += 101;
  const newOwner = await store.claimOwnerLease('new-server-owner', 30_000);
  assert.equal(newOwner.kind, 'claimed');
  const takeover = await store.updateClientServer(
    descriptor(newOwner, { lifecycleGeneration: 8n }),
    internal.ZLinkLocationWriteIntent.Takeover
  );
  assert.equal(takeover.status, internal.ZLinkLocationWriteStatus.Stored);
  await discovery.tick();

  assert.deepEqual(sockets.calls, ['connect:tcp://10.0.0.1:9401', 'connect:tcp://10.0.0.1:9401']);
  assert.equal(discovery.activeTargets('orders')[0].lifecycleGeneration, 7n);
  await sockets.admit(descriptor(newOwner, { lifecycleGeneration: 8n }));
  assert.deepEqual(sockets.calls, [
    'connect:tcp://10.0.0.1:9401',
    'connect:tcp://10.0.0.1:9401',
    'disconnect:tcp://10.0.0.1:9401'
  ]);
  assert.equal(discovery.activeTargets('orders')[0].lifecycleGeneration, 8n);
  sockets.terminate(7n);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(discovery.activeTargets('orders')[0].lifecycleGeneration, 8n);
  await discovery.stop();
  await localRuntime.stop();
});

test('automatic ClientServer retains intent across close and fences obsolete admission results', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
  const expected = descriptor(remoteOwner);
  await store.updateClientServer(expected, internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const sockets = automaticClientServerSockets();
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    sockets,
    localRuntime,
    stores(store),
    { pollingIntervalMs: 60_000 }
  );
  try {
    await discovery.start();
    await sockets.admit(expected);
    const connection = [...sockets.connections.values()][0];
    sockets.terminate(7n);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(discovery.activeTargets('orders').length, 0);
    await discovery.tick();
    assert.deepEqual(sockets.calls, [`connect:${expected.endpoint}`]);

    connection.callbacks.onTransportReady(expected.serverRid, expected.endpoint);
    await new Promise((resolve) => setImmediate(resolve));
    const obsoleteReply = connection.reply;
    sockets.terminate(7n);
    connection.callbacks.onTransportReady(expected.serverRid, expected.endpoint);
    await new Promise((resolve) => setImmediate(resolve));
    assert.notEqual(connection.reply, obsoleteReply);
    obsoleteReply([zlink.Message.from(clientServerWire.encodeClientServerAdmit(expected, 4096))]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(discovery.activeTargets('orders').length, 0);
    connection.reject(new Error('transport request failed'));
    await new Promise((resolve) => setImmediate(resolve));
    assert.match((await localRuntime.getStatus()).lastError, /transport request failed/);
    await discovery.tick();
    assert.deepEqual(sockets.calls, [`connect:${expected.endpoint}`]);

    sockets.terminate(7n);
    await sockets.admit(expected);
    assert.equal(discovery.activeTargets('orders').length, 1);
    assert.deepEqual(sockets.calls, [`connect:${expected.endpoint}`]);
    assert.equal(sockets.connections.size, 1);
  } finally {
    await discovery.stop();
    await localRuntime.stop();
  }
});

test('ClientServer target remains unavailable when service admission mismatches security identity', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
  assert.equal(remoteOwner.kind, 'claimed');
  const expected = descriptor(remoteOwner);
  await store.updateClientServer(expected, internal.ZLinkLocationWriteIntent.NewClaim);
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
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
  await sockets.admit(expected, { securityIdentity: 'wrong-cluster' });

  assert.equal(discovery.activeTargets('orders').length, 0);
  assert.deepEqual(sockets.calls, [
    'connect:tcp://10.0.0.1:9401',
    'disconnect:tcp://10.0.0.1:9401'
  ]);
  assert.match((await localRuntime.getStatus()).lastError, /admission does not match/);
  await discovery.tick();
  assert.deepEqual(sockets.calls, [
    'connect:tcp://10.0.0.1:9401',
    'disconnect:tcp://10.0.0.1:9401'
  ]);
  await discovery.stop();
  await localRuntime.stop();
});

test('periodic ClientServer discovery failures remain observable on location runtime status', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
  const runtime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await runtime.start('client-host');
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const dealer = { connect() {}, disconnect() {} };
  const discovery = new internal.ZLinkClientServerLocationRuntime(
    registration,
    {
      clientDealer() {
        return dealer;
      }
    },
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
        client: { manualConnections: [], sendTimeoutMs },
        requestTimeoutMs
      }
    },
    locations: { useInMemoryStores: true }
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
  sockets.openClientServerConnection('orders', 'orders-a:7', 'tcp://10.0.0.1:9401', {
    onTransportReady() {},
    onTerminated() {}
  });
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
      client.requestToChannel('orders', new Lookup()).timeout(timeoutMs).submit(t.signal),
    admit: () =>
      fixture.sockets.admitClientServerConnection(
        discoveryDescriptor('server-a', 100),
        'orders-a:7'
      )
  };
}

test('ClientServer request readiness is bounded by its whole request budget', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  t.after(() => t.mock.timers.runAll());
  t.mock.method(performance, 'now', () => Date.now());
  const { request, dealer, sockets } = readyWaitClient(t);
  const submitted = t.mock.method(dealer, 'request');
  const pending = request(5);
  const terminal = assert.rejects(pending, {
    kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  });
  t.mock.timers.tick(5);
  await terminal;
  assert.equal(submitted.mock.callCount(), 0);
  assert.equal(sockets[inspectRuntime]().clientServerObservers, 0);
});

for (const state of ['serving', 'retiring']) {
  test(`ClientServer ready ${state} weight-zero member fails immediately as Unavailable`, async (t) => {
    const { request, dealer, sockets } = readyWaitClient(t);
    sockets.admitClientServerConnection(
      { ...discoveryDescriptor('server-a', 0), state },
      'orders-a:7'
    );
    const submitted = t.mock.method(dealer, 'request');
    await assert.rejects(request(200), { kind: framework.ZLinkFrameworkErrorKind.Unavailable });
    assert.equal(submitted.mock.callCount(), 0);
    assert.equal(sockets[inspectRuntime]().clientServerObservers, 0);
  });
}

test('ClientServer readiness reduces the outbound request budget without moving the wire deadline', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  t.mock.method(Date, 'now', () => 1000 + now);
  const { request, dealer, admit } = readyWaitClient(t);
  let submittedTimeoutMs;
  dealer.request = physicalRequest(async (parts, timeoutMs) => {
    submittedTimeoutMs = timeoutMs;
    const messages = parts.map((part) => zlink.Message.from(part.data()));
    try {
      const header = channelEnvelope.decodeChannelHeader(messages, true, true);
      assert.equal(header.deadline, new Date(1050).toISOString());
      return channelEnvelope
        .encodeChannelReplyParts(header, { found: true }, undefined, allocateRecordBuffer)
        .map((part) => zlink.Message.from(part.data()));
    } finally {
      channelEnvelope.closeMessages(messages);
    }
  });
  const pending = request(50);
  now = 20;
  t.mock.timers.tick(20);
  admit();
  assert.deepEqual(await pending, { found: true });
  assert.equal(submittedTimeoutMs, 30);
});

test('ClientServer request uses the remaining reply budget and finishes once', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const { request, dealer, admit } = readyWaitClient(t);
  let attempts = 0;
  let entered;
  const submitted = new Promise((resolve) => {
    entered = resolve;
  });
  dealer.request = physicalRequest(async (_parts, timeoutMs) => {
    attempts += 1;
    assert.equal(timeoutMs, 30);
    entered();
    await new Promise((resolve) => setTimeout(resolve, timeoutMs));
    throw new ZLinkBackendResultError('request', RequestResult.TimedOut);
  });
  const pending = request(50);
  const terminal = assert.rejects(pending, {
    kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  });
  now = 20;
  t.mock.timers.tick(20);
  admit();
  await submitted;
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

for (const sendTimeoutMs of [0, -1, Infinity, 2_147_483_648]) {
  test(`classic fanout publisher rejects invalid send timeout ${sendTimeoutMs}`, () => {
    assert.throws(
      () =>
        internal.createFrameworkRegistration({
          channels: { events: { sendTimeoutMs, publisher: { bind: 'tcp://127.0.0.1:0' } } }
        }),
      /sendTimeoutMs/
    );
  });
}

test('ClientServer readiness wakes on discovery admission and unregisters after selection', async (t) => {
  const { sockets, dealer, created } = readyWaitSockets(5, 500);
  t.after(() => sockets.dispose());
  const selected = t.mock.method(sockets, 'clientDealerForOutbound');
  const drains = t.mock.method(sockets, 'drainSocketMonitors');
  const pending = sockets.awaitClientDealerForOutbound('orders');
  sockets.admitClientServerConnection(discoveryDescriptor('server-a', 100), 'orders-a:7');
  assert.equal(await pending, dealer);
  const calls = selected.mock.callCount();
  sockets.admitClientServerConnection(
    { ...discoveryDescriptor('server-a', 100), descriptorRevision: 2n },
    'orders-a:7'
  );
  assert.equal(selected.mock.callCount(), calls);
  assert.equal(drains.mock.callCount(), 0);
  assert.equal(created.length, 1);
});

test('ClientServer readiness cancellation and shutdown release change listeners', async (t) => {
  const { sockets } = readyWaitSockets(5, 500);
  const selected = t.mock.method(sockets, 'clientDealerForOutbound');
  const controller = new AbortController();
  const cancelled = sockets.awaitClientDealerForOutbound('orders', controller.signal);
  controller.abort();
  await assert.rejects(cancelled, { name: 'AbortError' });
  const calls = selected.mock.callCount();
  sockets.admitClientServerConnection(
    { ...discoveryDescriptor('server-a', 100), state: 'preparing' },
    'orders-a:7'
  );
  assert.equal(selected.mock.callCount(), calls);
  const shutdown = sockets.awaitClientDealerForOutbound('orders');
  const rejected = assert.rejects(shutdown, {
    kind: framework.ZLinkFrameworkErrorKind.ShuttingDown
  });
  await sockets.dispose();
  await rejected;
});

test('ClientServer outbound readiness stays pending for send and request keeps its budget', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] }, requestTimeoutMs: 5 } },
    locations: { useInMemoryStores: true }
  });
  const manager = new internal.ZLinkChannelRuntimeManager(
    registration,
    {},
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
  const connections = new Map();
  const history = new Map();
  const ready = new Map();
  const calls = [];
  return {
    calls,
    connections,
    openClientServerConnection(channelName, connectionId, endpoint, callbacks) {
      const dealer = {
        maxMessageSize: 0x7fff_ffff,
        request(message) {
          const connection = connections.get(connectionId);
          connection.hello = Buffer.from(message.data());
          return new Promise((resolve, reject) => {
            connection.reply = resolve;
            connection.reject = reject;
          });
        }
      };
      connections.set(connectionId, {
        channelName,
        connectionId,
        endpoint,
        callbacks,
        dealer
      });
      history.set(connectionId, connections.get(connectionId));
      calls.push(`connect:${endpoint}`);
      return dealer;
    },
    async closeClientServerConnection(connectionId) {
      const connection = connections.get(connectionId);
      if (connection === undefined) return;
      connections.delete(connectionId);
      ready.delete(connectionId);
      calls.push(`disconnect:${connection.endpoint}`);
    },
    admitClientServerConnection(value, connectionId) {
      if (!connections.has(connectionId)) return false;
      ready.set(connectionId, value);
      return true;
    },
    removeClientServerReady(_channelName, _serverRoutingId, connectionId) {
      return ready.delete(connectionId);
    },
    setClientServerServerDescriptor() {},
    clientServerServerSocket() {
      return { peerWeight: 100 };
    },
    async admit(value, overrides = {}) {
      const connectionId = [...connections.keys()].find((id) =>
        id.endsWith(`:${value.lifecycleGeneration}`)
      );
      assert.notEqual(connectionId, undefined);
      const connection = connections.get(connectionId);
      connection.callbacks.onTransportReady(String(value.serverRid), value.endpoint);
      await new Promise((resolve) => setImmediate(resolve));
      assert.notEqual(connection.reply, undefined);
      const reply = zlink.Message.from(
        clientServerWire.encodeClientServerAdmit(
          {
            ...value,
            ...overrides
          },
          0x7fff_ffff
        )
      );
      connection.reply([reply]);
      await new Promise((resolve) => setImmediate(resolve));
    },
    terminate(lifecycleGeneration) {
      const connectionId = [...history.keys()].find((id) => id.endsWith(`:${lifecycleGeneration}`));
      const connection = connectionId === undefined ? undefined : history.get(connectionId);
      connection?.callbacks.onTerminated(String(connection.serverRid), connection.endpoint);
    }
  };
}

function fakeDealer(id) {
  return {
    id,
    allocateRecord: allocateRecordBuffer,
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

function discoveryDescriptor(serverRoutingId, weight) {
  return {
    channelName: 'orders',
    serverRoutingId,
    lifecycleGeneration: 7n,
    descriptorRevision: 1n,
    weight,
    state: 'serving',
    securityIdentity: 'cluster-a',
    effectiveMaxMessageBytes: 1024,
    advertisedEndpoint: `tcp://10.0.0.${serverRoutingId.endsWith('a') ? 1 : 2}:9401`
  };
}

function receivedControl(frame) {
  const message = zlink.Message.from(frame);
  return {
    parts: [message],
    close() {
      message.close();
    }
  };
}

test('ClientServer admission and disconnect publish after their facts change', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: { orders: { client: { manualConnections: [] } } },
    locations: { useInMemoryStores: true }
  });
  const dealer = fakeDealer('status-source');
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
  sockets.openClientServerConnection('orders', 'source-connection', 'tcp://10.0.0.1:9401', {
    onTransportReady() {},
    onTerminated() {}
  });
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
    rawReady = sockets.clientServerActiveTargets('orders')[0].state;
  });
  sockets.admitClientServerConnection(discoveryDescriptor('server-a', 100), 'source-connection');
  const admitted = (await events.next()).value.status;
  assert.equal(admitted.sequence, 2n);
  assert.equal(admitted.targets[0].state, framework.ZLinkPeerState.Ready);
  emit({
    nativeEvent: internal.ZLinkSocketNativeEventType.Disconnected,
    routingId: 'server-a',
    localAddr: '',
    remoteAddr: 'tcp://10.0.0.1:9401',
    value: 0n
  });
  assert.equal(rawReady, 'serving');
  const disconnected = (await events.next()).value.status;
  assert.equal(disconnected.sequence, 3n);
  assert.equal(disconnected.targets[0].state, framework.ZLinkPeerState.NotConnected);
  assert.equal(
    disconnected.targets[0].unavailableReason,
    framework.ZLinkTopologyReason.NoReadyTarget
  );
  sockets.admitClientServerConnection(discoveryDescriptor('server-a', 100), 'source-connection');
  assert.equal((await events.next()).value.status.sequence, 4n);
  assert.equal(projection.snapshot('orders').sequence, 4n);
  await events.return();
  projection.stopObservers();
  await raw.dispose();
  await sockets.dispose();
});

test('automatic ClientServer admission preserves opaque server RID byte identity', async () => {
  const store = new internal.ZLinkInMemoryLocationStore();
  const localRuntime = new internal.ZLinkLocationRuntime({
    stores: stores(store),
    ownerId: 'client-owner'
  });
  await localRuntime.start('client-host');
  let discovery;
  try {
    const remoteOwner = await store.claimOwnerLease('remote-owner', 30_000);
    assert.equal(remoteOwner.kind, 'claimed');
    const expected = descriptor(remoteOwner, {
      serverRid: routingIds.decodeRoutingId('server-display', 'ff000001')
    });
    await store.updateClientServer(expected, internal.ZLinkLocationWriteIntent.NewClaim);
    const registration = internal.createFrameworkRegistration({
      channels: { orders: { client: { manualConnections: [] } } },
      locations: { useInMemoryStores: true }
    });
    const sockets = automaticClientServerSockets();
    discovery = new internal.ZLinkClientServerLocationRuntime(
      registration,
      sockets,
      localRuntime,
      stores(store),
      { pollingIntervalMs: 60_000 }
    );
    await discovery.start();
    await sockets.admit(expected);
    assert.equal(
      discovery.activeTargets('orders').length,
      1,
      'matching opaque RID bytes admit the server'
    );
    assert.equal(
      routingIds.encodeRoutingIdStorageHex(discovery.activeTargets('orders')[0].serverRid),
      'ff000001'
    );
  } finally {
    await discovery?.stop();
    await localRuntime.stop();
  }
});
test('ClientServer readiness and HWM admission retain one logical request entry', async (t) => {
  const {
    OperationRegistry
  } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
  const {
    bindingRequestReply
  } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
  const register = t.mock.method(OperationRegistry.prototype, 'register');
  const { request, dealer, admit } = readyWaitClient(t);
  let enter, releaseAdmission, releaseReply;
  const entered = new Promise((resolve) => {
    enter = resolve;
  });
  const admitted = new Promise((resolve) => {
    releaseAdmission = resolve;
  });
  const reply = new Promise((resolve) => {
    releaseReply = resolve;
  });
  let entry, parts;
  dealer.request = (requestParts, _timeout, _admitted, pending, receiver) => {
    entry = pending;
    parts = requestParts;
    enter();
    bindingRequestReply(
      { result: zlink.SubmitResult.Backpressured, admitted, reply },
      receiver,
      pending
    );
    return pending.promise;
  };
  const pending = request(1000);
  assert.equal(register.mock.callCount(), 1);
  admit();
  await entered;
  assert.equal(register.mock.callCount(), 1);
  assert.equal(entry.isPending(), true);
  releaseAdmission();
  const messages = parts.map((part) => zlink.Message.from(part.data()));
  try {
    const header = channelEnvelope.decodeChannelHeader(messages, true, true);
    releaseReply(
      channelEnvelope
        .encodeChannelReplyParts(header, { found: true }, undefined, allocateRecordBuffer)
        .map((part) => zlink.Message.from(part.data()))
    );
  } finally {
    channelEnvelope.closeMessages(messages);
  }
  assert.deepEqual(await pending, { found: true });
  assert.equal(register.mock.callCount(), 1);
  assert.equal(entry.isPending(), false);
});
function physicalRequest(work) {
  return function (...args) {
    const receiver = args.at(-1);
    const result = work.apply(this, args);
    if (typeof receiver?.operationCompleted !== 'function') return result;
    const entry = args.at(-2);
    void Promise.resolve(result).then(
      (value) => receiver.operationCompleted(entry.id, value),
      (error) => receiver.operationFailed(entry.id, error)
    );
    return entry.promise;
  };
}
