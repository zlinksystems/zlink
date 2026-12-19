const assert = require('node:assert/strict');
const test = require('node:test');

const {
  wrapMonitorSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-monitor-backend-adapter');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  ZLinkChannelReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ZLinkSocketNativeEventType
} = require('../../packages/framework/dist/runtime/diagnostics/internal-event-contracts');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');

test('wrapMonitorSocket preserves MonitorEvent.connectionId', () => {
  const queue = [
    {
      event: ZLinkSocketNativeEventType.ConnectionReady,
      flags: 1,
      routingId: 'client-1',
      localAddr: 'tcp://127.0.0.1:9000',
      remoteAddr: 'tcp://127.0.0.1:50001',
      value: 1n,
      connectionId: 42n
    }
  ];
  const monitor = wrapMonitorSocket({
    close() {},
    recv() {
      return queue.shift() ?? null;
    }
  });
  const observed = [];
  monitor.onEvent((event) => observed.push(event));
  assert.equal(monitor.drain(), 1);
  assert.equal(observed.length, 1);
  assert.equal(observed[0].connectionId, 42n);
  assert.equal(observed[0].readyEdge, true);
  assert.equal(observed[0].remoteAddr, 'tcp://127.0.0.1:50001');
});

test('Server router monitor tracks peerAddresses with a connectionId fence and single consumer drain', () => {
  const handlers = [];
  let drainCount = 0;
  const fakeMonitor = {
    nativeInstance: {},
    async dispose() {},
    drain() {
      drainCount += 1;
      return 0;
    },
    onEvent(handler) {
      handlers.push(handler);
    }
  };
  const fakeRouter = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9100',
    peerWeight: 100,
    bind() {},
    setChannelName() {},
    setRoutingId() {},
    async dispose() {}
  };
  const adapter = {
    createRouterSocket() {
      return fakeRouter;
    },
    createReadablePoller() {
      return { wait: () => false, waitForReadable: async () => false, markDrained() {}, dispose() {} };
    }
  };
  const monitoringAdapter = {
    openSocketMonitor() {
      return fakeMonitor;
    }
  };
  const registration = {
    channels: new Map([
      [
        'orders',
        {
          channelName: 'orders',
          server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-1' }
        }
      ]
    ]),
    fanoutPublishers: new Set(),
    routeChannelOptions: new Map()
  };

  const registry = new ZLinkChannelSocketRegistry(
    registration,
    adapter,
    {},
    monitoringAdapter
  );
  registry.channelRouter('orders');
  assert.equal(handlers.length, 1);

  // Generic drainSocketMonitors must NOT compete with the server receive loop's single consumer.
  registry.drainSocketMonitors();
  assert.equal(drainCount, 0);
  registry.drainClientServerRouterMonitor('orders');
  assert.equal(drainCount, 1);

  // First connection ready.
  handlers[0]({
    nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    routingId: 'client-1',
    localAddr: 'tcp://127.0.0.1:9100',
    remoteAddr: 'tcp://127.0.0.1:50001',
    value: 1n,
    connectionId: 10n
  });
  assert.equal(registry.clientServerPeerAddress('orders', 'client-1'), 'tcp://127.0.0.1:50001');

  // Reconnect with same routingId and newer connectionId before old Disconnected arrives.
  handlers[0]({
    nativeEvent: ZLinkSocketNativeEventType.ConnectionReady,
    readyEdge: true,
    routingId: 'client-1',
    localAddr: 'tcp://127.0.0.1:9100',
    remoteAddr: 'tcp://127.0.0.1:50002',
    value: 1n,
    connectionId: 11n
  });
  assert.equal(registry.clientServerPeerAddress('orders', 'client-1'), 'tcp://127.0.0.1:50002');

  // Stale Disconnected from connectionId=10n must NOT erase connectionId=11n's address.
  handlers[0]({
    nativeEvent: ZLinkSocketNativeEventType.Disconnected,
    readyEdge: false,
    routingId: 'client-1',
    localAddr: 'tcp://127.0.0.1:9100',
    remoteAddr: 'tcp://127.0.0.1:50001',
    value: 0n,
    connectionId: 10n
  });
  assert.equal(registry.clientServerPeerAddress('orders', 'client-1'), 'tcp://127.0.0.1:50002');

  // Matching Disconnected from connectionId=11n clears the address.
  handlers[0]({
    nativeEvent: ZLinkSocketNativeEventType.Disconnected,
    readyEdge: false,
    routingId: 'client-1',
    localAddr: 'tcp://127.0.0.1:9100',
    remoteAddr: 'tcp://127.0.0.1:50002',
    value: 0n,
    connectionId: 11n
  });
  assert.equal(registry.clientServerPeerAddress('orders', 'client-1'), undefined);
});

test('ZLinkChannelReceiveLoop drains router monitor before router.recv', async () => {
  const order = [];
  let delivered = false;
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
      order.push('recv');
      if (delivered) return null;
      delivered = true;
      return {
        parts: [],
        payload: Buffer.from([1, 0, 0, 0, 0]),
        routingId: 'client-1',
        replyToken: null,
        close() {}
      };
    },
    allocateRecord(byteLength) {
      return { data: () => Buffer.alloc(byteLength), close() {} };
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  const dispatcher = {
    dispatch() {
      order.push('dispatch');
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
    undefined,
    () => order.push('drain-monitor')
  );
  await loop.run(controller.signal);
  await loop.stop();
  assert.equal(order[0], 'drain-monitor', `expected monitor drain before recv, got ${JSON.stringify(order)}`);
  assert.equal(order[1], 'recv');
});
