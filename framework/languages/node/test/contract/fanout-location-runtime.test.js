const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkConfigurationException
} = require('../../packages/framework/dist/contracts/Configuration/ConfigurationException');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const fanoutWire = require('../../packages/framework/dist/runtime/channels/fanout-service-wire');
const {
  ZLinkFanoutLocationRuntime
} = require('../../packages/framework/dist/runtime/channels/fanout-location-runtime');

test('fanout publishers use dedicated SUB sockets and isolate readiness, protocol failure, and deadline', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      events: {
        subscriber: { manualConnections: [] },
        publishHandlers: [{ packetName: 'event', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const subscribers = [];
  const monitorHandlers = new Map();
  const terminated = [];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createSubscriberSocket() {
        const subscriber = fakeSubscriber(`sub-${subscribers.length}`);
        subscribers.push(subscriber);
        return subscriber;
      }
    },
    {},
    {
      openSocketMonitor(subscriber) {
        return {
          nativeInstance: {},
          onEvent(handler) {
            monitorHandlers.set(subscriber.id, handler);
          },
          recv() {},
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    }
  );
  sockets.openFanoutSubscriberConnection('events', 'publisher-a:7', 'tcp://10.0.0.1:9501', {
    onReady() {},
    onTerminated(reason) {
      terminated.push(`a:${reason}`);
    }
  });
  sockets.openFanoutSubscriberConnection('events', 'publisher-b:7', 'tcp://10.0.0.2:9501', {
    onReady() {},
    onTerminated(reason) {
      terminated.push(`b:${reason}`);
    }
  });
  assert.equal(subscribers.length, 2);
  assert.notEqual(subscribers[0], subscribers[1]);
  for (const handler of monitorHandlers.values()) {
    handler({
      nativeEvent: 'connectionReady',
      localAddr: '',
      remoteAddr: '',
      value: 0
    });
  }

  const base = performance.now();
  assert.equal(
    sockets.handleFanoutInbound(
      'publisher-a:7',
      {
        topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
        parts: [{ data: () => fanoutWire.FANOUT_LIVENESS_PAYLOAD }]
      },
      subscribers[0],
      base
    ),
    true
  );
  assert.equal(sockets.isFanoutConnectionReady('publisher-a:7'), true);
  assert.equal(sockets.isFanoutConnectionReady('publisher-b:7'), false);

  assert.equal(
    sockets.handleFanoutInbound(
      'publisher-b:7',
      {
        topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
        parts: [{ data: () => fanoutWire.FANOUT_LIVENESS_PAYLOAD }]
      },
      subscribers[1],
      base
    ),
    true
  );
  assert.equal(sockets.isFanoutConnectionReady('publisher-b:7'), true);

  let topologyNotifications = 0;
  const topologySource = sockets.fanoutTopologyMonitoringSource('events');
  topologySource.onChange(() => {
    topologyNotifications += 1;
  });
  const publisherDescriptor = {
    channelName: 'events',
    publisherRid: 'publisher-b',
    lifecycleGeneration: 7n,
    descriptorRevision: 1n,
    endpoint: 'tcp://10.0.0.2:9501',
    state: framework.ZLinkFrameworkRuntimeState.Serving,
    securityIdentity: 'default',
    ownerId: 'owner-b',
    leaseGeneration: 1n,
    updatedAt: new Date()
  };
  sockets.admitFanoutPublisher(publisherDescriptor, 'publisher-b:7');
  assert.equal(topologyNotifications, 1);
  sockets.removeFanoutPublisher(publisherDescriptor, 'publisher-b:7');
  assert.equal(topologyNotifications, 2);
  await topologySource.dispose();

  sockets.handleFanoutInbound(
    'publisher-a:7',
    {
      topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
      parts: [{ data: () => Uint8Array.of(0) }]
    },
    subscribers[0],
    base + 1
  );
  assert.deepEqual(terminated, ['a:protocol']);
  assert.equal(sockets.isFanoutConnectionReady('publisher-a:7'), false);
  assert.equal(sockets.isFanoutConnectionReady('publisher-b:7'), true);

  sockets.tickClientServerLiveness(base + 15_001);
  assert.deepEqual(terminated, ['a:protocol', 'b:deadline']);
  await sockets.dispose();
});

test('fanout publisher sends the exact reserved beacon every five seconds and public use is rejected', async () => {
  const registration = internal.createFrameworkRegistration({
    channels: {
      events: { routingId: 'publisher', publisher: { bind: 'tcp://127.0.0.1:9501' } }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const published = [];
  const publisher = {
    nativeInstance: {},
    lastEndpoint: 'tcp://127.0.0.1:9501',
    setChannelName() {},
    bind() {},
    onSendReady() {},
    publish(topic, message) {
      published.push({
        topic,
        payload: Buffer.from(message.data())
      });
      return true;
    },
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createPublisherSocket() {
        return publisher;
      }
    },
    {}
  );
  sockets.publisher('events');
  sockets.tickClientServerLiveness(performance.now() + 5_001);
  assert.equal(published.length, 1);
  assert.equal(published[0].topic, fanoutWire.FANOUT_LIVENESS_TOPIC);
  assert.deepEqual(published[0].payload, Buffer.from(fanoutWire.FANOUT_LIVENESS_PAYLOAD));
  for (const topic of [
    fanoutWire.FANOUT_LIVENESS_TOPIC,
    `${fanoutWire.FANOUT_LIVENESS_TOPIC}.application`
  ]) {
    assert.throws(
      () => fanoutWire.requirePublicFanoutTopic(topic),
      (error) => error instanceof ZLinkConfigurationException && /reserved/.test(error.message)
    );
  }
  for (const topic of ['\x01ZLF', '\x01ZLF2']) {
    assert.doesNotThrow(() => fanoutWire.requirePublicFanoutTopic(topic));
  }
  await sockets.dispose();
});

test('fanout publisher descriptor defaults a wildcard bind to loopback with the actual port', async (t) => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const stores = locationStores(store);
  const locationRuntime = new internal.ZLinkLocationRuntime({
    stores,
    ownerId: 'fanout-owner'
  });
  await locationRuntime.start('publisher-node');
  const registration = internal.createFrameworkRegistration({
    network: {
      bindHost: '0.0.0.0'
    },
    channels: {
      events: { routingId: 'publisher', publisher: {} }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const publisher = {
    nativeInstance: {},
    lastEndpoint: 'tcp://0.0.0.0:45123',
    setChannelName() {},
    bind() {},
    onSendReady() {},
    publish() {
      return true;
    },
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createPublisherSocket() {
        return publisher;
      }
    },
    {}
  );
  const runtime = new ZLinkFanoutLocationRuntime(
    registration,
    sockets,
    locationRuntime,
    stores,
    { pollingIntervalMs: 60_000 },
    () => async () => {}
  );
  t.after(async () => {
    await runtime.stop();
    await locationRuntime.stop();
    await sockets.dispose();
  });

  await runtime.start();
  const rows = await store.listFanoutPublishers('events');
  assert.equal(rows.items.length, 1);
  assert.equal(rows.items[0].endpoint, 'tcp://127.0.0.1:45123');
});

test('automatic fanout reconciles dedicated descriptors by publisher RID and lifecycle', async (t) => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const stores = locationStores(store);
  const local = new internal.ZLinkLocationRuntime({
    stores,
    ownerId: 'fanout-client'
  });
  await local.start('client-node');
  const remote = await store.claimOwnerLease('publisher-owner', 30_000);
  assert.equal(remote.kind, 'claimed');
  const descriptor = fanoutDescriptor(remote.token);
  assert.equal((await store.updateFanoutPublisher(descriptor, 1)).status, 'stored');

  const registration = internal.createFrameworkRegistration({
    channels: {
      events: {
        subscriber: { manualConnections: [] },
        publishHandlers: [{ packetName: 'event', handler: { handle() {} } }]
      },
      manual: {
        subscriber: { manualConnections: ['tcp://127.0.0.1:9502'] },
        publishHandlers: [{ packetName: 'event', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const subscribers = [];
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    {
      createSubscriberSocket() {
        const subscriber = fakeSubscriber(`automatic-${subscribers.length}`);
        subscribers.push(subscriber);
        return subscriber;
      }
    },
    {},
    {
      openSocketMonitor() {
        return {
          nativeInstance: {},
          onEvent() {},
          recv() {},
          drain() {
            return 0;
          },
          async dispose() {}
        };
      }
    }
  );
  const runtime = new ZLinkFanoutLocationRuntime(
    registration,
    sockets,
    local,
    stores,
    { pollingIntervalMs: 60_000 },
    () => async () => {}
  );
  t.after(async () => {
    await runtime.stop();
    await local.stop();
    await sockets.dispose();
  });
  await runtime.start();
  assert.equal(subscribers.length, 1);
  assert.equal(runtime.activeTargets('events').length, 0);
  const connectionId = `events\0publisher-a\0${7n.toString()}`;
  sockets.handleFanoutInbound(
    connectionId,
    {
      topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
      parts: [{ data: () => fanoutWire.FANOUT_LIVENESS_PAYLOAD }]
    },
    subscribers[0]
  );
  assert.equal(runtime.activeTargets('events').length, 1);
  assert.equal(sockets.fanoutActiveTargets('events').length, 1);

  sockets.handleFanoutInbound(
    connectionId,
    {
      topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
      parts: [{ data: () => Uint8Array.of(0) }]
    },
    subscribers[0]
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(subscribers.length, 2);
  assert.equal(runtime.activeTargets('events').length, 0);
  assert.equal(sockets.fanoutActiveTargets('events').length, 0);
  sockets.handleFanoutInbound(
    connectionId,
    {
      topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
      parts: [{ data: () => fanoutWire.FANOUT_LIVENESS_PAYLOAD }]
    },
    subscribers[0]
  );
  assert.equal(runtime.activeTargets('events').length, 0);
  assert.equal(sockets.fanoutActiveTargets('events').length, 0);
  const deadlineBase = performance.now();
  sockets.handleFanoutInbound(
    connectionId,
    {
      topic: fanoutWire.FANOUT_LIVENESS_TOPIC,
      parts: [{ data: () => fanoutWire.FANOUT_LIVENESS_PAYLOAD }]
    },
    subscribers[1],
    deadlineBase
  );
  assert.equal(runtime.activeTargets('events').length, 1);
  assert.equal(sockets.fanoutActiveTargets('events').length, 1);
  sockets.tickClientServerLiveness(deadlineBase + 15_001);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(subscribers.length, 3);
  assert.equal(runtime.activeTargets('events').length, 0);
  assert.equal(sockets.fanoutActiveTargets('events').length, 0);

  await store.updateFanoutPublisher(
    {
      ...descriptor,
      descriptorRevision: 2n,
      state: 2
    },
    2
  );
  await runtime.tick();
  assert.equal(subscribers.length, 3);
  assert.equal(runtime.activeTargets('events').length, 0);
  const projection = new internal.ZLinkFanoutRuntimeProjection(() => ({
    fanoutTopology() {
      return { descriptors: runtime.topologyTargets('events') };
    },
    observeFanoutTopology() {
      return () => {};
    }
  }));
  const drainingStatus = projection.snapshot('events');
  assert.equal(drainingStatus.publishers.length, 1);
  assert.equal(drainingStatus.publishers[0].state, framework.ZLinkPeerState.Draining);
  assert.equal(
    drainingStatus.publishers[0].unavailableReason,
    framework.ZLinkTopologyReason.Draining
  );
  assert.equal(drainingStatus.readyPublisherCount, 0);
  assert.equal(runtime.topologyTargets('manual'), undefined);

  await store.removeFanoutPublisher(
    {
      channelName: descriptor.channelName,
      publisherRid: descriptor.publisherRid
    },
    remote.token
  );
  await runtime.tick();
  assert.equal(projection.snapshot('events').publishers.length, 0);

  await runtime.stop();
  await local.stop();
  await sockets.dispose();
});

test('automatic fanout ignores stale termination callbacks and never reopens a removed target', async (t) => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const stores = locationStores(store);
  const local = new internal.ZLinkLocationRuntime({
    stores,
    ownerId: 'fanout-client'
  });
  await local.start('client-node');
  const remote = await store.claimOwnerLease('publisher-owner', 30_000);
  assert.equal(remote.kind, 'claimed');
  const descriptor = fanoutDescriptor(remote.token);
  assert.equal((await store.updateFanoutPublisher(descriptor, 1)).status, 'stored');

  const registration = internal.createFrameworkRegistration({
    channels: {
      events: {
        subscriber: { manualConnections: [] },
        publishHandlers: [{ packetName: 'event', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const attempts = [];
  const closed = [];
  const admitted = new Set();
  let stopReceiver = async () => {};
  let secondCloseFinished;
  const secondCloseComplete = new Promise((resolve) => {
    secondCloseFinished = resolve;
  });
  const sockets = {
    notifyFanoutTopology() {},
    openFanoutSubscriberConnection(channelName, connectionId, endpoint, callbacks) {
      const subscriber = fakeSubscriber(`attempt-${attempts.length}`);
      attempts.push({
        channelName,
        connectionId,
        endpoint,
        callbacks,
        subscriber
      });
      return subscriber;
    },
    admitFanoutPublisher(_descriptor, connectionId) {
      admitted.add(connectionId);
      return true;
    },
    removeFanoutPublisher(_descriptor, connectionId) {
      admitted.delete(connectionId);
      return true;
    },
    async closeFanoutSubscriberConnection(connectionId) {
      closed.push(connectionId);
      if (closed.length === 2) secondCloseFinished();
    }
  };
  const runtime = new ZLinkFanoutLocationRuntime(
    registration,
    sockets,
    local,
    stores,
    { pollingIntervalMs: 60_000 },
    () => () => stopReceiver()
  );
  t.after(async () => {
    await runtime.stop();
    await local.stop();
  });
  await runtime.start();
  assert.equal(attempts.length, 1);
  assert.equal(admitted.size, 0);

  attempts[0].callbacks.onTerminated('deadline');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(attempts.length, 2);
  assert.equal(closed.length, 1);
  assert.equal(admitted.size, 0);

  // A delayed callback from the replaced physical socket cannot close its successor.
  attempts[0].callbacks.onTerminated('deadline');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(attempts.length, 2);
  assert.equal(closed.length, 1);

  let releaseReceiver;
  const receiverSettlement = new Promise((resolve) => {
    releaseReceiver = resolve;
  });
  let receiverStarted;
  const receiverEntry = new Promise((resolve) => {
    receiverStarted = resolve;
  });
  stopReceiver = async () => {
    receiverStarted();
    await receiverSettlement;
  };
  attempts[1].callbacks.onTerminated('deadline');
  await receiverEntry;
  await store.updateFanoutPublisher(
    {
      ...descriptor,
      descriptorRevision: 2n,
      state: framework.ZLinkFrameworkRuntimeState.Draining
    },
    2
  );
  await runtime.tick();
  releaseReceiver();
  await secondCloseComplete;
  await runtime.tick();
  assert.equal(attempts.length, 2);
  assert.equal(closed.length, 2);
  assert.equal(runtime.topologyTargets('events')[0].state, 'retiring');

  await store.removeFanoutPublisher(
    {
      channelName: descriptor.channelName,
      publisherRid: descriptor.publisherRid
    },
    remote.token
  );
  await runtime.tick();
  assert.equal(closed.length, 2);
  assert.equal(admitted.size, 0);

  // Once reconciliation removes the desired target, its last callback cannot reopen it.
  attempts[1].callbacks.onTerminated('deadline');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(attempts.length, 2);
  assert.equal(closed.length, 2);
});

function fakeSubscriber(id) {
  return {
    id,
    nativeInstance: {},
    subscriptions: [],
    setChannelName() {},
    setSubscription(topic) {
      this.subscriptions.push(topic);
    },
    connect() {},
    disconnect() {},
    subscribe() {
      return false;
    },
    async dispose() {}
  };
}

function locationStores(store) {
  return {
    locationStore: store,
    clientServerStore: store,
    fanoutStore: store,
    peerStore: store,
    spotStore: store,
    actorStore: store,
    routeStore: store,
    ownerLeaseStore: store
  };
}

function fanoutDescriptor(owner) {
  return {
    channelName: 'events',
    publisherRid: 'publisher-a',
    lifecycleGeneration: 7n,
    descriptorRevision: 1n,
    endpoint: 'tcp://10.0.0.1:9501',
    state: 1,
    securityIdentity: 'default',
    ownerId: owner.ownerId,
    leaseGeneration: owner.leaseGeneration,
    updatedAt: new Date(0)
  };
}

for (const failingResource of ['receiver', 'socket', 'both']) {
  test(`automatic fanout stop preserves ${failingResource} cleanup failures and closes its socket`, async (t) => {
    const store = new internal.ZLinkInMemoryLocationRepository();
    const stores = locationStores(store);
    const local = new internal.ZLinkLocationRuntime({ stores, ownerId: 'fanout-cleanup-client' });
    await local.start('cleanup-client-node');
    const remote = await store.claimOwnerLease('cleanup-publisher-owner', 30_000);
    const descriptor = fanoutDescriptor(remote.token);
    assert.equal((await store.updateFanoutPublisher(descriptor, 1)).status, 'stored');
    const registration = internal.createFrameworkRegistration({
      channels: {
        events: {
          subscriber: { manualConnections: [] },
          publishHandlers: [{ packetName: 'event', handler: { handle() {} } }]
        }
      },
      locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
    });
    const receiverFailure = new Error('receiver cleanup failed');
    const socketFailure = new Error('socket cleanup failed');
    const closed = [];
    const sockets = {
      notifyFanoutTopology() {},
      openFanoutSubscriberConnection() {
        return fakeSubscriber('cleanup');
      },
      removeFanoutPublisher() {
        return true;
      },
      async closeFanoutSubscriberConnection(id) {
        closed.push(id);
        if (failingResource !== 'receiver') throw socketFailure;
      }
    };
    const runtime = new ZLinkFanoutLocationRuntime(
      registration,
      sockets,
      local,
      stores,
      { pollingIntervalMs: 60_000 },
      () => async () => {
        if (failingResource !== 'socket') throw receiverFailure;
      }
    );
    t.after(async () => {
      await runtime.stop();
      await local.stop();
    });
    await runtime.start();
    const settlement = await Promise.allSettled([runtime.stop()]);
    assert.equal(closed.length, 1, 'socket close must follow receiver failure');
    assert.equal(settlement[0].status, 'rejected', 'cleanup failure must reach the caller');
    const failures = [];
    const collect = (error) => {
      if (error instanceof AggregateError) for (const nested of error.errors) collect(nested);
      else failures.push(error);
    };
    collect(settlement[0].reason);
    assert.deepEqual(
      failures,
      failingResource === 'receiver'
        ? [receiverFailure]
        : failingResource === 'socket'
          ? [socketFailure]
          : [receiverFailure, socketFailure]
    );
  });
}

test('automatic fanout stop attempts every local publisher removal after a store failure', async (t) => {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const stores = locationStores(store);
  const local = new internal.ZLinkLocationRuntime({ stores, ownerId: 'fanout-publisher-cleanup' });
  await local.start('publisher-cleanup-node');
  const registration = internal.createFrameworkRegistration({
    channels: {
      first: { routingId: 'first-publisher', publisher: {} },
      second: { routingId: 'second-publisher', publisher: {} }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const runtime = new ZLinkFanoutLocationRuntime(
    registration,
    {
      publisher() {},
      fanoutPublisherEndpoint() {
        return 'tcp://127.0.0.1:45555';
      }
    },
    local,
    stores,
    { pollingIntervalMs: 60_000 },
    () => async () => {}
  );
  const originalRemove = store.removeFanoutPublisher.bind(store);
  t.after(async () => {
    store.removeFanoutPublisher = originalRemove;
    await runtime.stop();
    await local.stop();
  });
  await runtime.start();
  const attempted = [];
  const storeFailure = new Error('first publisher removal failed');
  store.removeFanoutPublisher = async (key, owner, signal) => {
    attempted.push(key.channelName);
    if (key.channelName === 'first') throw storeFailure;
    return originalRemove(key, owner, signal);
  };
  const settlement = await Promise.allSettled([runtime.stop()]);
  assert.deepEqual(attempted, ['first', 'second']);
  assert.equal(settlement[0].status, 'rejected');
  const failures = [];
  const collect = (error) => {
    if (error instanceof AggregateError) for (const nested of error.errors) collect(nested);
    else failures.push(error);
  };
  collect(settlement[0].reason);
  assert.deepEqual(failures, [storeFailure]);
  attempted.length = 0;
  await runtime.stop();
  assert.deepEqual(
    attempted,
    [],
    'completed removal attempts must clear the owned descriptor collection'
  );
});

async function fanoutDiscoveryFixture(t, onOpen = () => {}) {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const provider = locationStores(store);
  const local = new internal.ZLinkLocationRuntime({ stores: provider, ownerId: 'client-owner' });
  await local.start('client-host');
  t.after(() => local.stop());
  const owner = await store.claimOwnerLease('remote-owner', 30_000);
  await store.updateFanoutPublisher(fanoutDescriptor(owner.token), 1);
  const registration = internal.createFrameworkRegistration({
    channels: {
      events: {
        subscriber: { manualConnections: [] },
        publishHandlers: [{ packetName: 'event', handler: { handle() {} } }]
      }
    },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  const calls = [];
  const sockets = {
    notifyFanoutTopology() {},
    removeFanoutPublisher() {},
    openFanoutSubscriberConnection() {
      calls.push('open');
      onOpen(runtime);
      return fakeSubscriber('late');
    },
    async closeFanoutSubscriberConnection() {
      calls.push('close');
    }
  };
  let listCalls = 0;
  const originalList = store.listFanoutPublishers.bind(store);
  store.listFanoutPublishers = async (...args) => {
    listCalls += 1;
    return originalList(...args);
  };
  const runtime = new ZLinkFanoutLocationRuntime(
    registration,
    sockets,
    local,
    provider,
    { pollingIntervalMs: 60_000 },
    () => {
      calls.push('receive');
      return async () => {};
    }
  );
  t.after(() => runtime.stop());
  return { runtime, store, calls, listCallCount: () => listCalls };
}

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

function pauseNextListing(store) {
  const list = store.listFanoutPublishers.bind(store);
  const entered = deferred();
  const pending = deferred();
  store.listFanoutPublishers = async (...args) => {
    store.listFanoutPublishers = list;
    const page = await list(...args);
    entered.resolve(page);
    return pending.promise;
  };
  return { entered, pending };
}

test('fanout ignores discovery completing after stop', { timeout: 3000 }, async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { runtime, store, calls, listCallCount } = await fanoutDiscoveryFixture(t);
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
  'fanout isolates restarted discovery from late success and failure',
  { timeout: 3000 },
  async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const { runtime, store, calls, listCallCount } = await fanoutDiscoveryFixture(t);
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
    assert.equal(runtime.topologyTargets('events').length, 1);
    const callsBeforeTick = listCallCount();
    t.mock.timers.tick(60_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(listCallCount(), callsBeforeTick + 1);
    assert.deepEqual(calls, []);
    assert.equal(runtime.topologyTargets('events').length, 1);
  }
);

test('fanout closes an unregistered socket when opening triggers stop', async (t) => {
  let stopping;
  const { runtime, calls } = await fanoutDiscoveryFixture(t, (opening) => {
    stopping = opening.stop();
  });
  await runtime.start();
  await stopping;
  assert.deepEqual(calls, ['open', 'close']);
});

async function delayedPublisher(t, { renew = false, options } = {}) {
  const store = new internal.ZLinkInMemoryLocationRepository();
  const stores = locationStores(store);
  const local = new internal.ZLinkLocationRuntime({
    stores,
    ownerId: 'publisher',
    options
  });
  await local.start('publisher-node');
  const registration = internal.createFrameworkRegistration({
    channels: { events: { routingId: 'events-publisher', publisher: {} } },
    locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() }
  });
  let endpoint = 'tcp://127.0.0.1:45101';
  const runtime = new ZLinkFanoutLocationRuntime(
    registration,
    { publisher() {}, fanoutPublisherEndpoint: () => endpoint },
    local,
    stores,
    { pollingIntervalMs: 60_000 },
    () => async () => {}
  );
  t.after(async () => {
    await runtime.stop();
    await local.stop();
  });
  if (renew) await runtime.start();
  const update = store.updateFanoutPublisher.bind(store);
  const entered = deferred();
  const release = deferred();
  store.updateFanoutPublisher = async (...args) => {
    store.updateFanoutPublisher = update;
    const result = await update(...args);
    assert.equal(result.status, 'stored');
    entered.resolve();
    await release.promise;
    return result;
  };
  const starting = renew ? runtime.tick() : runtime.start();
  await entered.promise;
  await runtime.stop();
  endpoint = 'tcp://127.0.0.1:45102';
  return { runtime, store, starting, release, endpoint, local };
}

test('fanout removes a claim acknowledged after stop', { timeout: 3000 }, async (t) => {
  const { store, starting, release } = await delayedPublisher(t);
  release.resolve();
  await starting;
  assert.deepEqual((await store.listFanoutPublishers('events')).items, []);
});

test('fanout restarts at a new endpoint after a late claim', { timeout: 3000 }, async (t) => {
  const { runtime, store, starting, release, endpoint } = await delayedPublisher(t);
  release.resolve();
  await starting;
  await runtime.start();
  assert.deepEqual(
    (await store.listFanoutPublishers('events')).items.map((row) => row.endpoint),
    [endpoint]
  );
});

test(
  'fanout cancellation releases a restart waiting on a previous claim',
  { timeout: 3000 },
  async (t) => {
    const { runtime, starting, release } = await delayedPublisher(t);
    try {
      const controller = new AbortController();
      const cancelled = runtime.start(controller.signal);
      controller.abort();
      await assert.rejects(cancelled, { name: 'AbortError' });
      const restart = runtime.start();
      await runtime.stop();
      await restart;
    } finally {
      release.resolve();
      await starting;
    }
  }
);

test(
  'fanout retries failed late removal before a changed endpoint claim',
  { timeout: 3000 },
  async (t) => {
    const { runtime, store, starting, release, endpoint } = await delayedPublisher(t);
    const remove = store.removeFanoutPublisher.bind(store);
    store.removeFanoutPublisher = async (...args) => {
      store.removeFanoutPublisher = remove;
      throw new Error('late removal failed');
    };
    const restarting = runtime.start();
    release.resolve();
    await assert.rejects(starting, /late removal failed/);
    await restarting;
    assert.deepEqual(
      (await store.listFanoutPublishers('events')).items.map((row) => row.endpoint),
      [endpoint]
    );
  }
);

test(
  'fanout leaves the restarted publisher intact after a delayed renewal',
  { timeout: 3000 },
  async (t) => {
    const { runtime, store, starting, release, endpoint } = await delayedPublisher(t, {
      renew: true
    });
    assert.deepEqual((await store.listFanoutPublishers('events')).items, []);
    const restart = runtime.start();
    release.resolve();
    await Promise.all([starting, restart]);
    const page = await store.listFanoutPublishers('events');
    assert.deepEqual(
      page.items.map((row) => row.endpoint),
      [endpoint]
    );
  }
);

test('fanout skips failed cleanup from an older lease', { timeout: 3000 }, async (t) => {
  const { runtime, store, starting, release, endpoint, local } = await delayedPublisher(t);
  const remove = store.removeFanoutPublisher.bind(store);
  const old = local.currentOwnerToken;
  store.removeFanoutPublisher = async (key, owner, signal) => {
    if (owner.leaseGeneration === old.leaseGeneration) throw new Error('obsolete removal');
    return remove(key, owner, signal);
  };
  release.resolve();
  await assert.rejects(starting, /obsolete removal/);
  await local.stop();
  await local.start('publisher-node');
  assert.notEqual(local.currentOwnerToken.leaseGeneration, old.leaseGeneration);
  await runtime.start();
  const page = await store.listFanoutPublishers('events');
  assert.deepEqual(
    page.items.map((row) => [row.endpoint, row.leaseGeneration]),
    [[endpoint, local.currentOwnerToken.leaseGeneration]]
  );
});

test('fanout bounds an unresponsive late removal before retrying', { timeout: 3000 }, async (t) => {
  const { runtime, store, starting, release, endpoint } = await delayedPublisher(t, {
    options: { ownerLeaseRenewTimeoutMs: 100 }
  });
  const remove = store.removeFanoutPublisher.bind(store);
  store.removeFanoutPublisher = () => {
    store.removeFanoutPublisher = remove;
    return new Promise(() => {});
  };
  const restart = runtime.start();
  release.resolve();
  await assert.rejects(starting, { name: 'ZLinkDescriptorPublicationUnconfirmedError' });
  await restart;
  assert.deepEqual(
    (await store.listFanoutPublishers('events')).items.map((row) => row.endpoint),
    [endpoint]
  );
});
