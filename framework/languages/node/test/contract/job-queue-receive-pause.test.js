const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const framework = require('../../packages/framework/dist/internal');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceLivenessRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-liveness-registry');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  releaseApplicationJobPermitBeforeHandler,
  runWithApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
const {
  ZLinkActorSerialExecutor
} = require('../../packages/framework/dist/runtime/actors/actor-mailbox');
const {
  ZLinkChannelReceiveLoop,
  ZLinkReceiveRoundRobinCoordinator,
  ZLinkSubscriberReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const {
  encodeChannelEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const fanoutWire = require('../../packages/framework/dist/runtime/channels/fanout-service-wire');
const { serviceRecord } = require('./helpers/framework-record');
const { holdJobMemory } = require('./helpers/job-memory');

const PEER_TIMEOUT_MS = 15_000;
const PUBLISH_KIND = 4;

function jobQueue(maximum = 1n) {
  return new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: maximum }, () => 1n)
  );
}

function fakeClock(t) {
  let now = 1_000;
  t.mock.method(performance, 'now', () => now);
  return { advance: (milliseconds) => (now += milliseconds) };
}

/**
 * A RouteMesh node whose ROUTER is a list of records, with its peers admitted at once.
 * `onReceive` runs for each record, for a test that lets a receive take time.
 */
function meshNode(queue, { peers = ['peer'], onReceive } = {}) {
  const records = [];
  const sent = [];
  const disconnected = [];
  const requests = [];
  let routes = peers;
  const descriptor = {
    meshName: 'pause',
    nodeRoutingId: 'local',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: 'inproc://receive-pause',
    channels: [{ name: 'orders', weight: 100 }],
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server',
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 16,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
  const router = {
    setRoutingId() {},
    setReceiveFlowState() {},
    setReadableHandler() {},
    bind() {},
    localEndpoint: () => descriptor.advertisedEndpoint,
    routesSnapshot: () => routes.map((routingId) => ({ routingId, routeGeneration: 1n })),
    async send(target, parts) {
      sent.push({ target, parts });
    },
    submitSend(target, parts) {
      sent.push({ target, parts });
      return { result: SubmitResult.Ok };
    },
    receive() {
      const record = records.shift();
      if (record !== undefined) onReceive?.();
      return record;
    },
    request(target, _parts, _timeoutMs, completed, _failed, recordReceived) {
      requests.push({ target, completed, recordReceived });
    },
    disconnectRid(target) {
      disconnected.push(target);
    },
    close() {}
  };
  const runtime = new RawServiceMeshRuntime({
    descriptor,
    applicationJobQueue: queue,
    bindingPort: { createHost: () => ({ createRouter: () => router, shutdown() {}, close() {} }) }
  });
  runtime.start();
  runtime.selectedRoutes = new Map(peers.map((peer) => [peer, 1n]));
  for (const peer of peers)
    assert.equal(
      runtime.topology.admit(
        {
          ...descriptor,
          nodeRoutingId: peer,
          advertisedEndpoint: `inproc://receive-pause-${peer}`
        },
        1n,
        undefined,
        () => runtime.liveness.admit(peer, 1n, performance.now()),
        ServiceWireCommand.admit
      ),
      'admitted'
    );
  const receive = (source, command, value, payload) =>
    records.push({
      sourceRid: source,
      sourceRoute: Buffer.from(source),
      routeGeneration: 1n,
      parts: serviceRecord([
        encodeServiceRecord(command, value),
        ...(payload === undefined ? [] : [payload])
      ]),
      close() {}
    });
  return {
    runtime,
    records,
    disconnected,
    requests,
    async endRoute(peer) {
      routes = routes.filter((route) => route !== peer);
      await runtime.observeSelectedRoutes();
    },
    probes: () =>
      sent.filter(({ parts }) => decodeServiceWireRecord(parts).value.livenessProbe !== undefined)
        .length,
    sendNode: (id, source = 'peer') =>
      receive(
        source,
        'nodeSend',
        { payloadDescriptor: { packetName: 'Notice', contentType: 'application/octet-stream' } },
        Buffer.from(String(id))
      ),
    sendChannel: (id) =>
      receive(
        'peer',
        'channelSend',
        {
          channelName: 'orders',
          payloadDescriptor: { packetName: 'Notice', contentType: 'application/octet-stream' }
        },
        Buffer.from(String(id))
      )
  };
}

test('RouteMesh receives past the maximum, also for another owner', async (t) => {
  fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  try {
    // The first owner never drains, as when its handler waits for a reply.
    for (let id = 0; id < 5; id += 1) node.sendNode(id);
    node.sendChannel('other');
    await node.runtime.pumpBatch();
    assert.equal(node.records.length, 0);
    assert.equal(queue.snapshot().queuedApplicationJobs, 6n);
    assert.equal(queue.snapshot().pressureState, 'paused');
    assert.equal(queue.unpausableCount, 0);
    const owners = new Map();
    for (;;) {
      const claim = node.runtime.mailbox.tryClaim('application', 64, Number.MAX_SAFE_INTEGER);
      if (claim === undefined) break;
      for (const record of claim.record === undefined ? claim.records : [claim.record]) {
        owners.set(claim.owner, (owners.get(claim.owner) ?? 0) + 1);
        record.applicationJob.releaseBeforeHandler();
        record.applicationJob.close();
      }
      node.runtime.mailbox.release(claim);
    }
    assert.deepEqual([...owners.values()].sort(), [1, 5]);
    assert.equal(queue.jobMemoryBytes, 0);
  } finally {
    node.runtime.close();
  }
});

test('a RouteMesh peer survives 20 seconds of full job memory and its records all arrive', async (t) => {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  try {
    await node.runtime.pumpBatch();
    assert.equal(node.probes(), 1);
    clock.advance(10_000);
    const memory = holdJobMemory(queue);
    for (let id = 0; id < 3; id += 1) node.sendNode(id);
    await node.runtime.pumpBatch();
    const probesBefore = node.probes();
    for (let second = 0; second < 20; second += 5) {
      clock.advance(5_000);
      await node.runtime.pumpBatch();
    }
    assert.equal(node.records.length, 3, 'nothing is received without a permit');
    assert.equal(node.probes() - probesBefore, 4, 'probes go on every five seconds');
    assert.deepEqual(node.disconnected, []);
    memory.releaseBeforeHandler();
    await turn();
    // The permit alone does not end the pause, because nothing was read yet.
    assert.equal(queue.snapshot().capacityWaiters, 0n);
    clock.advance(10_000);
    await node.runtime.pumpBatch(false);
    assert.equal(node.records.length, 3);
    assert.deepEqual(node.disconnected, []);
    await node.runtime.pumpBatch();
    assert.equal(node.records.length, 0);
    assert.equal(queue.snapshot().queuedApplicationJobs, 3n);
    // The received records start a full period again.
    clock.advance(PEER_TIMEOUT_MS - 1);
    await node.runtime.pumpBatch(false);
    assert.deepEqual(node.disconnected, []);
    clock.advance(1);
    await node.runtime.pumpBatch(false);
    assert.deepEqual(node.disconnected, ['peer']);
  } finally {
    node.runtime.close();
  }
});

test('a dead RouteMesh peer is found once 15 seconds of reading add up over repeated pauses', async (t) => {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  try {
    await node.runtime.pumpBatch();
    let readingMs = 0;
    while (node.disconnected.length === 0) {
      assert.ok(readingMs < PEER_TIMEOUT_MS, 'the peer must time out after 15 seconds of reading');
      clock.advance(4_000);
      readingMs += 4_000;
      const memory = holdJobMemory(queue);
      await node.runtime.pumpBatch();
      if (node.disconnected.length !== 0) break;
      clock.advance(10_000);
      await node.runtime.pumpBatch();
      assert.deepEqual(node.disconnected, [], 'a pause does not use up the period');
      memory.releaseBeforeHandler();
      await turn();
      await node.runtime.pumpBatch();
    }
    assert.equal(readingMs, 16_000);
  } finally {
    node.runtime.close();
  }
});

test('a peer timeout due right after a pause is scheduled without waiting for the next probe', () => {
  const liveness = new ServiceLivenessRegistry();
  liveness.admit('peer', 'pair', 0);
  liveness.tick(0);
  liveness.tick(14_000);
  liveness.stopReading(14_000);
  liveness.tick(15_000);
  liveness.recordRead(0, 17_000);
  assert.deepEqual(liveness.tick(17_999).timedOutNodes, []);
  assert.equal(liveness.nextDeadlineMs(), 18_000);
  assert.deepEqual(liveness.tick(18_000).timedOutNodes, ['peer']);
});

/**
 * Pauses a node whose peers have 100 ms left. Each record then takes 120 ms, so it
 * ends its receive round and uses up a time that is not paused.
 */
async function pausedWithLittleTimeLeft(t, peers) {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue, { peers, onReceive: () => clock.advance(120) });
  t.after(() => node.runtime.close());
  await node.runtime.pumpBatch();
  clock.advance(PEER_TIMEOUT_MS - 100);
  const memory = holdJobMemory(queue);
  await node.runtime.pumpBatch();
  clock.advance(20_000);
  await node.runtime.pumpBatch();
  assert.deepEqual(node.disconnected, []);
  return {
    node,
    clock,
    async release() {
      memory.releaseBeforeHandler();
      await turn();
    }
  };
}

test('records of another peer do not end the pause of a RouteMesh peer that was not read yet', async (t) => {
  const { node, release } = await pausedWithLittleTimeLeft(t, ['busy', 'first', 'second', 'quiet']);
  // Core takes one record from each route in turn, so the quiet peer is read last.
  for (const peer of ['busy', 'first', 'second', 'quiet', 'busy', 'busy']) node.sendNode(0, peer);
  await release();
  for (let round = 0; round < 6; round += 1) {
    await node.runtime.pumpBatch();
    assert.equal(node.records.length, 5 - round, 'one record ends each receive round');
    assert.deepEqual(node.disconnected, []);
  }
});

test('a dead RouteMesh peer times out although another peer keeps the socket busy', async (t) => {
  const { node, release } = await pausedWithLittleTimeLeft(t, ['busy', 'dead']);
  for (let id = 0; id < 10; id += 1) node.sendNode(id, 'busy');
  await release();
  // The second record completes one turn of both routes, and the dead peer's time goes on.
  let rounds = 0;
  while (node.disconnected.length === 0 && node.records.length > 0) {
    await node.runtime.pumpBatch();
    rounds += 1;
  }
  assert.deepEqual(node.disconnected, ['dead']);
  assert.equal(rounds, 2);
});

test('a route that ended before the pause still counts as a turn until the socket is empty', async (t) => {
  const { node, release } = await pausedWithLittleTimeLeft(t, ['gone', 'busy', 'quiet']);
  await node.endRoute('gone');
  for (const peer of ['gone', 'busy', 'quiet']) node.sendNode(0, peer);
  await release();
  for (let round = 0; round < 3; round += 1) await node.runtime.pumpBatch();
  assert.equal(node.records.length, 0);
  assert.deepEqual(
    node.disconnected.filter((peer) => peer !== 'gone'),
    []
  );
});

test('a RouteMesh peer whose time passed before the pause times out during it', async (t) => {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  try {
    await node.runtime.pumpBatch();
    clock.advance(PEER_TIMEOUT_MS);
    const memory = holdJobMemory(queue);
    await node.runtime.pumpBatch();
    assert.equal(queue.snapshot().capacityWaiters, 1n);
    assert.deepEqual(node.disconnected, ['peer']);
    memory.releaseBeforeHandler();
  } finally {
    node.runtime.close();
  }
});

test('a reply during a pause restores 15 seconds and leaves the pause standing', async (t) => {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  try {
    await node.runtime.pumpBatch();
    const pending = node.runtime.requestToNode(
      'peer',
      { packetName: 'Ask', contentType: 'application/octet-stream', payload: Buffer.from('ask') },
      60_000
    );
    pending.promise.catch(() => undefined);
    assert.equal(node.requests.length, 1);
    clock.advance(10_000);
    const memory = holdJobMemory(queue);
    await node.runtime.pumpBatch();
    clock.advance(5_000);
    // The Completion lane is read without a permit.
    node.requests[0].recordReceived();
    clock.advance(30_000);
    await node.runtime.pumpBatch();
    assert.deepEqual(node.disconnected, [], 'the pause goes on after the reply');
    memory.releaseBeforeHandler();
    await turn();
    await node.runtime.pumpBatch();
    clock.advance(PEER_TIMEOUT_MS - 1);
    await node.runtime.pumpBatch(false);
    assert.deepEqual(node.disconnected, [], 'the reply restored the full period');
    clock.advance(1);
    await node.runtime.pumpBatch(false);
    assert.deepEqual(node.disconnected, ['peer']);
  } finally {
    node.runtime.close();
  }
});

test('a recovered first request of an Instance Spot counts at once while job memory is full', () => {
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  try {
    const memory = holdJobMemory(queue);
    const baseline = queue.jobMemoryBytes;
    const owner = node.runtime.takeResidentIngress(50);
    const job = owner.acquire('application');
    owner.close();
    assert.equal(queue.snapshot().capacityWaitCount, 0n);
    assert.equal(queue.snapshot().queuedApplicationJobs, 2n);
    assert.equal(queue.jobMemoryBytes - baseline, 4096 + 100);
    assert.equal(queue.unpausableCount, 0);
    job.releaseBeforeHandler();
    job.close();
    memory.releaseBeforeHandler();
    assert.equal(queue.jobMemoryBytes, 0);
  } finally {
    node.runtime.close();
  }
});

/** A Classic fanout subscriber: the socket registry owns the deadline, the loop reads. */
function fanoutSubscriber(queue, { roundRobin, beforeHandler } = {}) {
  const registration = framework.createFrameworkRegistration({
    channels: {
      events: {
        subscriber: { manualConnections: ['tcp://127.0.0.1:9501'] },
        publishHandlers: [{ packetName: 'Event', handler: { handle() {} } }]
      }
    }
  });
  const incoming = [];
  const received = [];
  const terminated = [];
  let wake;
  const subscriber = {
    nativeInstance: {},
    setChannelName() {},
    setSubscription() {},
    connect() {},
    disconnect() {},
    subscribe(target) {
      const next = incoming.shift();
      if (next === undefined) return false;
      target.topic = next.topic;
      target.parts = next.parts;
      return true;
    },
    async dispose() {}
  };
  const sockets = new ZLinkChannelSocketRegistry(
    registration,
    { createSubscriberSocket: () => subscriber },
    {},
    {
      openSocketMonitor: () => ({
        nativeInstance: {},
        onEvent() {},
        recv() {},
        drain: () => 0,
        async dispose() {}
      })
    }
  );
  sockets.openFanoutSubscriberConnection('events', 'publisher', 'tcp://127.0.0.1:9501', {
    onReady() {},
    onTerminated: (reason) => terminated.push(reason)
  });
  let readable = false;
  const loop = new ZLinkSubscriberReceiveLoop(
    {
      createReadablePoller: () => ({
        wait: () => readable,
        waitForReadable: (signal) =>
          new Promise((resolve) => {
            wake = resolve;
            if (signal.aborted) resolve(false);
            signal.addEventListener('abort', () => resolve(false), { once: true });
          }),
        markDrained() {
          readable = false;
        },
        dispose() {}
      }),
      createTopicMessage: () => ({ topic: '', parts: [], close() {} })
    },
    subscriber,
    {
      async dispatch(message) {
        await beforeHandler;
        releaseApplicationJobPermitBeforeHandler();
        received.push(message.topic);
      }
    },
    queue,
    (message) => ({
      consumed: sockets.handleFanoutInbound('publisher', message, subscriber),
      decodedHeader: undefined
    }),
    roundRobin,
    undefined,
    undefined,
    undefined,
    sockets.fanoutReadClock('publisher')
  );
  const running = loop.run();
  const settle = async () => {
    for (let index = 0; index < 5; index += 1) await turn();
  };
  return {
    received,
    terminated,
    incoming,
    settle,
    tick: () => sockets.tickClientServerLiveness(performance.now()),
    deliver(...topics) {
      for (const topic of topics)
        incoming.push({
          topic,
          parts:
            topic === fanoutWire.FANOUT_LIVENESS_TOPIC
              ? [part(fanoutWire.FANOUT_LIVENESS_PAYLOAD)]
              : encodeChannelEnvelopeParts(
                  PUBLISH_KIND,
                  'events',
                  'Event',
                  {},
                  undefined,
                  topic
                ).map((value) => ZLinkBufferMessage.from(value))
        });
      this.ready();
    },
    /** Core reports the socket readable even when a later read finds nothing. */
    ready() {
      readable = true;
      wake?.(true);
    },
    async close() {
      await loop.stop();
      await running;
      await sockets.dispose();
    }
  };
}

function part(bytes) {
  return { data: () => bytes, size: () => bytes.byteLength, close() {} };
}

for (const limit of ['job memory', 'combined count']) {
  test(`a fanout publisher survives 20 seconds of a full ${limit} and its messages all arrive`, async (t) => {
    const clock = fakeClock(t);
    const queue = jobQueue(1n);
    const fanout = fanoutSubscriber(queue);
    try {
      fanout.deliver(fanoutWire.FANOUT_LIVENESS_TOPIC);
      await fanout.settle();
      clock.advance(10_000);
      const held = limit === 'job memory' ? holdJobMemory(queue) : queue.takeResident('unpausable');
      fanout.deliver('first', 'second', 'third');
      await fanout.settle();
      for (let second = 0; second < 20; second += 5) {
        clock.advance(5_000);
        fanout.tick();
      }
      assert.deepEqual(fanout.terminated, []);
      assert.equal(fanout.incoming.length, 3, 'nothing is received without a permit');
      held.releaseAfterInternalProcessing();
      await fanout.settle();
      assert.deepEqual(fanout.received, ['first', 'second', 'third']);
      clock.advance(PEER_TIMEOUT_MS - 1);
      fanout.tick();
      assert.deepEqual(fanout.terminated, []);
      clock.advance(1);
      fanout.tick();
      assert.deepEqual(fanout.terminated, ['deadline']);
    } finally {
      await fanout.close();
    }
  });
}

test('a fanout publisher whose time passed before the pause times out during it', async (t) => {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const fanout = fanoutSubscriber(queue);
  try {
    fanout.deliver(fanoutWire.FANOUT_LIVENESS_TOPIC);
    await fanout.settle();
    clock.advance(PEER_TIMEOUT_MS);
    const held = queue.takeResident('unpausable');
    fanout.ready();
    await fanout.settle();
    assert.equal(queue.snapshot().capacityWaiters, 1n);
    fanout.tick();
    assert.deepEqual(fanout.terminated, ['deadline']);
    held.releaseAfterInternalProcessing();
  } finally {
    await fanout.close();
  }
});

test('a dead fanout publisher is found once 15 seconds of reading add up over repeated pauses', async (t) => {
  const clock = fakeClock(t);
  const queue = jobQueue(1n);
  const fanout = fanoutSubscriber(queue);
  try {
    fanout.deliver(fanoutWire.FANOUT_LIVENESS_TOPIC);
    await fanout.settle();
    let readingMs = 0;
    while (fanout.terminated.length === 0) {
      assert.ok(
        readingMs < PEER_TIMEOUT_MS,
        'the publisher must time out after 15 seconds of reading'
      );
      clock.advance(4_000);
      readingMs += 4_000;
      fanout.tick();
      if (fanout.terminated.length !== 0) break;
      const held = queue.takeResident('unpausable');
      fanout.ready();
      await fanout.settle();
      clock.advance(10_000);
      fanout.tick();
      assert.deepEqual(fanout.terminated, [], 'a pause does not use up the period');
      held.releaseAfterInternalProcessing();
      await fanout.settle();
    }
    assert.equal(readingMs, 16_000);
  } finally {
    await fanout.close();
  }
});

test('a full combined count stops fanout while RouteMesh keeps receiving', async (t) => {
  fakeClock(t);
  const queue = jobQueue(1n);
  const node = meshNode(queue);
  const fanout = fanoutSubscriber(queue);
  try {
    const stream = queue.takeResident('unpausable');
    stream.markApplicationQueued(0);
    fanout.deliver('event');
    await fanout.settle();
    node.sendNode('mesh');
    await node.runtime.pumpBatch();
    assert.equal(node.records.length, 0);
    assert.equal(fanout.incoming.length, 1);
    assert.equal(queue.snapshot().queuedApplicationJobs, 2n);
    stream.releaseBeforeHandler();
    await fanout.settle();
    assert.deepEqual(fanout.received, ['event']);
  } finally {
    await fanout.close();
    node.runtime.close();
  }
});

test('closing a fanout source that waits for the combined count lets the next one receive', async (t) => {
  fakeClock(t);
  const queue = jobQueue(1n);
  const closing = fanoutSubscriber(queue);
  const next = fanoutSubscriber(queue);
  try {
    const held = queue.takeResident('unpausable');
    closing.deliver('closed');
    await closing.settle();
    next.deliver('event');
    await next.settle();
    assert.equal(queue.snapshot().capacityWaiters, 2n);
    await closing.close();
    assert.equal(queue.snapshot().capacityWaiters, 1n);
    held.releaseAfterInternalProcessing();
    await next.settle();
    assert.deepEqual(closing.received, []);
    assert.deepEqual(next.received, ['event']);
    assert.equal(queue.snapshot().capacityWaiters, 0n);
    assert.equal(queue.unpausableCount, 0);
  } finally {
    await closing.close();
    await next.close();
  }
});

test('a fanout source waiting for the combined count leaves the receive turn to ClientServer', async (t) => {
  fakeClock(t);
  const queue = jobQueue(1n);
  const roundRobin = new ZLinkReceiveRoundRobinCoordinator();
  let startHandler;
  const beforeHandler = new Promise((resolve) => (startHandler = resolve));
  const fanout = fanoutSubscriber(queue, { roundRobin, beforeHandler });
  const records = ['first', 'second'];
  const handled = [];
  let serverReadable = true;
  const server = new ZLinkChannelReceiveLoop(
    'work',
    {
      recv() {
        const kind = records.shift();
        return kind === undefined ? undefined : { kind, parts: [], close() {} };
      }
    },
    { flowEnabled: () => false, dispatch: async ({ kind }) => void handled.push(kind) },
    undefined,
    undefined,
    {
      wait: () => serverReadable,
      markDrained() {
        serverReadable = false;
      },
      waitForReadable: async () => false,
      dispose() {}
    },
    queue,
    assert.fail,
    roundRobin
  );
  try {
    // The first message waits for its handler, so the second one finds the count full.
    fanout.deliver('one', 'two');
    await fanout.settle();
    assert.equal(fanout.incoming.length, 1);
    assert.equal(queue.snapshot().capacityWaiters, 1n);
    const running = server.run();
    await fanout.settle();
    assert.deepEqual(handled, ['first', 'second']);
    await running;
    startHandler();
    await fanout.settle();
    assert.deepEqual(fanout.received, ['one', 'two']);
  } finally {
    startHandler();
    await server.stop();
    await fanout.close();
  }
});

test('a turn queued by a started handler does not take the permits of the records behind it', async () => {
  const queue = jobQueue(4n);
  const mailbox = new ZLinkActorSerialExecutor('actor', 'spot');
  let finish;
  const running = mailbox.execute(() => new Promise((resolve) => (finish = resolve)));
  await turn();
  const source = queue.takeResident('remote');
  source.markApplicationQueued(0);
  // The handler of another record has started, so its permit is returned.
  const fromHandler = runWithApplicationJobPermit(source, () => {
    releaseApplicationJobPermitBeforeHandler();
    return mailbox.execute(() => undefined);
  });
  const behind = queue.takeResident('unpausable');
  behind.markApplicationQueued(10);
  const record = runWithApplicationJobPermit(behind, () =>
    mailbox.execute(() => releaseApplicationJobPermitBeforeHandler())
  );
  await turn();
  assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
  assert.equal(queue.unpausableCount, 1);
  finish();
  await Promise.all([running, fromHandler, record]);
  assert.equal(queue.snapshot().permitsInUse, 0n);
  await mailbox.close();
});
