const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const deferred = require('./helpers/deferred.cjs');
const framework = require('../../packages/framework/dist/internal');
const {
  ServiceLivenessRegistry
} = require('../../packages/framework/dist/runtime/foundation/service-liveness-registry');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkChannelSocketRegistry
} = require('../../packages/framework/dist/runtime/channels/channel-socket-registry');
const connector = require('../../packages/stream-connector/dist');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const { holdJobMemory } = require('./helpers/job-memory');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

const ANY_LOOPBACK_PORT = 'tcp://127.0.0.1:*';
const MAINTENANCE_TICK_MS = 50;

async function until(predicate, what) {
  const deadline = Date.now() + 10_000;
  while (!predicate()) {
    if (Date.now() >= deadline) assert.fail(`${what} did not happen within 10 seconds.`);
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}

function typedPacket(packetName, value) {
  const PacketType = { [packetName]: class {} }[packetName];
  return Object.assign(new PacketType(), value);
}

/** Lets `milliseconds` pass for the hosts in steps that every maintenance tick observes. */
async function pass(clock, milliseconds) {
  for (let passed = 0; passed < milliseconds; passed += 1_000) {
    clock.advance(1_000);
    await new Promise((resolve) => setTimeout(resolve, 2 * MAINTENANCE_TICK_MS));
  }
}

async function startMeshPair(t, onWork) {
  class WorkHandler {
    async handle(message) {
      onWork(message);
    }
  }
  const clock = fixedRidHostClock(t);
  const start = async (registration) => {
    const host = new framework.ZLinkFrameworkRuntimeHost({
      registration,
      providerResolver: { resolve: (type) => new type() }
    });
    t.after(() => host.stop());
    await host.start();
    await finishFixedRidHostStartup(host, clock, framework.ZLinkFrameworkRuntimeState.Preparing);
    return host;
  };
  const receiver = await start(
    framework.createFrameworkRegistration({
      applicationJobQueue: { maxQueuedApplicationJobs: 2n },
      locations: { options: { ownerLeaseFencingMarginMs: 1_100 } },
      spotNodes: {
        mesh: {
          router: { routingId: 'receiver', bind: ANY_LOOPBACK_PORT },
          meshChannels: {
            work: { server: true, sendHandlers: [{ packetName: 'Work', handlerType: WorkHandler }] }
          }
        }
      }
    })
  );
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
      const mesh = builder.addRouteMesh('mesh').listen(ANY_LOOPBACK_PORT).routingId('sender');
      mesh
        .peerConnections()
        .connect('receiver', receiver.requireMeshNode(undefined).status().localEndpoint);
      mesh.channel('work').client();
    })
  );
  const sender = await start(registration);
  const peerReady = (host, peerRid) =>
    host.routeMeshRuntime
      .snapshot('mesh')
      .peers.some(
        (peer) => String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
      );
  await until(
    () => peerReady(sender, 'receiver') && peerReady(receiver, 'sender'),
    'both RouteMesh peers becoming Ready'
  );
  return {
    clock,
    receiver,
    sender,
    peerReady,
    client: new framework.DefaultZLinkRouteClient(
      registration,
      sender.routeTransport,
      sender.spotRouterChannelIdForMesh
    )
  };
}

test('a RouteMesh pair survives 20 seconds of full job memory and every message arrives', async (t) => {
  const received = [];
  const pair = await startMeshPair(t, (message) => received.push(message.id));
  const ticks = t.mock.method(ServiceLivenessRegistry.prototype, 'tick');
  const timedOut = () => ticks.mock.calls.flatMap(({ result }) => result.timedOutNodes);
  const memory = holdJobMemory(pair.receiver.applicationJobQueue);
  const sent = [0, 1, 2, 3, 4].map((id) =>
    pair.client.sendToChannel('work', typedPacket('Work', { id })).submit()
  );
  await until(
    () => pair.receiver.applicationJobQueue.snapshot().capacityWaiters > 0n,
    'the receiver waiting for job memory'
  );
  await pass(pair.clock, 20_000);
  assert.deepEqual(received, []);
  assert.equal(pair.peerReady(pair.receiver, 'sender'), true);
  assert.ok(ticks.mock.callCount() > 0);
  assert.deepEqual(timedOut(), []);
  memory.releaseBeforeHandler();
  await until(() => received.length === 5, 'all five messages');
  await Promise.all(sent);
  assert.deepEqual(received, [0, 1, 2, 3, 4]);
  assert.equal(pair.receiver.applicationJobQueue.jobMemoryBytes, 0);
});

test('a fanout subscriber survives 20 seconds of a full combined count and every message arrives', async (t) => {
  const clock = fixedRidHostClock(t);
  const received = [];
  let subscribed = false;
  const publisherRegistration = framework.createFrameworkRegistration({
    channels: { events: { publisher: { bind: ANY_LOOPBACK_PORT } } }
  });
  const publisher = new framework.ZLinkFrameworkRuntimeHost({
    registration: publisherRegistration
  });
  t.after(() => publisher.stop());
  await publisher.start();
  const options = framework.createFrameworkOptions((builder) => {
    builder
      .addFanoutChannel('events')
      .enableSubscriber(publisher.getListenerStatus('fanout', 'events').endpoint);
  });
  options.applicationJobQueue = { maxQueuedApplicationJobs: 1n };
  options.channels.events.publishHandlers = [
    {
      packetName: 'Event',
      handler: {
        handle(message) {
          // A warm-up message may still arrive after the first one was handled.
          if (message.id === 'warm-up') subscribed = true;
          else received.push(message.id);
        }
      }
    }
  ];
  const subscriber = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration(options)
  });
  t.after(() => subscriber.stop());
  await subscriber.start();
  const fanout = new framework.DefaultZLinkFanoutClient(
    publisherRegistration,
    publisher.channelTransport
  );
  const publish = (id) => fanout.publish('events', 'topic', typedPacket('Event', { id })).submit();
  // Publishing before the subscription reaches the publisher is lost by contract.
  for (let attempt = 0; !subscribed; attempt += 1) {
    assert.ok(attempt < 1_000, 'the subscriber never received a message');
    await publish('warm-up');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  const queue = subscriber.applicationJobQueue;
  await until(() => queue.snapshot().permitsInUse === 0n, 'the warm-up messages ending');
  const closed = t.mock.method(
    ZLinkChannelSocketRegistry.prototype,
    'closeFanoutSubscriberConnection'
  );
  const held = queue.takeResident('unpausable');
  for (let id = 0; id < 5; id += 1) await publish(id);
  await until(() => queue.snapshot().capacityWaiters > 0n, 'the subscriber waiting for a permit');
  await pass(clock, 20_000);
  assert.deepEqual(received, []);
  assert.equal(closed.mock.callCount(), 0, 'the publisher connection stays');
  held.releaseAfterInternalProcessing();
  await until(() => received.length === 5, 'all five messages');
  assert.deepEqual(received, [0, 1, 2, 3, 4]);
  assert.equal(closed.mock.callCount(), 0, 'the publisher connection stays');
  assert.equal(queue.unpausableCount, 0);
});

test('a ClientServer Server receives while its handlers wait and a paused Client still gets its reply', async (t) => {
  const release = deferred();
  const handled = [];
  let counted = 0;
  const server = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration({
      applicationJobQueue: { maxQueuedApplicationJobs: 1n },
      channels: {
        work: {
          server: { bind: ANY_LOOPBACK_PORT },
          sendHandlers: [
            {
              packetName: 'Work',
              handler: {
                async handle(message) {
                  handled.push(message.id);
                  await release.promise;
                }
              }
            }
          ],
          requestHandlers: [
            { packetName: 'Ask', handler: { handle: () => ({ answer: (counted += 1) }) } }
          ]
        }
      }
    })
  });
  t.after(() => {
    // stop() waits for the handlers that this test holds.
    release.resolve();
    return server.stop();
  });
  await server.start();
  const registration = framework.createFrameworkRegistration({
    applicationJobQueue: { maxQueuedApplicationJobs: 1n },
    channels: {
      work: {
        client: {
          manualConnections: [server.getListenerStatus('clientServer', 'work').endpoint]
        }
      }
    }
  });
  const client = new framework.ZLinkFrameworkRuntimeHost({ registration });
  t.after(() => client.stop());
  await client.start();
  const channels = new framework.DefaultZLinkChannelClient(registration, client.channelTransport);
  const ask = () =>
    channels.requestToChannel('work', typedPacket('Ask', {})).timeout(10_000).submit();
  assert.deepEqual(await ask(), { answer: 1 });

  const waiting = client.applicationJobQueue.takeResident('local');
  waiting.markApplicationQueued(0);
  assert.equal(client.applicationJobQueue.pressureState(), 'paused');
  assert.deepEqual(await ask(), { answer: 2 });
  waiting.releaseBeforeHandler();

  for (let id = 0; id < 10; id += 1)
    await channels.sendToChannel('work', typedPacket('Work', { id })).submit();
  await until(() => handled.length === 10, 'all ten messages reaching the handler');
  assert.deepEqual(handled, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.equal(server.applicationJobQueue.snapshot().capacityWaitCount, 0n);
});

test('packets relayed to a busy Actor stop the STREAM reader at the maximum', async (t) => {
  const maximum = 4;
  const packets = 30;
  const received = [];
  const started = deferred();
  const release = deferred();
  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class Factory {
    async create(context) {
      return new Player(context);
    }
  }
  class Entry {
    constructor(context) {
      this.context = context;
    }
    configure() {}
  }
  class Notice {
    async handle(_spot, _actor, _context, message) {
      received.push(message.id);
      started.resolve();
      await release.promise;
    }
  }
  nestjs.zlinkEntrySpotActorSendHandler({
    entrySpot: () => Entry,
    actor: () => Player,
    packetName: 'Notice'
  })(Notice);
  let actorRef;
  class SessionFactory {
    async create(context) {
      return {
        context,
        async onDispatch(dispatch, message) {
          if (dispatch.actor) return await dispatch.actor.relay(dispatch, message);
          await context.actors.bindOrGet(actorRef);
          await context.client.reply({ bound: true }).submit();
        }
      };
    }
  }
  const builder = nestjs
    .zlinkFramework()
    .addLocationStore(createEmptyInMemoryLocationStoreForTesting());
  builder.configureInboundDispatch().maxQueuedApplicationJobs(BigInt(maximum));
  builder
    .addRouteMesh('relay')
    .listen('tcp://127.0.0.1:0')
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', Factory, (factory) => factory.disableRelocation());
  builder
    .addStreamNode('clients')
    .bind('ws://127.0.0.1:*')
    .enableActorDispatch()
    .registerSession(SessionFactory);
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [Factory, SessionFactory, Notice]
  })(AppModule);
  const app = await createBrowserSafeStreamApp(
    () => NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false }),
    'clients'
  );
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: runtime.getListenerStatus('stream', 'clients').endpoint,
    reconnect: { enabled: false },
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  t.after(async () => {
    release.resolve();
    await client.close();
    await app.close();
  });
  const actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
  await actors.getOrCreate('player-1', 'player').inMesh('relay').submit();
  actorRef = await actors.find('player-1');
  await client.connect();
  assert.deepEqual(await client.request({}).packetName('Bind').submit(), { bound: true });

  const queue = runtime.applicationJobQueue;
  const sends = Array.from({ length: packets }, (_, id) =>
    client.actor('player-1').send({ id }).packetName('Notice').submit()
  );
  await started.promise;
  await until(
    () => queue.snapshot().capacityWaiters === 1n && queue.snapshot().reservedSupplyPermits === 0n,
    'the STREAM reader waiting at the maximum'
  );
  // Let every turn that is already due finish, then the wait must still stand.
  for (let index = 0; index < 20; index += 1) await turn();
  assert.deepEqual(received, [0]);
  assert.equal(queue.snapshot().capacityWaiters, 1n);
  assert.equal(queue.unpausableCount >= maximum, true);
  // One packet may pass while the reader holds the last permit.
  assert.equal(queue.unpausableCount <= maximum + 1, true);
  // Another source is not held back by them.
  const remote = await queue.acquire(undefined, 'remote');
  remote.releaseAfterInternalProcessing();
  release.resolve();
  await Promise.all(sends);
  await until(() => received.length === packets, 'every relayed packet');
  assert.deepEqual(
    received,
    Array.from({ length: packets }, (_, id) => id)
  );
  await until(() => queue.unpausableCount === 0, 'the last permit returning');
  assert.equal(queue.jobMemoryBytes, 0);
});
