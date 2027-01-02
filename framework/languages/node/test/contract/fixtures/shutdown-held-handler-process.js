'use strict';

// One host stops while its handler ignores cancellation. argv[2]: the handler kind.
// argv[3]: what the handler does after the deadline, 'reply' or 'throw'.
// Prints one line of JSON.
require('reflect-metadata');
const { setTimeout: delay } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { logs } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const nestjs = require('../../../packages/nestjs/dist');
const internal = require('../../../packages/framework/dist/internal');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

const [kind, late] = process.argv.slice(2);
const MESH = 'held-handler-mesh';
const CHANNEL = 'held-handler-channel';
const TYPE = 'held-handler-object';
const DEADLINE_MS = 500;
const AFTER_DEADLINE_MS = 6_000;
const SETUP_MS = 15_000;
const PROCESS_MS = 40_000;
const publisherLeaves = kind === 'fanoutPublisherLeaves';
const remote =
  publisherLeaves ||
  kind.endsWith('Remote') ||
  ['clientServer', 'meshNode', 'meshChannel', 'routeChannel'].includes(kind);
const observeLateReply = remote && !kind.startsWith('fanout') && late === 'reply';
const holdClosingForReply = observeLateReply && (kind === 'spotRemote' || kind === 'actorRemote');
const useKeepOpenHandler = observeLateReply && !holdClosingForReply;

// A held handler must not leave this process behind when its test is gone.
setTimeout(() => process.exit(2), PROCESS_MS).unref();

const facts = { unhandled: [], lateReports: [] };
for (const event of ['unhandledRejection', 'uncaughtException'])
  process.on(event, (error) => facts.unhandled.push(`${event}: ${error?.name}: ${error?.message}`));
let stopped = false;
logs.setGlobalLoggerProvider(
  new LoggerProvider({
    processors: [
      {
        onEmit(record) {
          if (stopped) facts.lateReports.push([record.eventName, record.body, record.attributes]);
        },
        forceFlush: async () => {},
        shutdown: async () => {}
      }
    ]
  })
);

function createGate() {
  let openGate;
  const gate = {
    opened: false,
    promise: new Promise((resolve) => {
      openGate = () => {
        gate.opened = true;
        resolve();
      };
    }),
    open() {
      openGate();
    }
  };
  return gate;
}

let entered = 0;
let ended = 0;
const enteredGate = createGate();
const heldGate = createGate();
const keepOpenEnteredGate = createGate();
const keepOpenHeldGate = createGate();
async function hold() {
  entered += 1;
  enteredGate.open();
  await heldGate.promise;
  ended += 1;
  if (late === 'throw') throw new Error('late handler failure');
  return { value: 'held' };
}

class Hold {
  constructor(value) {
    this.value = value;
  }
}
class KeepOpen {}
class HoldHandler {
  handle() {
    return hold();
  }
}
class KeepOpenHandler {
  async handle() {
    keepOpenEnteredGate.open();
    await keepOpenHeldGate.promise;
    return { value: 'kept-open' };
  }
}
class HoldPublishHandler {
  async handle() {
    await hold();
  }
}
class HoldActor {
  constructor(context) {
    this.context = context;
  }
}
class HoldActorFactory {
  async create(context) {
    return new HoldActor(context);
  }
}
class HoldEntrySpot {
  async onCreateActor() {
    return { accepted: true };
  }
  async onActorJoin() {
    return { accepted: true };
  }
  async onJoinedActor() {}
  async onLeaveActor() {}
  async onClosing() {
    if (holdClosingForReply) await keepOpenHeldGate.promise;
  }
}
class HoldSpot {
  async onCreate() {
    return { accepted: true };
  }
  async onClosing() {
    if (holdClosingForReply) await keepOpenHeldGate.promise;
  }
}
class HoldSpotHandler extends HoldHandler {}
class HoldActorHandler extends HoldHandler {}
for (const type of [
  HoldHandler,
  KeepOpenHandler,
  HoldPublishHandler,
  HoldActorFactory,
  HoldEntrySpot,
  HoldSpot
])
  Injectable({ scope: Scope.TRANSIENT })(type);
nestjs.zlinkSpotPacketHandler({ packetName: 'Hold', spot: () => HoldSpot })(HoldSpotHandler);
nestjs.zlinkEntrySpotActorRequestHandler({
  actor: () => HoldActor,
  entrySpot: () => HoldEntrySpot,
  packetName: 'Hold'
})(HoldActorHandler);

function app(builder, providers) {
  class AppModule {}
  Module({ imports: [nestjs.ZLinkModule.forRoot(builder.build())], providers })(AppModule);
  return NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
}

// The public builders do not create a route channel; its receive loop is reached from here only.
async function routeHost(options) {
  const registration = internal.createFrameworkRegistration({
    routeChannels: [{ routerChannelId: CHANNEL, ...options }]
  });
  const host = new internal.ZLinkFrameworkRuntimeHost({ registration });
  await host.start();
  return {
    get: (token) =>
      token === nestjs.ZLINK_FRAMEWORK_RUNTIME
        ? host
        : new internal.DefaultZLinkRouteClient(registration, host.routeTransport)
  };
}

function server(store, port, publisherPort) {
  if (kind === 'routeChannel')
    return routeHost({
      bind: `tcp://127.0.0.1:${port}`,
      routingId: 'held-handler-route-server',
      requestHandlers: [
        { packetName: 'Hold', handler: new HoldHandler() },
        { packetName: 'KeepOpen', handler: new KeepOpenHandler() }
      ]
    });
  const builder = nestjs.zlinkFramework();
  const providers = [];
  const endpoint = `tcp://127.0.0.1:${port}`;
  if (kind === 'clientServer') {
    builder
      .addClientServerChannel(CHANNEL)
      .server()
      .listen(port)
      .addRequestHandler('Hold', HoldHandler)
      .addRequestHandler('KeepOpen', KeepOpenHandler);
    return app(builder, [HoldHandler, KeepOpenHandler]);
  }
  builder.addLocationStore(store);
  if (kind.startsWith('fanout')) {
    const sources = {
      fanoutAutomatic: [],
      fanoutManual: [endpoint],
      fanoutPublisherLeaves: [`tcp://127.0.0.1:${publisherPort}`]
    };
    builder
      .addFanoutChannel(CHANNEL)
      .enablePublisher(endpoint)
      .setRoutingIdPrefix('held-handler-publisher')
      .enableSubscriber(...sources[kind])
      .addPublishHandler('Hold', HoldPublishHandler);
    return app(builder, [HoldPublishHandler]);
  }
  builder.configureLocations().pollingIntervalMs(20);
  const mesh = builder
    .addRouteMesh(MESH)
    .listen(endpoint)
    .setRoutingIdPrefix('held-handler-server');
  if (kind === 'meshNode') {
    mesh.addRequestHandler('Hold', HoldHandler).addRequestHandler('KeepOpen', KeepOpenHandler);
    providers.push(HoldHandler, KeepOpenHandler);
  } else if (kind === 'meshChannel') {
    mesh
      .channel(CHANNEL)
      .server()
      .addRequestHandler('Hold', HoldHandler)
      .addRequestHandler('KeepOpen', KeepOpenHandler);
    providers.push(HoldHandler, KeepOpenHandler);
  } else if (kind.startsWith('spot')) {
    mesh
      .objects()
      .server()
      .addSpotFactory(TYPE, HoldSpot, (factory) => factory.disableRelocation());
    providers.push(HoldSpot, HoldSpotHandler);
  } else {
    mesh
      .objects()
      .server()
      .addEntrySpot(HoldEntrySpot, TYPE)
      .addActorFactory(TYPE, HoldActorFactory, (factory) => factory.disableRelocation());
    providers.push(HoldEntrySpot, HoldActorFactory, HoldActorHandler);
  }
  return app(builder, providers);
}

function caller(store, port, publisherPort) {
  if (publisherLeaves) {
    const builder = nestjs.zlinkFramework();
    builder
      .addFanoutChannel(CHANNEL)
      .enablePublisher(`tcp://127.0.0.1:${publisherPort}`)
      .setRoutingIdPrefix('held-handler-publisher');
    return app(builder, []);
  }
  if (kind === 'routeChannel')
    return routeHost({
      manualConnections: [`tcp://127.0.0.1:${port}`],
      routingId: 'held-handler-route-caller'
    });
  const builder = nestjs.zlinkFramework();
  if (kind === 'clientServer') {
    builder.addClientServerChannel(CHANNEL).client().connect(`tcp://127.0.0.1:${port}`);
    return app(builder, []);
  }
  builder.addLocationStore(store);
  builder.configureLocations().pollingIntervalMs(20);
  const mesh = builder
    .addRouteMesh(MESH)
    .listen('tcp://127.0.0.1:0')
    .setRoutingIdPrefix('held-handler-caller');
  if (kind === 'meshChannel') mesh.channel(CHANNEL).client();
  else if (kind !== 'meshNode') mesh.objects().client();
  return app(builder, []);
}

function send(from, message = new Hold('hold')) {
  switch (kind) {
    case 'clientServer':
      return from.get(nestjs.ZLINK_CHANNEL_CLIENT).requestToChannel(CHANNEL, message).submit();
    case 'meshChannel':
      return from.get(nestjs.ZLINK_CHANNEL_CLIENT).requestToChannel(CHANNEL, message).submit();
    case 'routeChannel':
      return from
        .get(nestjs.ZLINK_ROUTE_CLIENT)
        .requestToNode(CHANNEL, 'held-handler-route-server', message)
        .submit();
    case 'meshNode': {
      const [peer] = from.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).peers;
      return from
        .get(nestjs.ZLINK_ROUTE_CLIENT)
        .requestToNode(MESH, peer.nodeRid, message)
        .submit();
    }
    case 'fanoutAutomatic':
    case 'fanoutManual':
    case 'fanoutPublisherLeaves':
      return from.get(nestjs.ZLINK_FANOUT_CLIENT).publish(CHANNEL, 'hold', message).submit();
    case 'spotLocal':
    case 'spotRemote':
      return from.get(nestjs.ZLINK_SPOT_OUTBOUND).requestToSpot('held-spot', message).submit();
    default:
      return from.get(nestjs.ZLINK_ACTOR_CLIENT).requestToActor('held-actor', message).submit();
  }
}

async function leasePort(leases) {
  const { applicationPortRange, leaseLoopbackPort } = await import(
    '../../../samples/port-lease.mjs'
  );
  const lease = await leaseLoopbackPort(applicationPortRange);
  if (lease === undefined) throw new Error('expected a leased loopback port');
  leases.push(lease.leasePath);
  return lease.port;
}

async function within(promise, milliseconds) {
  const started = performance.now();
  const result = await Promise.race([
    promise.then(
      (value) => ({ done: true, value }),
      (error) => ({ done: true, error: `${error?.name}: ${error?.message}` })
    ),
    delay(milliseconds, { done: false }, { ref: true })
  ]);
  return { ...result, ms: Math.round(performance.now() - started) };
}

async function sendUntilEntered(sendOnce, gate, label) {
  const setup = performance.now();
  // A slow machine may let more than one attempt in, so every attempt is kept.
  const attempts = [];
  while (!gate.opened) {
    if (performance.now() - setup > SETUP_MS) {
      const last = attempts.length > 0 ? await within(attempts.at(-1), 100) : undefined;
      throw new Error(`setup: no ${label} ran. ${JSON.stringify(last)}`);
    }
    const attempt = Promise.resolve()
      .then(sendOnce)
      .then(
        (reply) => ({ reply }),
        (error) => ({ error: `${error?.kind ?? error?.name}: ${error?.message}` })
      );
    attempts.push(attempt);
    const outcome = await Promise.race([
      gate.promise.then(() => 'entered'),
      attempt.then(() => 'settled'),
      delay(500, 'timeout')
    ]);
    if (outcome === 'entered') break;
    if (outcome === 'settled') await Promise.race([gate.promise, delay(20)]);
  }
  return attempts;
}

async function collectRequests(requests, timeoutMs) {
  return (await Promise.all(requests.map((request) => within(request, timeoutMs)))).map(
    ({ value }) => value
  );
}

async function waitForHeldReply(requests, timeoutMs) {
  const firstHeld = new Promise((resolve) => {
    let remaining = requests.length;
    if (remaining === 0) {
      resolve(undefined);
      return;
    }
    for (const request of requests) {
      request.then((result) => {
        if (result?.reply?.value === 'held') {
          resolve(result);
          return;
        }
        remaining -= 1;
        if (remaining === 0) resolve(undefined);
      });
    }
  });
  const winner = await within(firstHeld, timeoutMs);
  if (winner.done && winner.value !== undefined) return [winner.value];
  return collectRequests(requests, 0);
}

async function main() {
  const { releasePortLease } = await import('../../../samples/port-lease.mjs');
  const leases = [];
  try {
    const port = await leasePort(leases);
    const store = new ZLinkInMemoryProviderLocationStore();
    const publisherPort = publisherLeaves ? await leasePort(leases) : undefined;
    const serverApp = await server(store, port, publisherPort);
    const from = remote ? await caller(store, port, publisherPort) : serverApp;
    if (kind.startsWith('spot'))
      await serverApp
        .get(nestjs.ZLINK_SPOT_MANAGER)
        .getOrCreate('held-spot', TYPE)
        .inMesh(MESH)
        .submit();
    if (kind.startsWith('actor'))
      await serverApp
        .get(nestjs.ZLINK_ACTOR_MANAGER)
        .getOrCreate('held-actor', TYPE)
        .inMesh(MESH)
        .submit();
    if (useKeepOpenHandler) {
      await sendUntilEntered(
        () => send(from, new KeepOpen()),
        keepOpenEnteredGate,
        'keep-open handler'
      );
    }
    const requests = await sendUntilEntered(() => send(from), enteredGate, 'handler');

    if (publisherLeaves) {
      // The subscriber sees the lost connection, closes it and waits for the handler to end.
      // A manual connection has no public status, so give the event time to arrive.
      await from.close();
      await delay(500);
    }
    const runtime = serverApp.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
    let shutdownSettled = false;
    const stopping = Promise.resolve(runtime.shutdown({ deadlineMs: DEADLINE_MS })).then(
      (result) => {
        shutdownSettled = true;
        facts.endedAtReturn = ended;
        return result;
      }
    );
    const signal = runtime.shutdownDeadline.controller.signal;
    const expired = new Promise((resolve) =>
      signal.addEventListener('abort', resolve, { once: true })
    );
    await Promise.race([expired, stopping]);
    facts.expired = signal.aborted;
    await new Promise((resolve) => setImmediate(resolve));
    heldGate.open();
    if (observeLateReply) {
      // Observe the late reply while another held handler or closing callback
      // keeps ForceStop from closing the socket with zero linger (Host relocation §14).
      facts.requests = await waitForHeldReply(requests, AFTER_DEADLINE_MS);
      facts.shutdownCompletedBeforeReply = shutdownSettled;
      keepOpenHeldGate.open();
    }
    const shutdown = await within(stopping, AFTER_DEADLINE_MS);
    facts.returned = shutdown.done;
    facts.result = shutdown.value ?? shutdown.error;
    if (!shutdown.done) return;
    const next = await within(
      server(new ZLinkInMemoryProviderLocationStore(), port, publisherPort),
      5_000
    );
    facts.sameAddress = next.done ? (next.error ?? 'started') : 'pending';

    stopped = true;

    if (!observeLateReply) {
      facts.requests = kind.startsWith('fanout') ? [] : await collectRequests(requests, 1_000);
    }
    await delay(200);
    facts.entered = entered;
    facts.ended = ended;
  } finally {
    heldGate.open();
    keepOpenHeldGate.open();
    for (const leasePath of leases) releasePortLease(leasePath);
  }
}

main()
  .catch((error) => {
    facts.failure = `${error?.name}: ${error?.message}`;
  })
  .finally(() => {
    const line = JSON.stringify(facts, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value
    );
    process.stdout.write(`${line}\n`, () => process.exit(0));
  });
