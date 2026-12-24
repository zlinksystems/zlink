'use strict';

// One host whose handler does not end by itself. argv[2]: the handler kind.
// Prints one line that starts with "@@FACT" and holds JSON.
require('reflect-metadata');
const net = require('node:net');
const { setTimeout: delay } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../../packages/nestjs/dist');
const internal = require('../../../packages/framework/dist/internal');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

const kind = process.argv[2];
const MESH = 'drep3-mesh';
const CHANNEL = 'drep3-channel';
const TYPE = 'drep3-object';
const DEADLINE_MS = 500;
const AFTER_DEADLINE_MS = 6_000;
const SETUP_MS = 15_000;
const remote = kind.endsWith('Remote') || ['clientServer', 'meshNode', 'meshChannel', 'routeChannel'].includes(kind);

const facts = { kind, late: [] };
for (const event of ['unhandledRejection', 'uncaughtException'])
  process.on(event, (error) => facts.late.push(`${event}: ${error?.name}: ${error?.message}`));

let entered = 0;
let ended = 0;
let released = false;
let release;
const held = new Promise((resolve) => {
  release = resolve;
});
async function hold() {
  if (released) return { value: 'free' };
  entered += 1;
  await held;
  ended += 1;
  return { value: 'held' };
}

class Hold {
  constructor(value) {
    this.value = value;
  }
}
class HoldHandler {
  handle() {
    return hold();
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
}
class HoldSpot {
  async onCreate() {
    return { accepted: true };
  }
}
class HoldSpotHandler extends HoldHandler {}
class HoldActorHandler extends HoldHandler {}
for (const type of [HoldHandler, HoldPublishHandler, HoldActorFactory, HoldEntrySpot, HoldSpot])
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

function server(store, port) {
  if (kind === 'routeChannel')
    return routeHost({
      bind: `tcp://127.0.0.1:${port}`,
      routingId: 'drep3-route-server',
      requestHandlers: [{ packetName: 'Hold', handler: new HoldHandler() }]
    });
  const builder = nestjs.zlinkFramework();
  const providers = [];
  const endpoint = `tcp://127.0.0.1:${port}`;
  if (kind === 'clientServer') {
    builder
      .addClientServerChannel(CHANNEL)
      .server()
      .listen(port)
      .addRequestHandler('Hold', HoldHandler);
    return app(builder, [HoldHandler]);
  }
  builder.addLocationStore(store);
  if (kind === 'fanoutAutomatic' || kind === 'fanoutManual') {
    builder
      .addFanoutChannel(CHANNEL)
      .enablePublisher(endpoint)
      .setRoutingIdPrefix('drep3-publisher')
      .enableSubscriber(...(kind === 'fanoutManual' ? [endpoint] : []))
      .addPublishHandler('Hold', HoldPublishHandler);
    return app(builder, [HoldPublishHandler]);
  }
  builder.configureLocations().pollingIntervalMs(20);
  const mesh = builder.addRouteMesh(MESH).listen(endpoint).setRoutingIdPrefix('drep3-server');
  if (kind === 'meshNode') {
    mesh.addRequestHandler('Hold', HoldHandler);
    providers.push(HoldHandler);
  } else if (kind === 'meshChannel') {
    mesh.channel(CHANNEL).server().addRequestHandler('Hold', HoldHandler);
    providers.push(HoldHandler);
  } else if (kind.startsWith('spot')) {
    mesh.objects().server().addSpotFactory(TYPE, HoldSpot, (factory) => factory.disableRelocation());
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

function caller(store, port) {
  if (kind === 'routeChannel')
    return routeHost({ manualConnections: [`tcp://127.0.0.1:${port}`], routingId: 'drep3-route-caller' });
  const builder = nestjs.zlinkFramework();
  if (kind === 'clientServer') {
    builder.addClientServerChannel(CHANNEL).client().connect(`tcp://127.0.0.1:${port}`);
    return app(builder, []);
  }
  builder.addLocationStore(store);
  builder.configureLocations().pollingIntervalMs(20);
  const mesh = builder.addRouteMesh(MESH).listen('tcp://127.0.0.1:0').setRoutingIdPrefix('drep3-caller');
  if (kind === 'meshChannel') mesh.channel(CHANNEL).client();
  else if (kind !== 'meshNode') mesh.objects().client();
  return app(builder, []);
}

function send(from) {
  const message = new Hold('hold');
  switch (kind) {
    case 'clientServer':
      return from.get(nestjs.ZLINK_CHANNEL_CLIENT).requestToChannel(CHANNEL, message).submit();
    case 'meshChannel':
      return from.get(nestjs.ZLINK_CHANNEL_CLIENT).requestToChannel(CHANNEL, message).submit();
    case 'routeChannel':
      return from
        .get(nestjs.ZLINK_ROUTE_CLIENT)
        .requestToNode(CHANNEL, 'drep3-route-server', message)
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
      return from.get(nestjs.ZLINK_FANOUT_CLIENT).publish(CHANNEL, 'hold', message).submit();
    case 'spotLocal':
    case 'spotRemote':
      return from
        .get(nestjs.ZLINK_SPOT_OUTBOUND)
        .requestToSpot('held-spot', message)
        .submit();
    default:
      return from.get(nestjs.ZLINK_ACTOR_CLIENT).requestToActor('held-actor', message).submit();
  }
}

async function freePort() {
  const listener = net.createServer();
  await new Promise((resolve) => listener.listen(0, '127.0.0.1', resolve));
  const { port } = listener.address();
  await new Promise((resolve) => listener.close(resolve));
  return port;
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

async function restart(port) {
  const started = await within(
    server(new ZLinkInMemoryProviderLocationStore(), port),
    5_000
  );
  return started.done ? (started.error ?? 'started') : 'pending';
}

async function main() {
  const port = await freePort();
  const store = new ZLinkInMemoryProviderLocationStore();
  const serverApp = await server(store, port);
  const callerApp = remote ? await caller(store, port) : undefined;
  const from = callerApp ?? serverApp;
  if (kind.startsWith('spot'))
    await serverApp.get(nestjs.ZLINK_SPOT_MANAGER).getOrCreate('held-spot', TYPE).inMesh(MESH).submit();
  if (kind.startsWith('actor'))
    await serverApp.get(nestjs.ZLINK_ACTOR_MANAGER).getOrCreate('held-actor', TYPE).inMesh(MESH).submit();
  const setup = performance.now();
  let lastError;
  while (entered === 0) {
    if (performance.now() - setup > SETUP_MS) throw new Error(`setup: no handler ran. ${lastError}`);
    try {
      Promise.resolve(send(from)).catch((error) => {
        lastError = `${error?.kind ?? error?.name}: ${error?.message}`;
      });
    } catch (error) {
      lastError = `${error?.name}: ${error?.message}`;
    }
    for (let turn = 0; turn < 50 && entered === 0; turn += 1) await delay(10);
  }

  const runtime = serverApp.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const shutdown = Promise.resolve(runtime.shutdown({ deadlineMs: DEADLINE_MS }));
  const first = await within(shutdown, DEADLINE_MS + AFTER_DEADLINE_MS);
  facts.returned = first.done;
  facts.ms = first.ms;
  facts.result = first.value ?? first.error;
  facts.state = runtime.status.state;
  facts.terminationResult = runtime.status.terminationResult;
  facts.entered = entered;
  facts.endedBefore = ended;
  facts.addressBefore = await restart(port);
  if (facts.addressBefore !== 'started') {
    released = true;
    release();
    const second = await within(shutdown, 10_000);
    facts.afterHandler = { returned: second.done, ms: second.ms, result: second.value ?? second.error };
    facts.addressAfter = await restart(port);
  } else {
    released = true;
    release();
  }
  await delay(300);
  facts.ended = ended;
}

main()
  .catch((error) => {
    facts.setupError = `${error?.name}: ${error?.message}`;
  })
  .finally(() => {
    process.stdout.write(`@@FACT ${JSON.stringify(facts)}\n`, () => process.exit(0));
  });
