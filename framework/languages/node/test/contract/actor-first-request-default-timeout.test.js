const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');
const { ZLinkPeerState } = require('../../packages/framework/dist');
const { createFrameworkRegistration } = require('../../packages/framework/dist/internal');
const {
  DEFAULT_REQUEST_TIMEOUT_MS
} = require('../../packages/framework/dist/contracts/Configuration/Registration');
const deferred = require('./helpers/deferred.cjs');

const mesh = 'first-request';
const actorId = 'first-player';

class Ask {
  constructor(value) {
    this.value = value;
  }
}

class Player {
  constructor(context) {
    this.context = context;
  }
}

class Entry {
  constructor(context) {
    this.context = context;
  }
  configure() {}
}

class PlayerFactory {
  async create(context) {
    return new Player(context);
  }
}

class AskHandler {
  handle(_spot, _actor, _context, request) {
    return { value: request.value + 1 };
  }
}
nest.zlinkEntrySpotActorRequestHandler({
  entrySpot: () => Entry,
  actor: () => Player,
  packetName: 'Ask'
})(AskHandler);

async function start(t, store, role) {
  const builder = nest.zlinkFramework().addLocationStore(store);
  builder.configureLocations().pollingIntervalMs(20);
  const node = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').setRoutingIdPrefix(role);
  if (role === 'owner') {
    node
      .objects()
      .server()
      .addEntrySpot(Entry, 'player')
      .addActorFactory('player', PlayerFactory, (factory) => factory.disableRelocation());
  } else {
    node.objects().client();
  }
  class AppModule {}
  Module({
    imports: [nest.ZLinkModule.forRoot(builder.build())],
    providers: role === 'owner' ? [PlayerFactory, AskHandler] : []
  })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  t.after(() => app.close());
  return app;
}

test('registration alone supplies the default request timeout', () => {
  assert.equal(createFrameworkRegistration().requestTimeoutMs, DEFAULT_REQUEST_TIMEOUT_MS);
  assert.equal(createFrameworkRegistration({ requestTimeoutMs: 1234 }).requestTimeoutMs, 1234);
});

test('first Actor request without a timeout waits for the peer route and gets its reply', async (t) => {
  const store = createEmptyInMemoryLocationStoreForTesting();
  await start(t, store, 'owner');
  const caller = await start(t, store, 'caller');
  for await (const { status } of caller.get(nest.ZLINK_ROUTE_MESH_RUNTIME).observe(mesh, 64)) {
    if (status.peers.some(({ state }) => state === ZLinkPeerState.Ready)) break;
  }
  const created = await caller
    .get(nest.ZLINK_ACTOR_MANAGER)
    .create(actorId, 'player')
    .inMesh(mesh)
    .submit();

  // Withhold readiness from the request until it is observed waiting for the route.
  const raw = caller.get(nest.ZLINK_FRAMEWORK_RUNTIME).spotNodeRuntime.meshNode(mesh).runtime;
  const waiting = deferred();
  let ready = false;
  const isPeerRouteReady = raw.isPeerRouteReady.bind(raw);
  const observePeerRoute = raw.observePeerRoute.bind(raw);
  const observePeerRouteChanged = raw.observePeerRouteChanged.bind(raw);
  t.mock.method(raw, 'isPeerRouteReady', (...args) => ready && isPeerRouteReady(...args));
  t.mock.method(raw, 'observePeerRoute', (...args) => ({
    ...observePeerRoute(...args),
    ...(ready ? {} : { ready: false })
  }));
  t.mock.method(raw, 'observePeerRouteChanged', (listener) => {
    const unobserve = observePeerRouteChanged(listener);
    waiting.resolve();
    return unobserve;
  });
  const requestService = t.mock.method(raw, 'requestService');

  const reply = caller.get(nest.ZLINK_ACTOR_CLIENT).requestToActor(actorId, new Ask(1)).submit();
  const settled = Promise.allSettled([reply]);
  await Promise.race([waiting.promise, reply]);
  assert.equal(requestService.mock.callCount(), 0);
  ready = true;
  raw.notifyPeerRouteChanged(String(created.actor.nodeRid));

  const [result] = await settled;
  assert.deepEqual(result, { status: 'fulfilled', value: { value: 2 } });
  assert.equal(requestService.mock.callCount(), 1);
  const remainingMs = requestService.mock.calls[0].arguments[2];
  assert.ok(remainingMs > 0 && remainingMs <= DEFAULT_REQUEST_TIMEOUT_MS, `${remainingMs}`);
});
