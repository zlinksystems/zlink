const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('@zlink-systems/framework');
const nestjs = require('@zlink-systems/nestjs');
const { ZLinkRedisLocationStore } = require('@zlink-systems/framework-locations-redis');

const role = requireText(process.env.ZLINK_TEST_ROLE, 'ZLINK_TEST_ROLE');
const meshName = requireText(process.env.ZLINK_TEST_MESH, 'ZLINK_TEST_MESH');
const endpoint = requireText(process.env.ZLINK_TEST_ENDPOINT, 'ZLINK_TEST_ENDPOINT');
const { testRedisUrl: redisUrl } = require('../helpers/test-redis');
const { fixedRidHostClock } = require('../../helpers/fixed-rid-host-clock');
const keyPrefix = requireText(process.env.ZLINK_TEST_REDIS_PREFIX, 'ZLINK_TEST_REDIS_PREFIX');
const routingId = requireText(process.env.ZLINK_TEST_ROUTING_ID, 'ZLINK_TEST_ROUTING_ID');
const targetRoutingId = requireText(
  process.env.ZLINK_TEST_TARGET_ROUTING_ID,
  'ZLINK_TEST_TARGET_ROUTING_ID'
);

class RemoteRoomSpot {
  constructor(context) {
    this.context = context;
  }

  configure() {}

  async onInitialize() {}

  async onClosing() {
    closeExecutions++;
    if (process.env.ZLINK_TEST_PAUSE_FIRST_CLOSE === '1' && closeExecutions === 1) {
      send({ type: 'close-entered', executions: closeExecutions });
      await new Promise((resolve) => {
        releaseFirstClose = resolve;
      });
    }
  }
}

let app;
let store;
let spotManager;
let locationQuery;
let routeMeshRuntime;
let currentSpot;
let stopping = false;
let closeExecutions = 0;
let releaseFirstClose;

void start().catch((error) => {
  send({
    type: 'fatal',
    message: error?.stack ?? String(error)
  });
  process.exitCode = 1;
});

async function start() {
  const hostClock = fixedRidHostClock();
  store = new ZLinkRedisLocationStore({
    url: redisUrl,
    keyPrefix
  });
  const builder = nestjs.zlinkFramework().addLocationStore(store);
  builder
    .configureLocations()
    .pollingIntervalMs(20)
    .ownerLeaseRenewIntervalMs(100)
    .ownerLeaseTtlMs(5_000)
    .ownerLeaseFencingMarginMs(500)
    .ownerLeaseRenewTimeoutMs(500);
  const mesh = builder.addRouteMesh(meshName).listen(endpoint).routingId(routingId);
  if (role === 'target') {
    mesh
      .objects()
      .server()
      .addSpotFactory('RemoteRoom', RemoteRoomSpot, (factory) => factory.disableRelocation());
  } else if (role === 'source') {
    mesh.objects().client();
    const targetEndpoint = process.env.ZLINK_TEST_TARGET_ENDPOINT;
    if (typeof targetEndpoint === 'string' && targetEndpoint.length > 0) {
      mesh.peerConnections().connect(targetRoutingId, targetEndpoint);
    }
  } else {
    throw new Error(`Unsupported ZLINK_TEST_ROLE '${role}'.`);
  }

  class FixtureModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())]
  })(FixtureModule);
  app = await NestFactory.createApplicationContext(FixtureModule, {
    logger: false,
    abortOnError: false
  });
  hostClock.passRidRelease(500);
  spotManager = app.get(nestjs.ZLINK_SPOT_MANAGER, { strict: false });
  if (spotManager === undefined || spotManager === null) {
    throw new Error('ZLINK_SPOT_MANAGER was not registered.');
  }
  locationQuery = app.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY, { strict: false });
  routeMeshRuntime = app.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME, { strict: false });
  // The published descriptor carries the endpoint this node bound.
  const descriptor = await waitForPublishedNode();
  process.on('message', onMessage);
  process.once('disconnect', () => void stop(0));
  process.once('SIGTERM', () => void stop(0));
  process.once('SIGINT', () => void stop(0));
  send({
    type: 'ready',
    role,
    pid: process.pid,
    endpoint: descriptor.endpoint
  });
}

async function waitForPublishedNode() {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const page = await locationQuery.listMeshNodeDescriptors(meshName);
    const descriptor = page.items.find(
      (candidate) => String(candidate.rid) === routingId && candidate.state === 1
    );
    if (descriptor !== undefined) {
      return descriptor;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`MeshNode '${routingId}' was not published as Serving.`);
}

async function waitForRouteReady() {
  const signal = AbortSignal.timeout(10_000);
  let lastStatus;
  for await (const observed of routeMeshRuntime.observe(meshName, 64, signal)) {
    lastStatus = observed.status;
    // Local readiness can precede discovery of the target. Creation requires
    // that target's service handshake, not only the source's local readiness.
    if (
      lastStatus.isReady &&
      lastStatus.peers.some(
        (peer) =>
          String(peer.nodeRid) === targetRoutingId && peer.state === framework.ZLinkPeerState.Ready
      )
    )
      return;
  }
  throw new Error(
    `RouteMesh '${meshName}' target '${targetRoutingId}' did not become ready: ${JSON.stringify({ isReady: lastStatus?.isReady, peers: lastStatus?.peers })}`,
    { cause: signal.reason }
  );
}

async function onMessage(message) {
  if (message?.type === 'stop') {
    await stop(0);
    return;
  }
  if (typeof message?.id !== 'number') return;
  if (role === 'target') {
    if (message.action === 'releaseFirstClose') {
      const release = releaseFirstClose;
      releaseFirstClose = undefined;
      release?.();
      send({ type: 'result', id: message.id, value: true });
    } else if (message.action === 'closeExecutions') {
      send({ type: 'result', id: message.id, value: closeExecutions });
    }
    return;
  }
  if (role !== 'source') return;
  try {
    const value = await execute(message.action);
    send({ type: 'result', id: message.id, value });
  } catch (error) {
    send({
      type: 'error',
      id: message.id,
      message: JSON.stringify({
        stack: error?.stack ?? String(error),
        kind: error?.kind,
        retryable: error?.retryable,
        cause: error?.cause?.stack ?? error?.cause
      })
    });
  }
}

async function execute(action) {
  switch (action) {
    case 'waitRouteReady':
      await waitForRouteReady();
      return true;
    case 'create': {
      const result = await spotManager
        .create('RemoteRoom')
        .inMesh(meshName)
        .request({ sourcePid: process.pid })
        .timeout(5_000)
        .submit();
      currentSpot = result.spot;
      return normalizeResult(result);
    }
    case 'getOrCreate': {
      const result = await spotManager
        .getOrCreate(currentSpot.spotId, 'RemoteRoom')
        .inMesh(meshName)
        .timeout(5_000)
        .submit();
      return normalizeResult(result);
    }
    case 'find':
      return normalizeSpot(await spotManager.find(currentSpot.spotId));
    case 'close':
      return await spotManager.close(currentSpot);
    case 'findAfterClose':
      return normalizeSpot(await spotManager.find(currentSpot.spotId));
    default:
      throw new Error(`Unsupported action '${action}'.`);
  }
}

function normalizeResult(result) {
  return {
    state: result.state,
    spot: normalizeSpot(result.spot)
  };
}

function normalizeSpot(spot) {
  if (spot === undefined) return null;
  return {
    spotId: String(spot.spotId),
    objectGeneration: String(spot.objectGeneration),
    meshName: spot.meshName,
    nodeRid: String(spot.nodeRid)
  };
}

async function stop(exitCode) {
  if (stopping) return;
  stopping = true;
  try {
    await app?.close();
  } finally {
    await store?.dispose();
    process.exit(exitCode);
  }
}

function send(message) {
  if (typeof process.send === 'function' && process.connected) {
    process.send(message);
  }
}

function requireText(value, name) {
  if (typeof value !== 'string' || value.length === 0) {
    throw new Error(`${name} is required.`);
  }
  return value;
}
