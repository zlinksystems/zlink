const assert = require('node:assert/strict');
const test = require('node:test');

const framework = require('../../packages/framework/dist/internal');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

// Each RouteMesh binds an OS-assigned port; peers connect to the endpoint it
// bound, read from its node status after start.
const ANY_LOOPBACK_PORT = 'tcp://127.0.0.1:*';

test.afterEach(async () => {
  await new Promise((resolve) => setTimeout(resolve, 0));
});

test('wildcard RouteMesh advertisement admits a loopback RID-fenced peer for node-direct and channel calls', async (t) => {
  const hostClock = fixedRidHostClock(t);
  const target = createTargetRuntime('tcp://0.0.0.0:*', { channelServer: true });
  let caller;

  try {
    await target.runtime.start();
    await finishFixedRidHostStartup(
      target.runtime,
      hostClock,
      framework.ZLinkFrameworkRuntimeState.Preparing
    );
    // A wildcard bind advertises the same-family loopback address.
    const remoteConnectEndpoint = boundEndpoint(target.runtime);
    assert.match(remoteConnectEndpoint, /^tcp:\/\/127\.0\.0\.1:\d+$/);
    caller = createCallerRuntime(ANY_LOOPBACK_PORT, builder => {
      builder.peerConnections().connect('node-b', remoteConnectEndpoint);
      builder.channel('mesh').client();
    });
    await caller.runtime.start();
    await finishFixedRidHostStartup(
      caller.runtime,
      hostClock,
      framework.ZLinkFrameworkRuntimeState.Preparing
    );
    await waitForRouteMeshPeerReady(caller.runtime, 'mesh', 'node-b');

    assert.deepEqual(
      await caller.client
        .requestToNode('mesh', 'node-b', typedPacket('RoutePing', { value: 'ping' }))
        .timeout(1000)
        .submit(),
      { value: 'pong' }
    );
    assert.deepEqual(
      await caller.client
        .requestToChannel('mesh', typedPacket('RoutePing', { value: 'ping' }))
        .timeout(1000)
        .submit(),
      { value: 'pong' }
    );
  } finally {
    await caller?.runtime.stop();
    await target.runtime.stop();
  }
});

test('endpoint-only admitted RouteMesh peer is a node-direct target after handshake RID resolution', async (t) => {
  const hostClock = fixedRidHostClock(t);
  const target = createTargetRuntime(ANY_LOOPBACK_PORT);
  let caller;

  try {
    await target.runtime.start();
    await finishFixedRidHostStartup(
      target.runtime,
      hostClock,
      framework.ZLinkFrameworkRuntimeState.Preparing
    );
    const remoteEndpoint = boundEndpoint(target.runtime);
    caller = createCallerRuntime(ANY_LOOPBACK_PORT, builder => {
      builder.peerConnections().connect(remoteEndpoint);
    });
    await caller.runtime.start();
    await finishFixedRidHostStartup(
      caller.runtime,
      hostClock,
      framework.ZLinkFrameworkRuntimeState.Preparing
    );
    await waitForRouteMeshPeerReady(caller.runtime, 'mesh', 'node-b');

    assert.deepEqual(
      await caller.client
        .requestToNode('mesh', 'node-b', typedPacket('RoutePing', { value: 'ping' }))
        .timeout(1000)
        .submit(),
      { value: 'pong' }
    );
  } finally {
    await caller?.runtime.stop();
    await target.runtime.stop();
  }
});

test('listener status reads the bound record during stop and clears it after teardown', async (t) => {
  const hostClock = fixedRidHostClock(t);
  const listeners = [
    ['routeMesh', 'status-mesh'],
    ['clientServer', 'status-work'],
    ['fanout', 'status-events'],
    ['stream', 'status-stream']
  ];
  for (let round = 0; round < 10; round += 1) {
    const runtime = createAllListenerRuntime(round);
    await runtime.start();
    await finishFixedRidHostStartup(
      runtime,
      hostClock,
      framework.ZLinkFrameworkRuntimeState.Preparing
    );
    for (const [kind, name] of listeners) {
      runtime.getListenerStatus(kind, name);
    }

    const unexpected = [];
    let querying = true;
    const query = (async () => {
      while (querying) {
        for (const [kind, name] of listeners) {
          try {
            runtime.getListenerStatus(kind, name);
          } catch (error) {
            if (!(error instanceof framework.ZLinkConfigurationException)) unexpected.push(error);
          }
        }
        await new Promise((resolve) => setImmediate(resolve));
      }
    })();
    try {
      await runtime.shutdown();
    } finally {
      querying = false;
      await query;
    }

    assert.deepEqual(unexpected, []);
    for (const [kind, name] of listeners) {
      assert.throws(
        () => runtime.getListenerStatus(kind, name),
        framework.ZLinkConfigurationException
      );
    }
  }
});

function createAllListenerRuntime(round) {
  class PingHandler {
    async handle() {
      return { value: 'pong' };
    }
  }
  class StatusSession {}
  const options = framework.createFrameworkOptions((builder) => {
    builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
    builder
      .addRouteMesh('status-mesh')
      .listen('tcp://127.0.0.1:0')
      .routingId(`status-node-${round}`);
    builder.addClientServerChannel('status-work').server().listen(0).addRequestHandler(PingHandler);
    builder.addFanoutChannel('status-events').enablePublisher();
    builder.addStreamNode('status-stream').bind().registerSession(StatusSession);
  });
  return new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration(options),
    providerResolver: { resolve: (type) => new type() }
  });
}

function createTargetRuntime(bind, options = {}) {
  class RoutePingHandler {
    async handle() {
      return { value: 'pong' };
    }
  }
  const node = {
    router: {
      routingId: 'node-b',
      bind,
      advertiseHost: options.advertiseHost
    },
    routeRequestHandlers: [{ packetName: 'RoutePing', handlerType: RoutePingHandler }]
  };
  if (options.channelServer) {
    node.meshChannels = {
      mesh: {
        server: true,
        requestHandlers: [{ packetName: 'RoutePing', handlerType: RoutePingHandler }]
      }
    };
  }
  const registration = framework.createFrameworkRegistration({
    locations: { options: { ownerLeaseFencingMarginMs: 1_100 } },
    spotNodes: { mesh: node }
  });
  return {
    runtime: new framework.ZLinkFrameworkRuntimeHost({
      registration,
      providerResolver: { resolve: (type) => new type() }
    })
  };
}

function createCallerRuntime(bind, configure) {
  const options = framework.createFrameworkOptions((builder) => {
    builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
    const mesh = builder.addRouteMesh('mesh').listen(bind).routingId('node-a');
    configure(mesh);
  });
  const registration = framework.createFrameworkRegistration(options);
  const runtime = new framework.ZLinkFrameworkRuntimeHost({ registration });
  return {
    runtime,
    client: new framework.DefaultZLinkRouteClient(
      registration,
      runtime.routeTransport,
      runtime.spotRouterChannelIdForMesh
    )
  };
}

function typedPacket(packetName, value) {
  const PacketType = { [packetName]: class {} }[packetName];
  return Object.assign(new PacketType(), value);
}

/** The endpoint a started runtime's RouteMesh node bound and advertises. */
function boundEndpoint(runtime) {
  return runtime.requireMeshNode(undefined).status().localEndpoint;
}

async function waitForRouteMeshPeerReady(runtime, meshName, peerRid) {
  await waitUntil(() => {
    const status = runtime.routeMeshRuntime.snapshot(meshName);
    return status.peers.some(
      (peer) => String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
    );
  });
}

async function waitUntil(predicate) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail('Condition did not become true before the deadline.');
}
