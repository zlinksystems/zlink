const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const net = require('node:net');
const { spawn } = require('node:child_process');
const { stopChildGracefully } = require('../test/support/bounded-cleanup');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const telemetry = require('../test/contract/helpers/telemetry-log-capture');

const zlink = require('@zlink-systems/zlink');
const framework = require('../packages/framework/dist');
const nestjs = require('../packages/nestjs/dist');
const { ZLinkEtcdLocationStore } = require('../packages/framework-locations-etcd/dist');
const { prepareEtcdNamespace, testEtcdEndpoint } = require('../test/contract/helpers/etcd-fixture');
const repoRoot = path.resolve(__dirname, '../../../..');
const dotnetTestHostProject = path.join(
  repoRoot,
  'framework/languages/dotnet/cross-language/Zlink.Framework.TestHost/Zlink.Framework.TestHost.csproj'
);
const dotnetRedisTestsProject = path.join(
  repoRoot,
  'framework/languages/dotnet/tests/Zlink.Framework.Locations.Redis.Tests/Zlink.Framework.Locations.Redis.Tests.csproj'
);

async function main() {
  console.log(await crossLanguageManifest());
  /* ZLINK_NODE_CROSS_STAGE=<substring> runs only the stages whose label
   * contains the substring (for stage-scoped debugging and CI sharding). */
  const stageFilter = process.env.ZLINK_NODE_CROSS_STAGE ?? '';
  const stages = [
    ['Node client -> dotnet channel server', nodeClientToDotnetChannelServer],
    ['Node publisher -> dotnet fanout subscriber', nodePublisherToDotnetFanoutSubscriber],
    ['dotnet publisher -> Node fanout subscriber', dotnetPublisherToNodeFanoutSubscriber],
    ['dotnet client -> Node channel server', dotnetClientToNodeChannelServer],
    ['Node route client -> dotnet route server', nodeRouteClientToDotnetRouteServer],
    ['dotnet route client -> Node route server', dotnetRouteClientToNodeRouteServer],
    ['Node spot-route client -> dotnet spot-route host', nodeSpotRouteClientToDotnetHost],
    ['dotnet spot-route client -> Node spot-route host', dotnetSpotRouteClientToNodeHost],
    ['Browser TypeScript connector -> dotnet stream server', nodeConnectorToDotnetStreamServer],
    ['dotnet connector -> Node stream server', dotnetConnectorToNodeStreamServer],
    [
      'dotnet stream drain -> Browser TypeScript connector',
      nodeConnectorObservesDotnetSessionClosing
    ],
    ['Node stream drain -> dotnet connector', dotnetConnectorObservesNodeSessionClosing],
    ['Node/dotnet location rows', nodeDotnetLocationRows]
  ];
  const results = [];
  await runInTempDir(async (tempDir) => {
    for (const [label, stage] of stages) {
      if (stageFilter && !label.includes(stageFilter)) continue;
      console.log(`[cross-stage] start ${label}`);
      const outcome = await runStage(label, () => stage(tempDir));
      console.log(`[cross-stage] pass ${label}`);
      results.push(...(Array.isArray(outcome) ? outcome : [outcome]));
    }
  });

  for (const result of results) {
    console.log(`ok - ${result}`);
  }
}

async function crossLanguageManifest() {
  const nodeFrameworkPackage = JSON.parse(
    await fs.readFile(path.join(__dirname, '../packages/framework/package.json'), 'utf8')
  );
  const nodeBindingPackage = JSON.parse(
    await fs.readFile(
      path.join(__dirname, '../node_modules/@zlink-systems/zlink/package.json'),
      'utf8'
    )
  );
  const dotnetBuildProps = await fs.readFile(
    path.join(repoRoot, 'framework/languages/dotnet/Directory.Build.props'),
    'utf8'
  );
  const dotnetVersion =
    dotnetBuildProps.match(/<VersionPrefix>([^<]+)<\/VersionPrefix>/)?.[1] ?? 'source-tree';
  return [
    'cross-manifest',
    `node-framework=${nodeFrameworkPackage.version}`,
    `node-binding=${nodeBindingPackage.version}`,
    `dotnet-framework=${dotnetVersion}`,
    'topology=direct-channel,fanout,route-mesh,spot-route,stream,location-store',
    'payload=TestHostProfileRequest,TestHostPublishedEvent,TestHostRouteRequest,TestHostSpotRouteRequest,RawPing',
    'codec=typed-json,stream-json,opaque-store-golden',
    'store-key=per-run-zlink:cross:node:<pid>:<timestamp>'
  ].join(' ');
}

async function createBrowserConnectorDriver() {
  const module = await import('../scripts/browser-e2e/connector-driver.mjs');
  return await module.createBrowserConnectorDriver();
}

async function nodeDotnetLocationRows(tempDir) {
  const configuredEndpoint = testEtcdEndpoint();
  const etcd = configuredEndpoint ? { endpoint: configuredEndpoint } : await startEtcdContainer();
  try {
    const namespace = `zlink-cross-node-${process.pid}-${Date.now()}`;
    const namespaceHandle = await prepareEtcdNamespace(etcd.endpoint, namespace, {
      tickClock: true
    });
    try {
      const redisEndpoint = process.env.ZLINK_REDIS_TEST_ENDPOINT;
      const redis = redisEndpoint ? { endpoint: redisEndpoint } : await startRedisContainer();
      try {
        const prefix = `zlink:cross:node:${process.pid}:${Date.now()}`;
        await nodeOpaqueStoreRoundTrip(etcd.endpoint, namespace);
        await runDotnetRedisProviderTest(
          'FullyQualifiedName~RedisProviderSmokeTests.Dotnet_Opaque_Store_Round_Trip',
          redis.endpoint,
          prefix,
          tempDir
        );
        return [
          'Node etcd opaque Location Store round trip',
          'dotnet Redis opaque Location Store round trip'
        ];
      } finally {
        await redis.stop?.();
      }
    } finally {
      await namespaceHandle.dispose();
    }
  } finally {
    await etcd.stop?.();
  }
}

async function nodeOpaqueStoreRoundTrip(etcdEndpoint, namespace) {
  const store = new ZLinkEtcdLocationStore({
    endpoints: [etcdEndpoint],
    namespace
  });
  const alpha = opaqueStoreKey('golden/node/alpha');
  const beta = opaqueStoreKey('golden/node/beta');
  try {
    const result = await store.write({
      conditions: [
        { kind: 'missing', key: alpha },
        { kind: 'missing', key: beta }
      ],
      mutations: [
        { kind: 'put', key: alpha, bytes: Uint8Array.from([0, 1, 255]) },
        { kind: 'put', key: beta, bytes: Buffer.from('node-opaque-value') }
      ]
    });
    assert.equal(result.kind, 'applied');

    const alphaRead = await store.read(alpha);
    assert.equal(alphaRead.kind, 'found');
    assert.deepEqual([...alphaRead.value.bytes], [0, 1, 255]);
    const betaRead = await store.read(beta);
    assert.equal(betaRead.kind, 'found');
    assert.equal(Buffer.from(betaRead.value.bytes).toString(), 'node-opaque-value');

    const conflict = await store.write({
      conditions: [{ kind: 'missing', key: alpha }],
      mutations: [{ kind: 'put', key: alpha, bytes: Buffer.from('must-not-commit') }]
    });
    assert.equal(conflict.kind, 'conflict');
    assert.deepEqual([...(await store.read(alpha)).value.bytes], [0, 1, 255]);
  } finally {
    await store.dispose();
  }
}

function opaqueStoreKey(value) {
  return { value };
}

async function nodeClientToDotnetChannelServer(tempDir) {
  let endpoint;
  const eventFile = path.join(tempDir, 'node-client-dotnet-channel.events');
  const host = startDotnetHost(tempDir, 'node-client-dotnet-channel', [
    'channel-server',
    '--channel-name',
    'profiles',
    '--server-endpoint',
    'tcp://127.0.0.1:0',
    '--event-file',
    eventFile
  ]);
  class TestHostProfileRequest {
    constructor(value) {
      this.value = value;
    }
  }
  class TestHostProfileSend {
    constructor(value) {
      this.value = value;
    }
  }
  class ClientModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder.addClientServerChannel('profiles').client().connect(endpoint);
          return builder.build();
        }
      })
    ]
  })(ClientModule);
  let app;

  try {
    endpoint = (await host.ready).endpoint;
    app = await NestFactory.createApplicationContext(ClientModule, {
      logger: false,
      abortOnError: false
    });
    const clientServerRuntime = app.get(nestjs.ZLINK_CLIENT_SERVER_RUNTIME, { strict: false });
    try {
      await waitForCondition(
        () => clientServerRuntime.snapshot('profiles').isReady,
        7000,
        'Node ClientServer profiles channel readiness'
      );
    } catch (error) {
      error.message += `\nNode ClientServer snapshot:\n${JSON.stringify(
        clientServerRuntime.snapshot('profiles'),
        (_key, value) => (typeof value === 'bigint' ? value.toString() : value)
      )}\nDotnet host output:\n${host.output()}`;
      throw error;
    }
    const client = app.get(nestjs.ZLINK_CHANNEL_CLIENT, { strict: false });
    let reply;
    try {
      reply = await withTimeout(
        client
          .requestToChannel('profiles', new TestHostProfileRequest('node-to-dotnet'))
          .timeout(5000)
          .submit(),
        7000,
        'Node client -> dotnet channel server'
      );
    } catch (error) {
      error.message += `\nDotnet host output:\n${host.output()}`;
      throw error;
    }

    assert.deepEqual(reply, { value: 'node-to-dotnet' });
    await client.sendToChannel('profiles', new TestHostProfileSend('node-send-to-dotnet')).submit();
    await waitForFileText(
      eventFile,
      (text) => text.includes('channel-server-send|node-send-to-dotnet'),
      7000
    );
    return [
      'Node client -> dotnet channel server request/reply',
      'Node client -> dotnet channel server one-way send'
    ];
  } finally {
    await app?.close();
    await host.stop();
  }
}

async function nodePublisherToDotnetFanoutSubscriber(tempDir) {
  const eventFile = path.join(tempDir, 'node-publisher-dotnet-subscriber.events');
  class TestHostPublishedEvent {
    constructor(value) {
      this.value = value;
    }
  }
  class PublisherModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () =>
          nestjs.zlinkFramework().addFanoutChannel('profiles').enablePublisher(0).build()
      })
    ]
  })(PublisherModule);
  let app;

  try {
    app = await NestFactory.createApplicationContext(PublisherModule, {
      logger: false,
      abortOnError: false
    });
    const endpoint = app
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
      .getListenerStatus('fanout', 'profiles').endpoint;
    const publisher = app.get(nestjs.ZLINK_FANOUT_CLIENT, { strict: false });
    const host = startDotnetHost(tempDir, 'node-publisher-dotnet-subscriber', [
      'channel-subscriber',
      '--channel-name',
      'profiles',
      '--publisher-endpoint',
      endpoint,
      '--event-file',
      eventFile
    ]);
    try {
      await host.ready;
      await publishUntilFileText(
        () =>
          publisher
            .publish('profiles', new TestHostPublishedEvent('node-publish-to-dotnet'))
            .submit(),
        eventFile,
        (text) => text.includes('node-publish-to-dotnet'),
        7000
      );
    } finally {
      await host.stop();
    }
    return 'Node publisher -> dotnet fanout subscriber';
  } finally {
    await app?.close();
  }
}

async function dotnetPublisherToNodeFanoutSubscriber(tempDir) {
  let endpoint;
  const topic = 'profile.changed';
  const received = [];
  class TestHostPublishedEventHandler {
    async handle(event, context) {
      received.push(`${context.topic}:${event?.Value ?? event?.value}`);
    }
  }
  Injectable()(TestHostPublishedEventHandler);
  class SubscriberModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder
            .addFanoutChannel('profiles')
            .enableSubscriber(endpoint)
            .addPublishHandler('TestHostPublishedEvent', TestHostPublishedEventHandler);
          return builder.build();
        }
      })
    ],
    providers: [TestHostPublishedEventHandler]
  })(SubscriberModule);
  let app;
  let host;
  try {
    host = startDotnetHost(tempDir, 'dotnet-publisher-node-subscriber', [
      'channel-publisher',
      '--channel-name',
      'profiles',
      '--publisher-endpoint',
      'tcp://127.0.0.1:0',
      '--publish-topic',
      topic,
      '--publish-value',
      'dotnet-publish-to-node'
    ]);
    endpoint = (await host.ready).endpoint;
    app = await NestFactory.createApplicationContext(SubscriberModule, {
      logger: false,
      abortOnError: false
    });
    await waitForCondition(
      () => received.includes(`${topic}:dotnet-publish-to-node`),
      7000,
      `Node subscriber events were '${received.join(', ')}'`
    );
    return 'dotnet publisher -> Node fanout subscriber';
  } finally {
    await host?.stop();
    await app?.close();
  }
}

async function dotnetClientToNodeChannelServer(tempDir) {
  const eventFile = path.join(tempDir, 'dotnet-client-node-channel.events');
  class TestHostProfileRequestHandler {
    async handle(payload) {
      const value = payload?.value;
      return { value: `${value}|node` };
    }
  }
  Injectable()(TestHostProfileRequestHandler);
  class ServerModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder
            .addClientServerChannel('profiles')
            .server()
            .setBindHost('127.0.0.1')
            .listen(0)
            .addRequestHandler('TestHostProfileRequest', TestHostProfileRequestHandler);
          return builder.build();
        }
      })
    ],
    providers: [TestHostProfileRequestHandler]
  })(ServerModule);
  let app;

  try {
    app = await NestFactory.createApplicationContext(ServerModule, {
      logger: false,
      abortOnError: false
    });
    const endpoint = app
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
      .getListenerStatus('clientServer', 'profiles').endpoint;
    const host = startDotnetHost(tempDir, 'dotnet-client-node-channel', [
      'channel-client',
      '--channel-name',
      'profiles',
      '--server-endpoint',
      endpoint,
      '--event-file',
      eventFile,
      '--publish-value',
      'dotnet-to-node'
    ]);
    try {
      await host.ready;
      await waitForFileText(
        eventFile,
        (text) => text.includes('channel-client|dotnet-to-node|node'),
        7000
      );
    } finally {
      await host.stop();
    }
    return 'dotnet client -> Node channel server';
  } finally {
    await app?.close();
  }
}

async function nodeRouteClientToDotnetRouteServer(tempDir) {
  let endpoint;
  const eventFile = path.join(tempDir, 'node-route-dotnet-route.events');
  class TestHostRouteRequest {
    constructor(value) {
      this.value = value;
    }
  }
  class RouteClientModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          const mesh = builder
            .addRouteMesh('cross.route')
            .listen('inproc://cross-route-node-client')
            .routingId('node-route-client');
          mesh.channel('cross.route').server();
          mesh.peerConnections().connect(rid('dotnet-route'), endpoint);
          return builder.build();
        }
      })
    ]
  })(RouteClientModule);
  let app;
  let host;
  try {
    host = startDotnetHost(tempDir, 'node-route-dotnet-route', [
      'route-server',
      '--channel-name',
      'cross.route',
      '--server-endpoint',
      'tcp://127.0.0.1:0',
      '--event-file',
      eventFile
    ]);
    endpoint = (await host.ready).endpoint;
    app = await NestFactory.createApplicationContext(RouteClientModule, {
      logger: false,
      abortOnError: false
    });
    const routeMeshRuntime = app.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME, { strict: false });
    await waitForCondition(
      () => routeMeshRuntime.snapshot('cross.route').readyPeerCount > 0,
      7000,
      'Node RouteMesh cross.route peer readiness'
    );
    const client = app.get(nestjs.ZLINK_ROUTE_CLIENT, { strict: false });
    const reply = await client
      .requestToNode(
        'cross.route',
        'dotnet-route',
        new TestHostRouteRequest('node-route-to-dotnet')
      )
      .timeout(5000)
      .submit();
    assert.deepEqual(reply, { value: 'node-route-to-dotnet|dotnet' });
    await waitForFileText(
      eventFile,
      (text) => text.includes('route-server|node-route-to-dotnet|'),
      7000
    );
    return 'Node route client -> dotnet route server request/reply';
  } finally {
    await app?.close();
    await host?.stop();
  }
}

async function dotnetRouteClientToNodeRouteServer(tempDir) {
  const eventFile = path.join(tempDir, 'dotnet-route-node-route.events');
  class TestHostRouteRequestHandler {
    async handle(payload) {
      const value = payload?.value;
      return { value: `${value}|node` };
    }
  }
  Injectable()(TestHostRouteRequestHandler);
  class RouteServerModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder
            .addRouteMesh('cross.route')
            .listen('tcp://127.0.0.1:0')
            .routingId('node-route')
            .addRequestHandler('TestHostRouteRequest', TestHostRouteRequestHandler)
            .channel('cross.route')
            .server();
          return builder.build();
        }
      })
    ],
    providers: [TestHostRouteRequestHandler]
  })(RouteServerModule);
  let app;
  let host;
  try {
    app = await NestFactory.createApplicationContext(RouteServerModule, {
      logger: false,
      abortOnError: false
    });
    const endpoint = app
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
      .getListenerStatus('routeMesh', 'cross.route').endpoint;
    host = startDotnetHost(tempDir, 'dotnet-route-node-route', [
      'route-client',
      '--channel-name',
      'cross.route',
      '--server-endpoint',
      endpoint,
      '--event-file',
      eventFile,
      '--publish-value',
      'dotnet-route-to-node'
    ]);
    await host.ready;
    await waitForFileText(
      eventFile,
      (text) => text.includes('route-client|dotnet-route-to-node|node'),
      7000
    );
    return 'dotnet route client -> Node route server request/reply';
  } finally {
    await host?.stop();
    await app?.close();
  }
}

/*
 * Common cross-language spot route wire scenario, Node as the client:
 * (a) request/reply round trip over the shared JSON envelope,
 * (b) framework error (no handler registered) — the snake_case kind must
 *     survive the boundary and the zlink.origin=framework marker must be
 *     visible to the Node decoder,
 * (c) application handler failure — typed kind preserved, marker absent.
 */
async function nodeSpotRouteClientToDotnetHost(tempDir) {
  let endpoint;
  const eventFile = path.join(tempDir, 'node-spotroute-dotnet.events');
  class TestHostSpotRouteRequest {
    constructor(value) {
      this.value = value;
    }
  }
  class TestHostSpotRouteMissingRequest {
    constructor(value) {
      this.value = value;
    }
  }
  class TestHostSpotRouteFailRequest {
    constructor(value) {
      this.value = value;
    }
  }
  class SpotRouteClientModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          const mesh = builder
            .addRouteMesh('cross.spotroute')
            .listen('inproc://cross-spotroute-node-client')
            .routingId('node-spot-route-client');
          mesh.channel('cross.spotroute').server();
          mesh.peerConnections().connect(rid('dotnet-route'), endpoint);
          return builder.build();
        }
      })
    ]
  })(SpotRouteClientModule);
  let app;
  let host;
  try {
    host = startDotnetHost(tempDir, 'node-spotroute-dotnet', [
      'route-server',
      '--channel-name',
      'cross.spotroute',
      '--server-endpoint',
      'tcp://127.0.0.1:0',
      '--event-file',
      eventFile
    ]);
    endpoint = (await host.ready).endpoint;
    app = await NestFactory.createApplicationContext(SpotRouteClientModule, {
      logger: false,
      abortOnError: false
    });
    const routeMeshRuntime = app.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME, { strict: false });
    await waitForCondition(
      () => routeMeshRuntime.snapshot('cross.spotroute').readyPeerCount > 0,
      7000,
      'Node RouteMesh cross.spotroute peer readiness'
    );
    const client = app.get(nestjs.ZLINK_ROUTE_CLIENT, { strict: false });

    const reply = await client
      .requestToNode(
        'cross.spotroute',
        'dotnet-route',
        new TestHostSpotRouteRequest('node-spot-route')
      )
      .timeout(5000)
      .submit();
    assert.deepEqual(reply, { value: 'node-spot-route|dotnet' });

    const missing = await captureSpotRouteError(() =>
      client
        .requestToNode(
          'cross.spotroute',
          'dotnet-route',
          new TestHostSpotRouteMissingRequest('node-spot-route')
        )
        .timeout(5000)
        .submit()
    );
    assert.equal(missing.name, 'ZLinkFrameworkException');
    assert.equal(
      missing.kind,
      framework.ZLinkFrameworkErrorKind.NotFound,
      `missing-handler kind must cross as not_found; got kind=${missing.kind} message=${missing.message}`
    );
    assert.equal(
      missing.origin,
      'framework',
      'the zlink.origin=framework marker must be visible to the Node decoder'
    );

    const applicationError = await captureSpotRouteError(() =>
      client
        .requestToNode(
          'cross.spotroute',
          'dotnet-route',
          new TestHostSpotRouteFailRequest('node-spot-route')
        )
        .timeout(5000)
        .submit()
    );
    assert.equal(
      applicationError.kind,
      framework.ZLinkFrameworkErrorKind.Rejected,
      `application kind must cross as rejected; got kind=${applicationError.kind} message=${applicationError.message}`
    );
    assert.equal(
      applicationError.origin,
      'application',
      'an application handler failure must decode with application origin'
    );
    assert.match(applicationError.message, /application spot route failure/);
    return [
      'Node spot-route client -> dotnet host request/reply',
      'Node spot-route client -> dotnet host framework not_found with origin marker',
      'Node spot-route client -> dotnet host application rejected with application origin'
    ];
  } finally {
    await app?.close();
    await host?.stop();
  }
}

/*
 * Same scenario with .NET as the client; the TestHost records the observed
 * wire kind/origin in its event file. Note: a Node host does not attach the
 * zlink.origin=framework marker on the route-mesh handler-missing reply
 * (channel-dispatchers.ts writeError passes no metadata), so the .NET decoder
 * classifies (b) as application origin. Pinned here as the current wire
 * behavior; see the harness convergence report.
 */
async function dotnetSpotRouteClientToNodeHost(tempDir) {
  const eventFile = path.join(tempDir, 'dotnet-spotroute-node.events');
  class TestHostSpotRouteRequestHandler {
    async handle(payload) {
      return { value: `${payload?.value}|node` };
    }
  }
  Injectable()(TestHostSpotRouteRequestHandler);
  class TestHostSpotRouteFailRequestHandler {
    async handle() {
      throw new framework.ZLinkFrameworkException(
        framework.ZLinkFrameworkErrorKind.Rejected,
        'application spot route failure'
      );
    }
  }
  Injectable()(TestHostSpotRouteFailRequestHandler);
  class SpotRouteServerModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder
            .addRouteMesh('cross.spotroute')
            .listen('tcp://127.0.0.1:0')
            .routingId('node-spot-route')
            .addRequestHandler('TestHostSpotRouteRequest', TestHostSpotRouteRequestHandler)
            .addRequestHandler('TestHostSpotRouteFailRequest', TestHostSpotRouteFailRequestHandler)
            .channel('cross.spotroute')
            .server();
          return builder.build();
        }
      })
    ],
    providers: [TestHostSpotRouteRequestHandler, TestHostSpotRouteFailRequestHandler]
  })(SpotRouteServerModule);
  let app;
  let host;
  try {
    app = await NestFactory.createApplicationContext(SpotRouteServerModule, {
      logger: false,
      abortOnError: false
    });
    const endpoint = app
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
      .getListenerStatus('routeMesh', 'cross.spotroute').endpoint;
    host = startDotnetHost(tempDir, 'dotnet-spotroute-node', [
      'spot-route-client',
      '--channel-name',
      'cross.spotroute',
      '--server-endpoint',
      endpoint,
      '--peer-rid',
      'node-spot-route',
      '--event-file',
      eventFile,
      '--publish-value',
      'dotnet-spot-route'
    ]);
    await host.ready;
    await waitForFileText(
      eventFile,
      (text) => text.includes('spot-route-reply|dotnet-spot-route|node'),
      10000
    );
    await waitForFileText(
      eventFile,
      (text) => text.includes('spot-route-missing|kind=not_found|origin=application'),
      7000
    );
    await waitForFileText(
      eventFile,
      (text) => text.includes('spot-route-app-error|kind=rejected|origin=application'),
      7000
    );
    return [
      'dotnet spot-route client -> Node host request/reply',
      'dotnet spot-route client -> Node host framework not_found (Node emits no origin marker on route surface)',
      'dotnet spot-route client -> Node host application rejected without marker'
    ];
  } finally {
    await host?.stop();
    await app?.close();
  }
}

async function captureSpotRouteError(operation) {
  try {
    await operation();
  } catch (error) {
    return error;
  }
  throw new Error('expected the spot route request to fail');
}

async function nodeConnectorToDotnetStreamServer(tempDir) {
  const eventFile = path.join(tempDir, 'node-connector-dotnet-stream.events');
  const host = startDotnetHost(tempDir, 'node-connector-dotnet-stream', [
    'stream-raw',
    '--stream-endpoint',
    'ws://127.0.0.1:0',
    '--event-file',
    eventFile
  ]);
  let instance;

  try {
    instance = await createBrowserConnectorDriver();
    const endpoint = (await host.ready).endpoint;
    await instance.connect(endpoint);
    const reply = await withTimeout(
      instance.request('RawPing', 'ping', true),
      7000,
      'Browser TypeScript connector -> dotnet stream server'
    );
    assert.equal(reply, 'pong');

    await waitForFileText(eventFile, (text) => text.includes('raw|ping'), 5000);
    await assertFlowLog(`${eventFile}.flow`, 'RawPing', 'Browser TypeScript -> dotnet');
    return 'Browser TypeScript connector -> dotnet stream server flow-wire and JSON codec';
  } finally {
    try {
      await instance?.close();
    } finally {
      await host.stop();
    }
  }
}

async function dotnetConnectorToNodeStreamServer(tempDir) {
  const eventFile = path.join(tempDir, 'dotnet-connector-node-stream.events');
  const flowFile = path.join(tempDir, 'dotnet-connector-node-stream.flow');
  await telemetry.observed();
  telemetry.reset();
  const streamEvents = [];
  class NodeStreamSessionFactory {
    async create(sessionContext) {
      return {
        context: sessionContext,
        async onDispatch(_dispatch, payload) {
          const value = payload.decode();
          streamEvents.push(`dispatch:${value}`);
          assert.equal(value, 'dotnet-to-node');
          sessionContext.client.reply('node-pong').compress().submit();
          streamEvents.push('reply:sent');
        }
      };
    }
  }
  Injectable()(NodeStreamSessionFactory);
  class StreamServerModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder.configureDispatch().messageFlow('normal');
          builder
            .addStreamNode('cross-language-stream')
            .bind('tcp://127.0.0.1:0')
            .registerSession(NodeStreamSessionFactory);
          return builder.build();
        }
      })
    ],
    providers: [NodeStreamSessionFactory]
  })(StreamServerModule);
  let app;

  try {
    app = await NestFactory.createApplicationContext(StreamServerModule, {
      logger: false,
      abortOnError: false
    });
    const endpoint = app
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
      .getListenerStatus('stream', 'cross-language-stream').endpoint;
    const host = startDotnetHost(tempDir, 'dotnet-connector-node-stream', [
      'stream-client',
      '--stream-endpoint',
      endpoint,
      '--event-file',
      eventFile,
      '--publish-value',
      'dotnet-to-node'
    ]);
    try {
      await host.ready;
      await waitForFileText(
        eventFile,
        (text) => text.includes('stream-client|') && text.includes('node-pong'),
        7000
      );
      await telemetry.observed();
      await fs.writeFile(
        flowFile,
        telemetry.records
          .map(
            (record) =>
              `packet=${record.packetName ?? '<null>'} flow=${record.flowId ?? '<null>'} origin=${record.flowOrigin ?? '<null>'}\n`
          )
          .join('')
      );
      await assertFlowLog(flowFile, 'RawPing', 'dotnet -> Node');
    } catch (error) {
      if (streamEvents.length > 0) {
        error.message += `\nNode stream events: ${streamEvents.join(', ')}`;
      }
      throw error;
    } finally {
      try {
        await host.stop();
      } catch (error) {
        if (streamEvents.length > 0) {
          error.message += `\nNode stream events: ${streamEvents.join(', ')}`;
        }
        throw error;
      }
    }
    return 'dotnet connector -> Node stream server flow-wire and JSON codec';
  } finally {
    await app?.close();
  }
}

async function nodeConnectorObservesDotnetSessionClosing(tempDir) {
  const eventFile = path.join(tempDir, 'dotnet-drain-node-connector.events');
  const host = startDotnetHost(tempDir, 'dotnet-drain-node-connector', [
    'stream-raw',
    '--stream-endpoint',
    'ws://127.0.0.1:0',
    '--event-file',
    eventFile
  ]);
  const instance = await createBrowserConnectorDriver();
  try {
    const endpoint = (await host.ready).endpoint;
    await instance.connect(endpoint);
    const reply = await instance.request('RawPing', 'drain-probe');
    assert.equal(reply, 'pong');
    await waitForFileText(eventFile, (text) => text.includes('connected|'), 5000);
    await host.stop();
    await instance.waitForCloseReason('ServerDrain', 7000);
    return 'dotnet stream server drain -> Browser TypeScript connector session-closing';
  } finally {
    await instance.close();
    await host.stop();
  }
}

async function dotnetConnectorObservesNodeSessionClosing(tempDir) {
  const eventFile = path.join(tempDir, 'node-drain-dotnet-connector.events');
  class NodeStreamSessionFactory {
    async create(sessionContext) {
      return {
        context: sessionContext,
        async onDispatch(_dispatch, payload) {
          assert.equal(payload.decode(), 'node-drain-probe');
          sessionContext.client.reply('node-drain-pong').compress().submit();
        }
      };
    }
  }
  Injectable()(NodeStreamSessionFactory);
  class StreamServerModule {}
  Module({
    imports: [
      nestjs.ZLinkModule.forRootFactory({
        useFactory: () => {
          const builder = nestjs.zlinkFramework();
          builder
            .addStreamNode('cross-language-drain-stream')
            .bind('tcp://127.0.0.1:0')
            .registerSession(NodeStreamSessionFactory);
          return builder.build();
        }
      })
    ],
    providers: [NodeStreamSessionFactory]
  })(StreamServerModule);
  let app;
  let host;
  try {
    app = await NestFactory.createApplicationContext(StreamServerModule, {
      logger: false,
      abortOnError: false
    });
    const endpoint = app
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
      .getListenerStatus('stream', 'cross-language-drain-stream').endpoint;
    host = startDotnetHost(tempDir, 'node-drain-dotnet-connector', [
      'stream-client',
      '--stream-endpoint',
      endpoint,
      '--event-file',
      eventFile,
      '--publish-value',
      'node-drain-probe'
    ]);
    await host.ready;
    await waitForFileText(
      eventFile,
      (text) => text.includes('stream-client|') && text.includes('node-drain-pong'),
      7000
    );
    const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
    const shutdownResult = await runtime.shutdown({ deadlineMs: 5000 });
    assert.equal(shutdownResult.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
    await app.close();
    app = undefined;
    await waitForFileText(
      eventFile,
      (text) => text.includes('stream-disconnected|ServerDrain'),
      7000
    );
    return 'Node stream server drain -> dotnet connector session-closing';
  } finally {
    await host?.stop();
    await app?.close();
  }
}

function startDotnetHost(tempDir, name, args) {
  const readyFile = path.join(tempDir, `${name}.ready.json`);
  const stopFile = path.join(tempDir, `${name}.stop`);
  const child = spawn(
    'dotnet',
    [
      'run',
      '--project',
      dotnetTestHostProject,
      '--framework',
      'net8.0',
      ...(process.env.ZLINK_DOTNET_TESTHOST_NO_BUILD === '1' ? ['--no-build'] : []),
      '--',
      '--ready-file',
      readyFile,
      '--stop-file',
      stopFile,
      ...args
    ],
    {
      cwd: repoRoot,
      stdio: ['ignore', 'pipe', 'pipe']
    }
  );
  const output = [];
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => output.push(chunk));
  child.stderr.on('data', (chunk) => output.push(chunk));

  const exit = new Promise((resolve) => {
    child.on('exit', (code, signal) => resolve({ code, signal }));
  });

  return {
    ready: waitForReadyFile(readyFile, exit, output, 30000),
    output: () => output.join(''),
    async stop() {
      const result = await stopChildGracefully(
        child,
        () => fs.writeFile(stopFile, 'STOP'),
        10000,
        5000
      );
      if (result.timedOut) {
        throw new Error(`${name} did not exit after bounded termination`);
      }
      if (child.exitCode !== 0) {
        throw new Error(
          `${name} exited with ${child.exitCode ?? child.signalCode}\n${output.join('')}`
        );
      }
    }
  };
}

async function waitForReadyFile(readyFile, exit, output, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      return JSON.parse(await fs.readFile(readyFile, 'utf8'));
    } catch {
      const exited = await pollExit(exit);
      if (exited !== undefined) {
        throw new Error(
          `dotnet test host exited before ready: ${exited.code ?? exited.signal}\n${output.join('')}`
        );
      }
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }
  throw new Error(`dotnet test host did not become ready\n${output.join('')}`);
}

async function waitForFileText(filePath, predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  let lastText = '';
  while (Date.now() < deadline) {
    try {
      const text = await fs.readFile(filePath, 'utf8');
      lastText = text;
      if (predicate(text)) {
        return text;
      }
    } catch {}
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`expected event text did not appear in ${filePath}\nLast text:\n${lastText}`);
}

async function waitForCondition(predicate, timeoutMs, message) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(message);
}

async function assertFlowLog(filePath, packetName, direction) {
  const line = await waitForFileText(
    filePath,
    (text) => text.split(/\r?\n/).some((entry) => entry.includes(`packet=${packetName} `)),
    5000
  );
  const packetLine = line.split(/\r?\n/).find((entry) => entry.includes(`packet=${packetName} `));
  assert.match(
    packetLine,
    /flow=[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}/,
    `${direction} flow id must be UUIDv7.`
  );
  assert.match(
    packetLine,
    /origin=(application|inbound)/i,
    `${direction} flow origin must use the shared wire enum.`
  );
}

async function publishUntilFileText(publish, filePath, predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  let lastText = '';
  while (Date.now() < deadline) {
    await publish();
    try {
      lastText = await fs.readFile(filePath, 'utf8');
      if (predicate(lastText)) return lastText;
    } catch {}
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`expected event text did not appear in ${filePath}\nLast text:\n${lastText}`);
}

async function waitForMonitorEvent(monitor, eventType, timeoutMs, label) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const event = monitor.recv(zlink.RecvFlags.DontWait);
    if (event !== null && event.event === eventType) {
      return event;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`${label} monitor event timed out`);
}

async function runStage(label, operation) {
  try {
    return await operation();
  } catch (error) {
    console.error(`[cross-stage] fail ${label}: ${error.message}`);
    throw new Error(`${label} failed`, { cause: error });
  }
}

async function pollExit(exit) {
  const marker = Symbol('running');
  const result = await Promise.race([exit, Promise.resolve(marker)]);
  return result === marker ? undefined : result;
}

async function runInTempDir(callback) {
  const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'zlink-node-cross-'));
  try {
    await callback(tempDir);
  } finally {
    await fs.rm(tempDir, { recursive: true, force: true });
  }
}

async function startRedisContainer() {
  const name = `zlink-node-dotnet-location-${process.pid}-${Date.now()}`;
  // Address the container by the name we chose. `docker run` writes the pull
  // progress to stderr when the image is not cached, so its combined output is
  // not a container id.
  try {
    await runProcess(
      'docker',
      [
        'run',
        '-d',
        '--rm',
        '--tmpfs',
        '/data',
        '--name',
        name,
        '-p',
        '127.0.0.1::6379',
        'redis:7.2-alpine'
      ],
      { cwd: repoRoot }
    );
    const portLine = (
      await runProcess('docker', ['port', name, '6379/tcp'], { cwd: repoRoot, stdoutOnly: true })
    ).trim();
    const port = portLine.split(':').at(-1);
    const endpoint = `127.0.0.1:${port}`;
    await waitTcp(endpoint, 10000);
    return {
      endpoint,
      async stop() {
        await runProcess('docker', ['rm', '-f', '-v', name], { cwd: repoRoot, allowFailure: true });
      }
    };
  } catch (error) {
    await runProcess('docker', ['rm', '-f', '-v', name], { cwd: repoRoot, allowFailure: true });
    throw error;
  }
}

async function startEtcdContainer() {
  const { image } = JSON.parse(
    await fs.readFile(path.join(repoRoot, 'scripts/etcd/etcd-version.json'), 'utf8')
  );
  const name = `zlink-node-cross-etcd-${process.pid}-${Date.now()}`;
  try {
    await runProcess(
      'docker',
      [
        'run',
        '-d',
        '--rm',
        '--name',
        name,
        '-p',
        '127.0.0.1::2379',
        image,
        'etcd',
        '--data-dir=/tmp/etcd-data',
        '--listen-client-urls=http://0.0.0.0:2379',
        '--advertise-client-urls=http://127.0.0.1:2379',
        '--max-txn-ops=4096',
        '--max-request-bytes=16777216'
      ],
      { cwd: repoRoot }
    );
    const portLine = (
      await runProcess('docker', ['port', name, '2379/tcp'], { cwd: repoRoot, stdoutOnly: true })
    ).trim();
    const port = portLine.split(':').at(-1);
    const endpoint = `http://127.0.0.1:${port}`;
    await waitTcp(`127.0.0.1:${port}`, 10000);
    return {
      endpoint,
      async stop() {
        await runProcess('docker', ['rm', '-f', '-v', name], { cwd: repoRoot, allowFailure: true });
      }
    };
  } catch (error) {
    await runProcess('docker', ['rm', '-f', '-v', name], { cwd: repoRoot, allowFailure: true });
    throw error;
  }
}

async function runDotnetRedisProviderTest(filter, redisEndpoint, prefix, tempDir) {
  await runProcess(
    'dotnet',
    [
      'test',
      dotnetRedisTestsProject,
      '--framework',
      'net8.0',
      '--filter',
      filter,
      '-m:1',
      '-p:UseSharedCompilation=false',
      '-p:BuildInParallel=false',
      '--logger',
      `trx;LogFileName=${path.basename(filter).replace(/[^A-Za-z0-9_.-]/g, '_')}.trx`,
      '--results-directory',
      tempDir
    ],
    {
      cwd: repoRoot,
      env: {
        ...process.env,
        ZLINK_REDIS_TEST_ENDPOINT: redisEndpoint,
        ZLINK_REDIS_CROSS_LANGUAGE_PREFIX: prefix
      }
    }
  );
}

async function runProcess(command, args, options = {}) {
  const child = spawn(command, args, {
    cwd: options.cwd ?? repoRoot,
    env: options.env ?? process.env,
    stdio: ['ignore', 'pipe', 'pipe']
  });
  // Callers that parse the result must not receive stderr: tools write progress
  // and warnings there, and mixing the two streams corrupts the value.
  const out = [];
  const err = [];
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => out.push(chunk));
  child.stderr.on('data', (chunk) => err.push(chunk));
  const result = await new Promise((resolve) => {
    child.on('exit', (code, signal) => resolve({ code, signal }));
  });
  const combined = out.join('') + err.join('');
  if (result.code !== 0 && options.allowFailure !== true) {
    throw new Error(
      `${command} ${args.join(' ')} failed with ${result.code ?? result.signal}\n${combined}`
    );
  }
  return options.stdoutOnly === true ? out.join('') : combined;
}

async function waitTcp(endpoint, timeoutMs) {
  const [host, portText] = endpoint.split(':');
  const port = Number(portText);
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await canConnectTcp(host, port)) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`Redis did not accept TCP connections at ${endpoint}`);
}

function canConnectTcp(host, port) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host, port });
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('error', () => {
      socket.destroy();
      resolve(false);
    });
  });
}

function rid(value) {
  return zlink.RoutingId.from(value);
}

function withTimeout(promise, timeoutMs, label) {
  let timeout;
  const guard = new Promise((_, reject) => {
    timeout = setTimeout(
      () => reject(new Error(`${label} timed out after ${timeoutMs}ms`)),
      timeoutMs
    );
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timeout));
}

main()
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  })
  .finally(() => telemetry.close());
