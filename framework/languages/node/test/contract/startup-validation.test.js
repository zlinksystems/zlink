const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');

const framework = require('../../packages/framework/dist/internal');
const nestjs = require('../../packages/nestjs/dist');

test('diagnostics builder accepts only the exact levels and finite sample range', () => {
  for (const mode of ['off', 'errors', 'normal', 'detailed']) {
    assert.doesNotThrow(() => framework.createFrameworkOptions((options) => {
      options.configureDispatch().messageFlow(mode);
    }));
  }
  for (const mode of ['errorsOnly', 'keyTransitions', 'verbose', 'unknown']) {
    assert.throws(
      () => framework.createFrameworkOptions((options) => {
        options.configureDispatch().messageFlow(mode);
      }),
      /messageFlow must be one of/
    );
  }
  for (const rate of [-0.1, 1.1, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(
      () => framework.createFrameworkOptions((options) => {
        options.configureDispatch().traceSampleRate(rate);
      }),
      /finite number in 0\.\.1/
    );
  }
});

test('Node registration rejects subscriber capability without matching handlers', () => {
  assert.throws(
    () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
      builder.addFanoutChannel('events').enableSubscriber('tcp://127.0.0.1:1');
    })),
    /subscriber must register at least one publish handler/
  );
});

test('Node registration rejects mixed automatic and manual fanout subscriber sources', () => {
  for (const automaticFirst of [true, false]) {
    assert.throws(
      () => framework.createFrameworkOptions((builder) => {
        const fanout = builder.addFanoutChannel(`events-${automaticFirst}`);
        if (automaticFirst) {
          fanout.enableSubscriber();
          fanout.enableSubscriber('tcp://127.0.0.1:7001');
        } else {
          fanout.enableSubscriber('tcp://127.0.0.1:7001');
          fanout.enableSubscriber();
        }
      }),
      /cannot combine automatic and manual subscriber sources/
    );
  }
});

test('Node registration requires an explicit identity mode for a Store-backed fanout publisher', () => {
  assert.throws(
    () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
      builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
      builder.addFanoutChannel('events').enablePublisher();
    })),
    /publisher must select a fixed routing id or an automatic routing id prefix/
  );

  assert.doesNotThrow(() => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
    builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
    builder.addFanoutChannel('events')
      .enablePublisher()
      .setRoutingIdPrefix('events');
  })));

  assert.doesNotThrow(() => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
    builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
    builder.addFanoutChannel('events')
      .enablePublisher()
      .routingId('events-publisher');
  })));
});

test('Node module registration rejects mixed automatic and manual fanout subscriber sources', () => {
  assert.throws(
    () => nestjs.zlinkFramework()
      .addFanoutChannel('events')
        .enableSubscriber()
        .enableSubscriber('tcp://127.0.0.1:7001'),
    /cannot combine automatic and manual subscriber sources/
  );
});

test('Node module registration rejects subscriber capability without matching handlers', async () => {
  await assertNestStartupRejects(
    nestjs.zlinkFramework()
      .addFanoutChannel('events')
        .enableSubscriber('tcp://127.0.0.1:1')
      .build(),
    /subscriber must register at least one publish handler/
  );
});

test('Node registration assigns an omitted RouteMesh listener to process-default port zero', () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addRouteMesh('automatic');
    })
  );
  assert.equal(registration.spotNodes.get('automatic').router.bind, 'tcp://127.0.0.1:0');
  assert.equal(registration.spotNodes.get('automatic').router.port, 0);
});

test('RouteMesh builder retains the router receive timeout', () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      const socket = builder.addRouteMesh('game').configureRouterSocket();
      socket.receiveTimeoutMs = 37;
    })
  );

  assert.equal(registration.spotNodes.get('game').router.receiveTimeoutMs, 37);
});

test('RouteMesh listener uses separate bind and advertised hosts with Core-resolved port zero', () => {
  const options = framework.createFrameworkOptions((builder) => {
    builder.addRouteMesh('game')
      .setBindHost('0.0.0.0')
      .setAdvertiseHost('game.internal')
      .listen();
  });
  const registration = framework.createFrameworkRegistration(options);
  const router = registration.spotNodes.get('game').router;

  assert.equal(router.bind, 'tcp://0.0.0.0:0');
  assert.equal(router.bindHost, '0.0.0.0');
  assert.equal(router.advertiseHost, 'game.internal');
  assert.equal(router.port, 0);
});

test('every Node listener accepts an omitted advertise host with a wildcard bind', () => {
  class NoticeHandler {}
  class Session {}

  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      const network = builder.configureNetwork();
      network.bindHost = '0.0.0.0';
      builder.addRouteMesh('game');
      builder.addClientServerChannel('orders').server().addSendHandler(NoticeHandler);
      builder.addFanoutChannel('events').enablePublisher();
      builder.addStreamNode('gateway').bind().registerSession(Session);
    })
  );

  assert.equal(registration.spotNodes.get('game').router.advertiseHost, undefined);
  assert.equal(registration.channels.get('orders').server.advertiseHost, undefined);
  assert.equal(registration.channels.get('events').publisher.advertiseHost, undefined);
  assert.equal(registration.streamNodes.get('gateway').advertiseHost, undefined);

  assert.doesNotThrow(() => framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addRouteMesh('ipv6').listen('tcp://[::]:0');
    })
  ));
});

test('Node listener rejects an explicitly wildcard advertise host', () => {
  for (const advertiseHost of ['0.0.0.0', '::']) {
    assert.throws(
      () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
        builder.addRouteMesh('game')
          .setBindHost('127.0.0.1')
          .setAdvertiseHost(advertiseHost)
          .listen();
      })),
      /advertise host must identify a connectable host/
    );
  }
});

test('RouteMesh Server membership does not require a local handler', () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addRouteMesh('orders')
        .listen('tcp://127.0.0.1:0')
        .channel('orders')
        .server()
        .setWeight(0);
    })
  );

  assert.equal(registration.spotNodes.get('orders').meshChannels.orders.server, true);
  assert.equal(registration.spotNodes.get('orders').meshChannels.orders.weight, 0);
  assert.deepEqual(registration.spotNodes.get('orders').meshChannels.orders.requestHandlers, undefined);
  assert.deepEqual(registration.spotNodes.get('orders').meshChannels.orders.sendHandlers, undefined);
});

test('Location owner lease timing follows the TTL fencing relationship', () => {
  assert.throws(
    () => framework.createFrameworkRegistration({
      locations: {
        useInMemoryStores: true,
        options: {
          ownerLeaseRenewIntervalMs: 10_000,
          ownerLeaseTtlMs: 15_000,
          ownerLeaseFencingMarginMs: 5_000,
          ownerLeaseRenewTimeoutMs: 3_000
        }
      }
    }),
    /ownerLeaseRenewIntervalMs.*must be less than ownerLeaseTtlMs/
  );

  const registration = framework.createFrameworkRegistration({
    locations: {
      useInMemoryStores: true,
      options: {
        ownerLeaseRenewIntervalMs: 5_000,
        ownerLeaseTtlMs: 15_000,
        ownerLeaseFencingMarginMs: 5_000,
        ownerLeaseRenewTimeoutMs: 3_000
      }
    }
  });
  assert.equal(registration.locations.options.ownerLeaseRenewIntervalMs, 5_000);
});

test('Location owner lease TTL defaults to 30 seconds', () => {
  assert.equal(framework.zlinkDefaultLocationOptions.ownerLeaseTtlMs, 30_000);
});

test('RouteMesh channel registration rejects duplicate or mixed roles', () => {
  for (const build of [
    () => framework.createFrameworkOptions((builder) => {
      const channel = builder.addRouteMesh('orders').channel('orders');
      channel.client();
      channel.server();
    }),
    () => framework.createFrameworkOptions((builder) => {
      const channel = builder.addRouteMesh('orders').channel('orders');
      channel.server();
      channel.server();
    }),
    () => {
      const channel = nestjs.zlinkFramework().addRouteMesh('orders').channel('orders');
      channel.client();
      channel.server();
    }
  ]) {
    assert.throws(
      build,
      /RouteMesh channel must register exactly one role/
    );
  }

  assert.throws(
    () => framework.createFrameworkRegistration({
      spotNodes: {
        orders: {
          router: { bind: 'tcp://127.0.0.1:0' },
          meshChannels: { orders: { client: true, server: true } }
        }
      }
    }),
    /must register exactly one role/
  );
});

test('ClientServer listener accepts an omitted advertise host for a wildcard bind', () => {
  class NoticeHandler {}

  assert.doesNotThrow(
    () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
      builder.addClientServerChannel('orders')
        .server()
        .setBindHost('0.0.0.0')
        .listen(9401)
        .addSendHandler(NoticeHandler);
    }))
  );

  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addClientServerChannel('orders')
        .server()
        .setBindHost('127.0.0.1')
        .listen(9401)
        .addSendHandler(NoticeHandler);
    })
  );
  assert.equal(registration.channels.get('orders').server.bind, 'tcp://127.0.0.1:9401');
});

test('process network defaults apply to every listener and listener overrides remain local', () => {
  class NoticeHandler {}
  class Session {}
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      const network = builder.configureNetwork();
      network.bindHost = '0.0.0.0';
      network.advertiseHost = 'node.internal';

      builder.addRouteMesh('game');
      builder.addRouteMesh('admin')
        .setBindHost('127.0.0.2')
        .setAdvertiseHost('admin.internal');
      builder.addClientServerChannel('orders')
        .server()
        .addSendHandler(NoticeHandler);
      builder.addFanoutChannel('events').enablePublisher();
      builder.addStreamNode('gateway').bind().registerSession(Session);
    })
  );

  assert.equal(registration.spotNodes.get('game').router.bind, 'tcp://0.0.0.0:0');
  assert.equal(registration.spotNodes.get('game').router.advertiseHost, 'node.internal');
  assert.equal(registration.spotNodes.get('admin').router.bind, 'tcp://127.0.0.2:0');
  assert.equal(registration.spotNodes.get('admin').router.advertiseHost, 'admin.internal');
  assert.equal(registration.channels.get('orders').server.bind, 'tcp://0.0.0.0:0');
  assert.equal(registration.channels.get('orders').server.advertiseHost, 'node.internal');
  assert.equal(registration.channels.get('events').publisher.bind, 'tcp://0.0.0.0:0');
  assert.equal(registration.channels.get('events').publisher.advertiseHost, 'node.internal');
  assert.equal(registration.streamNodes.get('gateway').bind, 'tcp://0.0.0.0:0');
  assert.equal(registration.streamNodes.get('gateway').advertiseHost, 'node.internal');
});

test('STREAM Actor dispatch is opt-in and requires global authority prerequisites', () => {
  class Session {}

  const streamOnly = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addStreamNode('gateway').registerSession(Session);
    })
  );
  assert.equal(streamOnly.streamNodes.get('gateway').actorDispatchEnabled, undefined);

  assert.throws(
    () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
      builder.addRouteMesh('objects').objects().client();
      builder.addStreamNode('gateway').registerSession(Session).enableActorDispatch();
    })),
    /no Location Store is registered/
  );

  assert.throws(
    () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
      builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
      builder.addStreamNode('gateway').registerSession(Session).enableActorDispatch();
    })),
    /at least one local Object Client or Server MeshNode/
  );

  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
      builder.addRouteMesh('players').objects().client();
      builder.addRouteMesh('parties').objects().client();
      builder.addStreamNode('gateway').registerSession(Session).enableActorDispatch();
    })
  );
  assert.equal(registration.streamNodes.get('gateway').actorDispatchEnabled, true);
  assert.equal(registration.spotNodes.size, 2);
});

test('STREAM Session types must be unique across a host', () => {
  const FirstSession = class SharedSession {};
  const SecondSession = class SharedSession {};

  assert.throws(
    () => framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
      builder.addStreamNode('gateway-a').registerSession(FirstSession);
      builder.addStreamNode('gateway-b').registerSession(SecondSession);
    })),
    /STREAM session type 'SharedSession' is registered on both 'gateway-a' and 'gateway-b'/
  );
});

test('SessionReplacementCallbackTimeout defaults to 30000 ms and rejects non-positive values', () => {
  assert.equal(framework.createFrameworkRegistration().sessionReplacementCallbackTimeoutMs, 30_000);
  assert.equal(
    framework.createFrameworkRegistration({ requestTimeoutMs: 1 }).sessionReplacementCallbackTimeoutMs,
    30_000
  );

  const configured = framework.createFrameworkRegistration(framework.createFrameworkOptions((builder) => {
    builder.setSessionReplacementCallbackTimeout(12_345);
  }));
  assert.equal(configured.sessionReplacementCallbackTimeoutMs, 12_345);
  assert.throws(
    () => framework.createFrameworkRegistration({ sessionReplacementCallbackTimeoutMs: 0 }),
    /sessionReplacementCallbackTimeoutMs must be a positive safe integer/
  );
  assert.throws(
    () => framework.createFrameworkOptions((builder) => {
      builder.setSessionReplacementCallbackTimeout(-1);
    }),
    /SessionReplacementCallbackTimeout must be a positive safe integer/
  );
});

test('Object Client RouteMesh rejects application Node-direct handlers', () => {
  class NodeNotice {}
  assert.throws(
    () => framework.createFrameworkRegistration(
      framework.createFrameworkOptions((builder) => {
        const mesh = builder
          .addRouteMesh('client-only')
          .listen('tcp://127.0.0.1:0');
        mesh.objects().client();
        mesh.addRouteSendHandler(NodeNotice);
      })
    ),
    /Object Client RouteMesh 'client-only' cannot register Node-direct handlers/
  );
});

test('Node registration rejects invalid Spot timer options before startup', () => {
  class GameSpot {}
  class EntrySpot {}
  class TimerHandler {}
  const registrationWithTimer = (timerKind, timer) => ({
    locations: { storeInstance: new framework.ZLinkInMemoryProviderLocationStore() },
    spotNodes: {
      game: {
        router: { bind: 'tcp://127.0.0.1:0' },
        spotFactories: [GameSpot],
        entrySpotType: EntrySpot,
        [timerKind]: [timer]
      }
    }
  });

  assert.throws(
    () => framework.createFrameworkRegistration(registrationWithTimer('spotTimerHandlers', {
      spotType: GameSpot,
      handlerType: TimerHandler,
      name: 'tick',
      periodMs: 0
    })),
    /period must be greater than zero/
  );
  assert.throws(
    () => framework.createFrameworkRegistration(registrationWithTimer('entrySpotTimerHandlers', {
      entrySpotType: EntrySpot,
      handlerType: TimerHandler,
      name: '',
      periodMs: 100
    })),
    /name must not be empty/
  );
  assert.throws(
    () => framework.createFrameworkRegistration(registrationWithTimer('spotTimerHandlers', {
      spotType: GameSpot,
      handlerType: TimerHandler,
      name: 'tick',
      periodMs: 100,
      options: { overrunPolicy: 'unsupported' }
    })),
    /overrun policy is not supported/
  );
  for (const maxCatchUpTicks of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2_147_483_648]) {
    assert.throws(
      () => framework.createFrameworkRegistration(registrationWithTimer('spotTimerHandlers', {
        spotType: GameSpot,
        handlerType: TimerHandler,
        name: 'tick',
        periodMs: 100,
        options: {
          overrunPolicy: framework.ZLinkTimerOverrunPolicy.CatchUpBounded,
          maxCatchUpTicks
        }
      })),
      /MaxCatchUpTicks must be an integer from 1 through 2,147,483,647/
    );
  }

  assert.doesNotThrow(
    () => framework.createFrameworkRegistration(registrationWithTimer('spotTimerHandlers', {
      spotType: GameSpot,
      handlerType: TimerHandler,
      name: 'tick',
      periodMs: 100,
      options: {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.CatchUpBounded,
        maxCatchUpTicks: 2_147_483_647
      }
    }))
  );
});

test('Classic fanout publisher timeout retains integer milliseconds validation', () => {
  for (const sendTimeoutMs of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2_147_483_648]) {
    for (const options of [
      { channels: { events: { sendTimeoutMs, publisher: { bind: 'tcp://127.0.0.1:0' } } } }
    ]) assert.throws(() => framework.createFrameworkRegistration(options), /sendTimeoutMs must be an integer between 1 and 2147483647 milliseconds/);
  }
  framework.createFrameworkRegistration({ channels: {
    events: { sendTimeoutMs: 2_147_483_647, publisher: { bind: 'tcp://127.0.0.1:0' } }
  } });
});

test('live ClientServer and RouteMesh socket configuration exposes no send timeout', () => {
  const socket = { peerWeight: 100, sendHighWaterMark: 1000, receiveHighWaterMark: 1000, maxMessageSize: 1024 };
  const options = new framework.DefaultZLinkChannelRuntimeOptions(() => ({
    clientServerServerSocket() { return socket; }, routeMeshSocket() { return socket; }
  }));
  for (const config of [options.serverChannel('api'), options.routeChannel('game')]) {
    assert.equal('sendTimeoutMs' in config, false);
  }
});

test('ClientServer role builders allow one Client and one Server for the same ChannelName', () => {
  class NoticeHandler {}
  class QueryHandler {}

  const options = framework.createFrameworkOptions((builder) => {
    builder.addClientServerChannel('orders')
      .client()
      .connect('tcp://127.0.0.1:9401');
    builder.addClientServerChannel('orders')
      .server()
      .setBindHost('0.0.0.0')
      .setAdvertiseHost('orders.internal')
      .listen(9401)
      .setWeight(75)
      .addSendHandler(NoticeHandler)
      .addRequestHandler(QueryHandler);
  });
  const registration = framework.createFrameworkRegistration(options);
  const channel = registration.channels.get('orders');

  assert.deepEqual(channel.client.manualConnections, ['tcp://127.0.0.1:9401']);
  assert.equal(channel.server.bind, 'tcp://0.0.0.0:9401');
  assert.equal(channel.server.advertiseHost, 'orders.internal');
  assert.equal(channel.server.weight, 75);
  assert.deepEqual(channel.sendHandlers.map((handler) => handler.handlerType), [NoticeHandler]);
  assert.deepEqual(channel.requestHandlers.map((handler) => handler.handlerType), [QueryHandler]);
  assert.deepEqual([...registration.channelClients], ['orders']);
});

test('ClientServer registration rejects duplicate topology names and repeated role selection', () => {
  assert.throws(() => framework.createFrameworkOptions((builder) => {
    builder.addClientServerChannel('orders');
    builder.addFanoutChannel('orders');
  }), /Duplicate channel 'orders'/);

  assert.throws(() => framework.createFrameworkOptions((builder) => {
    builder.addClientServerChannel('orders').client();
    builder.addClientServerChannel('orders').client();
  }), /Client role is already registered/);

  assert.throws(() => framework.createFrameworkOptions((builder) => {
    builder.addClientServerChannel('orders').server();
    builder.addClientServerChannel('orders').server();
  }), /Server role is already registered/);

  assert.throws(() => framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addClientServerChannel('orders').client().connect('tcp://127.0.0.1:9401');
      builder.addRouteMesh('mesh')
        .listen('tcp://127.0.0.1:0')
        .routingId('mesh-node')
        .channel('orders').server();
    })
  ), /registered on both RouteMesh and ClientServer physical paths/);
});

test('ClientServer registration allows repeated roles for different ChannelNames', () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.addClientServerChannel('orders').client().connect('tcp://127.0.0.1:9501');
      builder.addClientServerChannel('billing').client().connect('tcp://127.0.0.1:9502');
      builder.addClientServerChannel('shipping').server()
        .listen(9401)
        .addSendHandler(class ShippingHandler {});
      builder.addClientServerChannel('inventory').server()
        .listen(9402)
        .addSendHandler(class InventoryHandler {});
    })
  );

  assert.equal(registration.channels.get('orders').client !== undefined, true);
  assert.equal(registration.channels.get('billing').client !== undefined, true);
  assert.equal(registration.channels.get('shipping').server !== undefined, true);
  assert.equal(registration.channels.get('inventory').server !== undefined, true);
});

test('NestJS ClientServer builder preserves same-name Client and Server roles', () => {
  const builder = nestjs.zlinkFramework();
  builder.addClientServerChannel('orders').client().connect('tcp://127.0.0.1:9401');
  builder.addClientServerChannel('orders').server().listen(9401);
  const options = builder.build();

  assert.deepEqual(
    options.clientServerChannels.orders.client.manualConnections,
    ['tcp://127.0.0.1:9401']
  );
  assert.equal(options.clientServerChannels.orders.server.port, 9401);

  assert.throws(() => builder.addClientServerChannel('orders').client(), /Client role is already registered/);
  assert.throws(() => builder.addClientServerChannel('orders').server(), /Server role is already registered/);
});

async function assertNestStartupRejects(options, pattern) {
  class InvalidConfigurationModule {}
  Module({ imports: [nestjs.ZLinkModule.forRoot(options)] })(InvalidConfigurationModule);
  await assert.rejects(
    () => NestFactory.createApplicationContext(InvalidConfigurationModule, {
      logger: false,
      abortOnError: false
    }),
    pattern
  );
}

// A STREAM node whose bind fails must fail startup and let the process end.
// The node's socket has to be owned by the runtime from the moment it exists:
// an unowned socket keeps the context from terminating, and context
// termination blocks the event loop, so this runs in a child process that the
// test can stop.
test('STREAM node bind failure fails startup and releases the context', async () => {
  const childProcess = require('node:child_process');
  const net = require('node:net');
  const path = require('node:path');
  const holder = net.createServer();
  await new Promise((resolve) => holder.listen(0, '127.0.0.1', resolve));
  const endpoint = `ws://127.0.0.1:${holder.address().port}`;
  const script = `
    require('reflect-metadata');
    const { Injectable, Module } = require('@nestjs/common');
    const { NestFactory } = require('@nestjs/core');
    const { ZLinkModule, zlinkFramework } = require('@zlink-systems/nestjs');
    class Session { async onDispatch() {} }
    class SessionFactory { async create() { return new Session(); } }
    Injectable()(SessionFactory);
    class AppModule {}
    Module({
      imports: [ZLinkModule.forRootFactory({ useFactory: () => {
        const builder = zlinkFramework();
        builder.addStreamNode('gateway').bind(${JSON.stringify(endpoint)}).registerSession(SessionFactory);
        return builder.build();
      } })],
      providers: [SessionFactory]
    })(AppModule);
    NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false }).then(
      () => { console.log('started'); process.exit(0); },
      (error) => { console.log('startup failed: ' + error.message); }
    );
  `;
  const child = childProcess.spawn(process.execPath, ['-e', script], {
    cwd: path.resolve(__dirname, '../..'),
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let output = '';
  child.stdout.on('data', (chunk) => { output += chunk; });
  child.stderr.on('data', (chunk) => { output += chunk; });
  let timer;
  try {
    const exit = await Promise.race([
      new Promise((resolve) => child.once('exit', (code) => resolve(code))),
      new Promise((resolve) => { timer = setTimeout(() => resolve('timeout'), 20_000); })
    ]);
    assert.notEqual(exit, 'timeout', `startup did not end after a bind failure: ${output}`);
    assert.match(output, /startup failed: .*bind/i);
  } finally {
    clearTimeout(timer);
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await new Promise((resolve) => holder.close(resolve));
  }
});

// A STREAM node's readable poller belongs to the node runtime, which disposes
// it. A start that fails before the runtime exists must not leave a poller
// behind that nothing disposes.
test('STREAM node start failure leaves no readable poller undisposed', async () => {
  const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');
  const pollers = { created: 0, disposed: 0 };
  const socket = {
    maxMessageSize: 0,
    lastEndpoint: 'tcp://127.0.0.1:28199',
    bind() {},
    async dispose() {}
  };
  const manager = new ZLinkStreamRuntimeManager({
    context: {},
    applicationJobQueue: {},
    registration: {
      streamNodes: new Map([['gateway', { bind: 'tcp://127.0.0.1:0', session: class {} }]]),
      spotNodes: new Map(),
      messageSerializers: new Map()
    },
    backendAdapterFactory: {
      createStreamAdapter: () => ({
        createStreamSocket: () => socket,
        createStreamPacket: () => ({}),
        createReadablePoller: () => {
          pollers.created += 1;
          return { dispose() { pollers.disposed += 1; } };
        }
      }),
      createMonitoringAdapter: () => ({
        openSocketMonitor: () => { throw new Error('monitor open failed'); }
      })
    }
  });
  assert.throws(() => manager.start(), /monitor open failed/);
  await manager.dispose();
  assert.equal(pollers.disposed, pollers.created);
});

test('Object role requires a Location Store and relocatable or Instance Spot factories start without a Relocation Store', () => {
  class EntrySpot {}
  class PlayerActor {}
  class PlayerAdapter {}
  class RoomSpot {}
  class RoomInstanceSpot {}
  class RoomAdapter {}
  class TestRelocationStore {
    async put() { return { reference: 'ref' }; }
    async read() { return undefined; }
    async renew() { return true; }
    async delete() { return true; }
  }

  for (const role of ['client', 'server']) {
    assert.throws(
      () =>
        framework.createFrameworkRegistration(
          framework.createFrameworkOptions((builder) => {
            const objects = builder.addRouteMesh('game').listen('inproc://game').objects();
            if (role === 'client') objects.client();
            else objects.server();
          })
        ),
      /requires a Location Store/
    );
  }

  assert.doesNotThrow(() =>
    framework.createFrameworkRegistration(
      framework.createFrameworkOptions((builder) => {
        builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
        builder
          .addRouteMesh('game')
          .listen('inproc://disabled-room')
          .objects()
          .server()
          .addSpotFactory('room', RoomSpot, (factory) => factory.disableRelocation());
      })
    )
  );

  for (const configure of [
    (factory) => factory.recreateOnRelocation(),
    (factory) => factory.preserveStateWith(RoomAdapter)
  ]) {
    assert.doesNotThrow(() =>
      framework.createFrameworkRegistration(
        framework.createFrameworkOptions((builder) => {
          builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
          builder
            .addRouteMesh('game')
            .listen('inproc://relocatable-room')
            .objects()
            .server()
            .addSpotFactory('room', RoomSpot, configure);
        })
      )
    );
    assert.doesNotThrow(() =>
      framework.createFrameworkRegistration(
        framework.createFrameworkOptions((builder) => {
          builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
          builder.addRelocationStore(new TestRelocationStore());
          builder
            .addRouteMesh('game')
            .listen('inproc://relocatable-room-with-store')
            .objects()
            .server()
            .addSpotFactory('room', RoomSpot, configure);
        })
      )
    );
  }

  for (const configure of [
    (factory) => factory.recreateOnRelocation(),
    (factory) => factory.preserveStateWith(PlayerAdapter)
  ]) {
    assert.doesNotThrow(() =>
      framework.createFrameworkRegistration(
        framework.createFrameworkOptions((builder) => {
          builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
          builder
            .addRouteMesh('game')
            .listen('inproc://relocatable-actor')
            .objects()
            .server()
            .addEntrySpot(EntrySpot, 'player')
            .addActorFactory('player', PlayerActor, configure);
        })
      )
    );
  }

  for (const configure of [
    (factory) => factory.disableRelocation(),
    (factory) => factory.recreateOnRelocation(),
    (factory) => factory.preserveStateWith(RoomAdapter)
  ]) {
    assert.doesNotThrow(() =>
      framework.createFrameworkRegistration(
        framework.createFrameworkOptions((builder) => {
          builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
          builder
            .addRouteMesh('game')
            .listen('inproc://instance-room')
            .objects()
            .server()
            .addInstanceSpotFactory('room', RoomInstanceSpot, configure);
        })
      )
    );
  }

  assert.doesNotThrow(() =>
    framework.createFrameworkRegistration(
      framework.createFrameworkOptions((builder) => {
        builder.addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
        builder.addRelocationStore(new TestRelocationStore());
        builder
          .addRouteMesh('game')
          .listen('inproc://instance-room-with-store')
          .objects()
          .server()
          .addInstanceSpotFactory('room', RoomInstanceSpot, (factory) =>
            factory.disableRelocation()
          );
      })
    )
  );
});
