const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { createServer } = require('node:net');
const { promisify } = require('node:util');
const { resolve } = require('node:path');
const { test } = require('node:test');
const { metrics } = require('@opentelemetry/api');
const {
  InMemoryMetricExporter,
  AggregationTemporality,
  MeterProvider,
  PeriodicExportingMetricReader
} = require('@opentelemetry/sdk-metrics');
const { readFileSync } = require('node:fs');
const { connect: tlsConnect } = require('node:tls');
const { Agent, setGlobalDispatcher } = require('undici');
const connector = require('../../packages/stream-connector/dist');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const framework = require('../../packages/framework/dist/internal');
const {
  clientId,
  issue,
  nativeSkip,
  settings
} = require('./helpers/stream-connect-token-fixture.cjs');

// Real TLS, WSS and QUIC STREAM connections: a Core-issued connect token is accepted once (the actor
// is bound), a second connection with the same token is spent, a token for another client or
// another Spot address is rejected, and each verification increments
// zlink.stream.connect_token.validations with the matching result label.
const CERTS = resolve(__dirname, '../../../../../core/tests/certs/gen');
setGlobalDispatcher(new Agent({ connect: { ca: readFileSync(resolve(CERTS, 'ca.crt')) } }));
const METRIC = 'zlink.stream.connect_token.validations';
const DROPPED = 'zlink.stream.unreliable.dropped';
const quicClient = process.env.ZLINK_STREAM_QUIC_TEST_CLIENT;

async function availableTlsEndpoint() {
  const server = createServer();
  await new Promise((resolve, reject) =>
    server.once('error', reject).listen(0, '127.0.0.1', resolve)
  );
  const { port } = server.address();
  await promisify(server.close.bind(server))();
  return `tls://127.0.0.1:${port}`;
}

const exporter = new InMemoryMetricExporter(AggregationTemporality.DELTA);
const reader = new PeriodicExportingMetricReader({
  exporter,
  exportIntervalMillis: 3_600_000
});
if (!nativeSkip) metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));

async function metricCounts(name, attribute) {
  await reader.forceFlush();
  const counts = {};
  for (const batch of exporter.getMetrics())
    for (const scope of batch.scopeMetrics)
      for (const metric of scope.metrics)
        if (metric.descriptor.name === name)
          for (const point of metric.dataPoints) counts[point.attributes[attribute]] = point.value;
  exporter.reset();
  return counts;
}

const validationCounts = () => metricCounts(METRIC, 'result');

async function assertUnreliableWaitsForBind(endpoint, states) {
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint,
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  const sendState = (value) =>
    client.send({ value }).packetName('State').unreliable(1).submit();
  const request = (name, body = {}) => client.request(body).packetName(name).submit();
  let drops = 0;
  const countDrops = async () => {
    drops += (await metricCounts(DROPPED, 'reason')).stale_binding ?? 0;
    return drops;
  };
  const until = async (condition, label) => {
    const deadline = Date.now() + 10_000;
    while (!(await condition())) {
      assert.ok(Date.now() < deadline, label);
      await new Promise((resolve) => setImmediate(resolve));
    }
  };
  try {
    await client.connect();
    await sendState('early');
    // A reliable send can overtake the unreliable queue, so the server judges this one first.
    await until(async () => (await countDrops()) + states.length > 0, 'early state not received');
    assert.equal(await request('EarlyPush'), 'pushed');
    assert.equal(
      await request('Login', {
        token: Buffer.from(issue()).toString('base64'),
        clientId: clientId.toString()
      }),
      'accepted'
    );
    assert.equal(await request('LatePush'), 'pushed');
    await sendState('late');
    await until(() => client.receivedCount('LatePush') > 0, 'push after bind not received');
    await until(() => states.includes('late'), 'state after bind not received');
    assert.equal(client.receivedCount('EarlyPush'), 0);
    assert.deepEqual(states, ['late']);
    assert.equal(await countDrops(), 2);
  } finally {
    await client.close();
  }
}

function tlsLogin(endpoint, request) {
  return new Promise((resolveLogin, reject) => {
    const url = new URL(endpoint);
    const socket = tlsConnect({
      host: url.hostname,
      port: Number(url.port),
      ca: readFileSync(resolve(CERTS, 'ca.crt')),
      servername: 'localhost'
    });
    const timer = setTimeout(() => socket.destroy(new Error('login timed out')), 10_000);
    let buffered = Buffer.alloc(0);
    socket.on('error', reject);
    socket.on('secureConnect', () => socket.write(request));
    socket.on('data', (chunk) => {
      buffered = Buffer.concat([buffered, chunk]);
      for (;;) {
        if (buffered.length < 6) return;
        const length = 6 + buffered.readUInt16BE(0) + buffered.readUInt32BE(2);
        if (buffered.length < length) return;
        const frame = framework.decodeStreamFrame(buffered.subarray(0, length));
        buffered = buffered.subarray(length);
        const header = framework.decodeStreamHeader(frame.header);
        if (header.kind === framework.ZLinkStreamMessageKind.Control) continue;
        assert.equal(header.kind, framework.ZLinkStreamMessageKind.Response);
        clearTimeout(timer);
        socket.destroy();
        resolveLogin(JSON.parse(Buffer.from(frame.payload).toString()));
        return;
      }
    });
  });
}

async function wssLogin(endpoint, body) {
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint,
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  try {
    await client.connect();
    return await client.request(body).packetName('Login').submit();
  } finally {
    await client.close();
  }
}

async function login(endpoint, token, id) {
  const body = { token: Buffer.from(token).toString('base64'), clientId: id.toString() };
  if (endpoint.startsWith('wss://')) return wssLogin(endpoint, body);
  if (endpoint.startsWith('udp://')) {
    const { stdout } = await promisify(execFile)(
      quicClient,
      ['quic_login', endpoint, resolve(CERTS, 'ca.crt'), 'Login', JSON.stringify(body)],
      { timeout: 15000 }
    );
    return stdout.trim();
  }
  const request = framework.encodeStreamFrame(
    {
      kind: framework.ZLinkStreamMessageKind.Request,
      codec: framework.ZLinkStreamCodec.Json,
      flags: framework.ZLinkStreamHeaderFlags.HasRequestSeq,
      requestSeq: 1n,
      name: 'Login',
      metadata: new Map()
    },
    Buffer.from(JSON.stringify(body))
  );
  return tlsLogin(endpoint, request);
}

// The QUIC case needs the C++ QUIC client, so it exists only in the suite that provides it
// (udp-linux framework_quic). framework-node treats a skip as a failure.
for (const scheme of quicClient?.trim() ? ['tls', 'wss', 'udp'] : ['tls', 'wss'])
  test(
    `${scheme}: a token is accepted once and its bindings are enforced`,
    { timeout: 60000 },
    async (t) => {
      if (nativeSkip) return t.skip(nativeSkip);
      let actorRef;
      const states = [];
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
        async onJoinedActor() {}
        async onLeaveActor() {}
      }
      class SessionFactory {
        async create(context) {
          return {
            context,
            async onDispatch(dispatch, payload) {
              if (dispatch.packetName === 'Barrier') return context.client.reply('ready').submit();
              if (dispatch.packetName === 'State') {
                states.push(payload.decode().value);
                return;
              }
              if (dispatch.packetName.endsWith('Push')) {
                await context.client.send({}).packetName(dispatch.packetName).unreliable(2).submit();
                return context.client.reply('pushed').submit();
              }
              const login = payload.decode();
              const claims = context.connectTokens.tryVerify(
                Buffer.from(login.token, 'base64'),
                BigInt(login.clientId)
              );
              if (!claims) return context.client.reply('rejected').submit();
              await context.actors.bindOrGet(actorRef);
              return context.client.reply('accepted').submit();
            }
          };
        }
      }
      const builder = nestjs
        .zlinkFramework()
        .addLocationStore(new framework.ZLinkInMemoryProviderLocationStore());
      builder
        .addRouteMesh('game')
        .listen('tcp://127.0.0.1:0')
        .objects()
        .server()
        .addEntrySpot(Entry, 'player')
        .addActorFactory('player', Factory, (f) => f.disableRelocation());
      class WebSocketSessionFactory extends SessionFactory {}
      const registerNode = (name, transport, factory) => builder
        .addStreamNode(name)
        .bind(`${transport}://127.0.0.1:0`)
        .enableActorDispatch()
        .setTlsServer(resolve(CERTS, 'server.crt'), resolve(CERTS, 'server.key'))
        .setAuthenticationAdmission('Login')
        .setConnectTokenVerification(settings)
        .registerSession(factory);
      const gateway = registerNode('gateway', scheme, SessionFactory);
      const fallback = scheme === 'udp' ? await availableTlsEndpoint() : undefined;
      if (fallback !== undefined) {
        gateway.setFallbackEndpoint(fallback);
        registerNode('websocket', 'wss', WebSocketSessionFactory);
      }
      class AppModule {}
      Module({
        imports: [nestjs.ZLinkModule.forRoot(builder.build())],
        providers: [Factory, SessionFactory, WebSocketSessionFactory]
      })(AppModule);
      const app = await NestFactory.createApplicationContext(AppModule, {
        logger: false,
        abortOnError: false
      });
      t.after(async () => await app.close());
      const endpoint = app
        .get(nestjs.ZLINK_FRAMEWORK_RUNTIME)
        .getListenerStatus('stream', 'gateway').endpoint;
      assert.equal(new URL(endpoint).protocol, `${scheme}:`);
      const createActor = async (actorId) => {
        const actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
        await actors.getOrCreate(actorId, 'player').inMesh('game').submit();
        return await actors.find(actorId);
      };
      actorRef = await createActor(`token-${scheme}`);

      const valid = issue();
      assert.equal(await login(endpoint, valid, clientId), 'accepted');
      if (fallback !== undefined) {
        const websocket = app
          .get(nestjs.ZLINK_FRAMEWORK_RUNTIME)
          .getListenerStatus('stream', 'websocket').endpoint;
        assert.equal(await login(fallback, valid, clientId), 'rejected');
        assert.equal(await login(websocket, valid, clientId), 'rejected');
        assert.deepEqual(await validationCounts(), { accepted: 1, spent: 2 });
        return;
      }
      assert.equal(await login(endpoint, valid, clientId), 'rejected');
      assert.equal(await login(endpoint, issue({ id: clientId - 1n }), clientId), 'rejected');
      assert.equal(
        await login(endpoint, issue({ address: '127.0.0.1:40002' }), clientId),
        'rejected'
      );
      assert.deepEqual(await validationCounts(), {
        accepted: 1,
        spent: 1,
        wrong_client: 1,
        wrong_server: 1
      });
      // The Node connector speaks WSS, not TLS.
      if (scheme === 'wss') {
        actorRef = await createActor(`token-${scheme}-unreliable`);
        await assertUnreliableWaitsForBind(endpoint, states);
      }
    }
  );
