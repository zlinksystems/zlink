const assert = require('node:assert/strict');
const { resolve } = require('node:path');
const { describe, test } = require('node:test');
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

// Real TLS and WSS STREAM connections: a Core-issued connect token is accepted once (the actor
// is bound), a second connection with the same token is spent, a token for another client or
// another Spot address is rejected, and each verification increments
// zlink.stream.connect_token.validations with the matching result label.
const CERTS = resolve(__dirname, '../../../../../core/tests/certs/gen');
setGlobalDispatcher(new Agent({ connect: { ca: readFileSync(resolve(CERTS, 'ca.crt')) } }));
const METRIC = 'zlink.stream.connect_token.validations';

const exporter = new InMemoryMetricExporter(AggregationTemporality.DELTA);
const reader = new PeriodicExportingMetricReader({
  exporter,
  exportIntervalMillis: 3_600_000
});
if (!nativeSkip) metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));

async function validationCounts() {
  await reader.forceFlush();
  const counts = {};
  for (const batch of exporter.getMetrics())
    for (const scope of batch.scopeMetrics)
      for (const metric of scope.metrics)
        if (metric.descriptor.name === METRIC)
          for (const point of metric.dataPoints) counts[point.attributes.result] = point.value;
  exporter.reset();
  return counts;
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

describe('STREAM connect token over TLS and WSS', { skip: nativeSkip }, () => {
  for (const scheme of ['tls', 'wss'])
    test(
      `${scheme}: a token is accepted once and its bindings are enforced`,
      { timeout: 60000 },
      async (t) => {
        let actorRef;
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
              async onDispatch(_dispatch, payload) {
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
        builder
          .addStreamNode('gateway')
          .bind(`${scheme}://127.0.0.1:0`)
          .enableActorDispatch()
          .setTlsServer(resolve(CERTS, 'server.crt'), resolve(CERTS, 'server.key'))
          .setAuthenticationAdmission('Login')
          .setConnectTokenVerification(settings)
          .registerSession(SessionFactory);
        class AppModule {}
        Module({
          imports: [nestjs.ZLinkModule.forRoot(builder.build())],
          providers: [Factory, SessionFactory]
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
        await app
          .get(nestjs.ZLINK_ACTOR_MANAGER)
          .getOrCreate(`token-${scheme}`, 'player')
          .inMesh('game')
          .submit();
        actorRef = await app.get(nestjs.ZLINK_ACTOR_MANAGER).find(`token-${scheme}`);

        const valid = issue();
        assert.equal(await login(endpoint, valid, clientId), 'accepted');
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
      }
    );
});
