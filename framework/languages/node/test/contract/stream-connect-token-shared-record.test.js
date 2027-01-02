const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { resolve } = require('node:path');
const { test } = require('node:test');
const { connect: tlsConnect } = require('node:tls');
const { Agent, setGlobalDispatcher } = require('undici');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const connector = require('../../packages/stream-connector/dist');
const nestjs = require('../../packages/nestjs/dist');
const framework = require('../../packages/framework/dist/internal');
const {
  clientId,
  issue,
  nativeSkip,
  settings
} = require('./helpers/stream-connect-token-fixture.cjs');

// 02-udp-transport.md:87,115: the consumption record is one per server instance. A runtime
// that serves the same Spot address and key on a TLS node and a WSS node accepts a token once:
// after the TLS node commits it, the WSS node rejects it as spent.
const CERTS = resolve(__dirname, '../../../../../core/tests/certs/gen');
const CA = readFileSync(resolve(CERTS, 'ca.crt'));
setGlobalDispatcher(new Agent({ connect: { ca: CA } }));

function loginBody(token) {
  return { token: Buffer.from(token).toString('base64'), clientId: clientId.toString() };
}

function tlsLogin(endpoint, token) {
  const request = framework.encodeStreamFrame(
    {
      kind: framework.ZLinkStreamMessageKind.Request,
      codec: framework.ZLinkStreamCodec.Json,
      flags: framework.ZLinkStreamHeaderFlags.HasRequestSeq,
      requestSeq: 1n,
      name: 'Login',
      metadata: new Map()
    },
    Buffer.from(JSON.stringify(loginBody(token)))
  );
  return new Promise((resolveLogin, reject) => {
    const url = new URL(endpoint);
    const socket = tlsConnect({
      host: url.hostname,
      port: Number(url.port),
      ca: CA,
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

async function wssLogin(endpoint, token) {
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint,
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  try {
    await client.connect();
    return await client.request(loginBody(token)).packetName('Login').submit();
  } finally {
    await client.close();
  }
}

test(
  'a token committed on the TLS node is spent on the WSS node of the same runtime',
  { skip: nativeSkip, timeout: 60000 },
  async (t) => {
    const actors = new Map();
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
        const scheme = this.scheme;
        return {
          context,
          async onDispatch(_dispatch, payload) {
            const login = payload.decode();
            const claims = context.connectTokens.tryVerify(
              Buffer.from(login.token, 'base64'),
              BigInt(login.clientId)
            );
            if (!claims) return context.client.reply('rejected').submit();
            await context.actors.bindOrGet(actors.get(scheme));
            return context.client.reply('accepted').submit();
          }
        };
      }
    }
    // Each STREAM node needs its own session type.
    class TlsSessions extends SessionFactory {
      scheme = 'tls';
    }
    class WssSessions extends SessionFactory {
      scheme = 'wss';
    }
    const builder = nestjs
      .zlinkFramework()
      .addLocationStore(createEmptyInMemoryLocationStoreForTesting());
    builder
      .addRouteMesh('game')
      .listen('tcp://127.0.0.1:0')
      .objects()
      .server()
      .addEntrySpot(Entry, 'player')
      .addActorFactory('player', Factory, (f) => f.disableRelocation());
    for (const [scheme, sessions] of [
      ['tls', TlsSessions],
      ['wss', WssSessions]
    ])
      builder
        .addStreamNode(`gateway-${scheme}`)
        .bind(`${scheme}://127.0.0.1:0`)
        .enableActorDispatch()
        .setTlsServer(resolve(CERTS, 'server.crt'), resolve(CERTS, 'server.key'))
        .setAuthenticationAdmission('Login')
        .setConnectTokenVerification(settings)
        .registerSession(sessions);
    class AppModule {}
    Module({
      imports: [nestjs.ZLinkModule.forRoot(builder.build())],
      providers: [Factory, TlsSessions, WssSessions]
    })(AppModule);
    const app = await NestFactory.createApplicationContext(AppModule, {
      logger: false,
      abortOnError: false
    });
    t.after(async () => await app.close());
    const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
    const manager = app.get(nestjs.ZLINK_ACTOR_MANAGER);
    const endpoints = {};
    for (const scheme of ['tls', 'wss']) {
      endpoints[scheme] = runtime.getListenerStatus('stream', `gateway-${scheme}`).endpoint;
      assert.equal(new URL(endpoints[scheme]).protocol, `${scheme}:`);
      await manager.getOrCreate(`shared-${scheme}`, 'player').inMesh('game').submit();
      actors.set(scheme, await manager.find(`shared-${scheme}`));
    }

    const token = issue();
    assert.equal(await tlsLogin(endpoints.tls, token), 'accepted');
    assert.equal(await wssLogin(endpoints.wss, token), 'rejected');
  }
);
