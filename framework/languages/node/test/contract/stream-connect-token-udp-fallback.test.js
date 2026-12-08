const assert = require('node:assert/strict');
const { test } = require('node:test');
const { Message } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');
const tokenOpener = require('../../packages/framework/dist/runtime/streams/connect-token-opener');
const deferred = require('./helpers/deferred.cjs');
const { actor, clientId, settings } = require('./helpers/stream-connect-token-fixture.cjs');

const endpoints = {
  udp: 'udp://127.0.0.1:34600',
  tls: 'tls://127.0.0.1:34601'
};

function createFixture(t) {
  const token = Buffer.alloc(2048, 23);
  const attempts = new Map();
  const boundEndpoints = new Set();
  const packets = [];
  const validations = [];
  let openCount = 0;
  const dispatchErrors = [];
  let monitorHandler;
  let wakeReader;
  let nextRoutingId = 0;

  t.mock.method(Date, 'now', () => 1_800_000_000_000);
  t.mock.method(tokenOpener, 'ConnectTokenOpener', function () {
    return {
      open(bytes) {
        openCount += 1;
        if (!bytes.subarray(37, 1085).equals(token.subarray(37, 1085))) return undefined;
        return {
          clientId,
          spotAddress: settings.spotAddress,
          issuedAt: 1_800_000_000n,
          expiresAt: 1_800_000_030n,
          applicationData: Buffer.alloc(0)
        };
      }
    };
  });

  class LoginSession {
    constructor(context) {
      this.context = context;
    }

    onConnected() {
      attempts.get(this.context.routingId).connected.resolve();
    }

    onDisconnected() {
      attempts.get(this.context.routingId).disconnected.resolve();
    }

    async onDispatch(_dispatch, payload) {
      const attempt = attempts.get(this.context.routingId);
      const login = payload.decode();
      const claims = this.context.connectTokens.tryVerify(
        Buffer.from(login.token, 'base64'),
        BigInt(login.clientId)
      );
      attempt.verified = claims !== undefined;
      if (!claims || attempt.failure === 'rejected') return;
      await this.context.actors.bind(actor(this.context.routingId));
      if (attempt.failure === 'handler') throw new Error('handler failed');
    }
  }

  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder
      .addStreamNode('spot')
      .bind(endpoints.udp)
      .setFallbackEndpoint(endpoints.tls)
      .setAuthenticationAdmission('Login')
      .setConnectTokenVerification(settings)
      .registerSession(LoginSession);
  });
  const manager = new ZLinkStreamRuntimeManager({
    registration,
    bindingRuntime: new framework.ZLinkStreamBindingRuntime(),
    dispatchErrors: {
      flow: { flowCreationEnabled: () => false, accepts: () => false },
      report(report) {
        dispatchErrors.push(report.error);
      }
    },
    metrics: {
      registerAuthenticationAdmission() {},
      change() {},
      count(name, _value, attributes) {
        if (name === 'zlink.stream.connect_token.validations') validations.push(attributes.result);
      }
    },
    backendAdapterFactory: {
      createStreamAdapter: () => ({
        createStreamSocket: () => ({
          configureUdp() {},
          bind(endpoint) {
            boundEndpoints.add(endpoint);
          },
          recvPacket(packet) {
            const received = packets.shift();
            if (received === undefined) return false;
            Object.assign(packet, received);
            return true;
          },
          async bindActor(routingId) {
            if (attempts.get(routingId).failure === 'bind') throw new Error('bind failed');
          },
          async unbindActor() {},
          async submit() {},
          disconnectPeer() {},
          async dispose() {}
        }),
        createStreamPacket: () => ({
          close() {
            this.header?.close();
            this.body?.close();
            this.done?.resolve();
            this.done = undefined;
          }
        }),
        createReadablePoller: () => ({
          wait: () => packets.length > 0,
          waitForReadable(signal) {
            if (signal.aborted) return Promise.resolve(false);
            if (packets.length > 0) return Promise.resolve(true);
            return new Promise((resolve) => {
              wakeReader = () => {
                signal.removeEventListener('abort', wakeReader);
                wakeReader = undefined;
                resolve(!signal.aborted);
              };
              signal.addEventListener('abort', wakeReader, { once: true });
            });
          },
          wake() {
            wakeReader?.();
          },
          markDrained() {},
          dispose() {}
        })
      }),
      createMonitoringAdapter: () => ({
        openSocketMonitor: () => ({
          onEvent(handler) {
            monitorHandler = handler;
          },
          drain() {
            return 0;
          },
          async dispose() {}
        })
      })
    }
  });
  t.after(() => manager.dispose());
  manager.start();

  async function connect(transport, failure) {
    assert.ok(boundEndpoints.has(endpoints[transport]));
    const routingId = `peer-${++nextRoutingId}`;
    const attempt = { connected: deferred(), disconnected: deferred(), failure };
    attempts.set(routingId, attempt);
    const event = { routingId, localAddr: endpoints[transport], value: 0 };
    monitorHandler({
      ...event,
      nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true
    });
    await attempt.connected.promise;
    return {
      async authenticate(bytes = token) {
        const done = deferred();
        packets.push({
          routingId,
          header: Message.from(
            framework.encodeStreamHeader({
              kind: framework.ZLinkStreamMessageKind.Request,
              codec: framework.ZLinkStreamCodec.Json,
              flags: framework.ZLinkStreamHeaderFlags.HasRequestSeq,
              name: 'Login',
              requestSeq: 1n,
              metadata: new Map()
            })
          ),
          body: Message.from(
            Buffer.from(
              JSON.stringify({
                token: bytes.toString('base64'),
                clientId: clientId.toString()
              })
            )
          ),
          done
        });
        wakeReader?.();
        await done.promise;
        const expectedError =
          failure === 'handler' ? /handler failed/ : failure === 'bind' ? /bind failed/ : undefined;
        if (expectedError === undefined) assert.deepEqual(dispatchErrors, []);
        else assert.match(dispatchErrors.shift()?.message ?? '', expectedError);
        return attempt.verified;
      },
      async disconnect() {
        monitorHandler({
          ...event,
          nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected
        });
        await attempt.disconnected.promise;
      }
    };
  }

  return {
    connect,
    token,
    validations,
    get openCount() {
      return openCount;
    }
  };
}

for (const [first, second] of [
  ['udp', 'tls'],
  ['tls', 'udp']
]) {
  test(
    `a token committed through ${first} is spent through ${second}`,
    { timeout: 5000 },
    async (t) => {
      const { connect, token, validations } = createFixture(t);
      assert.equal(await (await connect(first)).authenticate(), true);
      assert.equal(await (await connect(second)).authenticate(), false);
      const altered = Buffer.from(token);
      altered[1085] ^= 1;
      assert.equal(await (await connect(second)).authenticate(altered), false);
      assert.deepEqual(validations, ['accepted', 'spent', 'spent']);
    }
  );

  test(
    `when both transports connect, ${first} can authenticate after closing ${second}`,
    {
      timeout: 5000
    },
    async (t) => {
      const fixture = createFixture(t);
      const { connect, validations } = fixture;
      const winner = await connect(first);
      const loser = await connect(second);
      await loser.disconnect();
      assert.equal(fixture.openCount, 0);
      assert.deepEqual(validations, []);
      assert.equal(await winner.authenticate(), true);
      assert.equal(fixture.openCount, 1);
      assert.deepEqual(validations, ['accepted']);
    }
  );
}

for (const failure of ['rejected', 'handler', 'bind']) {
  test(
    `UDP authentication releases the token after ${failure}, allowing TLS authentication`,
    { timeout: 5000 },
    async (t) => {
      const { connect, validations } = createFixture(t);
      assert.equal(await (await connect('udp', failure)).authenticate(), true);
      assert.equal(await (await connect('tls')).authenticate(), true);
      assert.deepEqual(validations, ['accepted', 'accepted']);
    }
  );
}
