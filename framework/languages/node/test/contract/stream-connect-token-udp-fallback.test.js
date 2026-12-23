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
  const receivedPackets = [];
  const snapshots = [];
  const unreliableDrops = [];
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

    async onDispatch(dispatch, payload) {
      if (dispatch.packetName === 'Snapshot') {
        snapshots.push(this.context.routingId);
        return;
      }
      const attempt = attempts.get(this.context.routingId);
      const login = payload.decode();
      assert.notEqual(login.token, undefined);
      const claims = this.context.connectTokens.tryVerify(
        Buffer.from(login.token, 'base64'),
        BigInt(login.clientId)
      );
      attempt.verified = claims !== undefined;
      attempt.verifiedToken.resolve();
      if (attempt.holdAuthentication) await attempt.resumeAuthentication.promise;
      if (!claims || attempt.failure === 'rejected' || attempt.holdAuthentication) return;
      await this.context.actors.bind(actor(this.context.routingId));
      if (attempt.failure === 'handler') throw new Error('handler failed');
    }
  }

  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder
      .addStreamNode('spot')
      .bind(endpoints.udp)
      .setFallbackEndpoint(endpoints.tls)
      .setTlsServer('certificate.pem', 'key.pem')
      .setAuthenticationAdmission('Login', 1)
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
        if (name === 'zlink.stream.unreliable.dropped') unreliableDrops.push(attributes.reason);
      }
    },
    backendAdapterFactory: {
      createStreamAdapter: () => ({
        createStreamSocket: () => ({
          setTlsServer() {},
          bind(endpoint) {
            boundEndpoints.add(endpoint);
          },
          recvPacket(packet) {
            const received = packets.shift();
            if (received === undefined) return false;
            const { routingId, frame, udpInfo, done } = received;
            const { header, payload } = framework.decodeStreamFrame(frame);
            Object.assign(packet, {
              routingId, header: Message.from(header), body: Message.from(payload),
              unreliable: udpInfo?.unreliable === 1 ? {
                channel: udpInfo.channel,
                sequence: udpInfo.sequence,
                bindingGeneration: udpInfo.bindingGeneration
              } : undefined,
              done
            });
            receivedPackets.push([routingId, packet.unreliable]);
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
  t.after(async () => {
    for (const attempt of attempts.values()) attempt.resumeAuthentication.resolve();
    await manager.dispose();
  });
  manager.start();

  async function connect(transport, failure) {
    assert.ok(boundEndpoints.has(endpoints[transport]));
    const routingId = `peer-${++nextRoutingId}`;
    const attempt = {
      connected: deferred(), disconnected: deferred(), verifiedToken: deferred(),
      resumeAuthentication: deferred(), failure
    };
    attempts.set(routingId, attempt);
    const event = { routingId, localAddr: endpoints[transport], value: 0 };
    monitorHandler({
      ...event,
      nativeEvent: framework.ZLinkSocketNativeEventType.ConnectionReady,
      readyEdge: true
    });
    await attempt.connected.promise;
    let sequence = 0;
    function receive(header, body, bindingGeneration) {
      const done = deferred();
      const udpInfo = transport === 'udp'
        ? bindingGeneration !== undefined
          ? { unreliable: 1, channel: 3, sequence: ++sequence, bindingGeneration }
          : { unreliable: 0, channel: 0, sequence: 0, bindingGeneration: 0 }
        : undefined;
      packets.push({
        routingId,
        frame: framework.encodeStreamFrame({
          codec: framework.ZLinkStreamCodec.Json,
          metadata: new Map(),
          flags: 0,
          ...header
        }, Buffer.from(JSON.stringify(body))),
        udpInfo,
        done
      });
      wakeReader?.();
      return done.promise;
    }
    return {
      routingId,
      snapshot() {
        return receive({ kind: framework.ZLinkStreamMessageKind.Send, name: 'Snapshot' }, {}, transport === 'udp' ? 0 : undefined);
      },
      sendUnreliable(name, bindingGeneration) {
        assert.equal(transport, 'udp');
        return receive({ kind: framework.ZLinkStreamMessageKind.Send, name }, {}, bindingGeneration);
      },
      reserved: attempt.verifiedToken.promise,
      resumeAuthentication: attempt.resumeAuthentication.resolve,
      async authenticate(bytes = token, { hold = false } = {}) {
        attempt.holdAuthentication = hold;
        // Authentication uses the first reliable STREAM request.
        await receive({
          kind: framework.ZLinkStreamMessageKind.Request,
          flags: framework.ZLinkStreamHeaderFlags.HasRequestSeq,
          name: 'Login',
          requestSeq: 1n
        }, {
          token: bytes.toString('base64'), clientId: clientId.toString()
        });
        const expectedError =
          failure === 'handler' ? /handler failed/ : failure === 'bind' ? /bind failed/ : undefined;
        if (expectedError === undefined) assert.deepEqual(dispatchErrors, []);
        else assert.match(dispatchErrors.shift()?.message ?? '', expectedError);
        return attempt.verified;
      },
      disconnect() {
        monitorHandler({
          ...event,
          nativeEvent: framework.ZLinkSocketNativeEventType.Disconnected
        });
        return attempt.disconnected.promise;
      }
    };
  }

  return {
    connect,
    token,
    validations,
    receivedPackets,
    snapshots,
    unreliableDrops,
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
      const { connect, token, validations, receivedPackets, snapshots, unreliableDrops } =
        createFixture(t);
      const original = await connect(first);
      const fallback = await connect(second);
      await original.snapshot();
      await fallback.snapshot();
      const udpInfo = { channel: 3, sequence: 1, bindingGeneration: 0 };
      assert.deepEqual(receivedPackets, [
        [original.routingId, first === 'udp' ? udpInfo : undefined],
        [fallback.routingId, second === 'udp' ? udpInfo : undefined]
      ]);
      // UDP sends the snapshot unreliably, so it is dropped until the connection authenticates.
      const reliable = first === 'udp' ? fallback : original;
      assert.deepEqual(snapshots, [reliable.routingId]);
      assert.deepEqual(unreliableDrops, ['stale_binding']);
      assert.equal(await original.authenticate(), true);
      await original.snapshot();
      assert.deepEqual(snapshots, [reliable.routingId, original.routingId]);
      assert.equal(await fallback.authenticate(), false);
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
      const pendingLogin = loser.authenticate(undefined, { hold: true });
      await loser.reserved;
      assert.equal(fixture.openCount, 1);
      assert.deepEqual(validations, ['accepted']);
      const disconnected = loser.disconnect();
      try {
        assert.equal(await winner.authenticate(), true);
        assert.equal(fixture.openCount, 2);
        assert.deepEqual(validations, ['accepted', 'accepted']);
      } finally {
        loser.resumeAuthentication();
        await Promise.all([pendingLogin, disconnected]);
      }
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

test('unreliable authentication and admission names cannot consume authentication capacity', { timeout: 5000 }, async (t) => {
  const { connect, validations, unreliableDrops } = createFixture(t);
  const udp = await connect('udp');
  for (let i = 0; i < 3; ++i) {
    await udp.sendUnreliable('Login', i);
    await udp.sendUnreliable('$zlink.admission.enqueue', i);
  }
  assert.equal(await (await connect('tls')).authenticate(), true);
  assert.deepEqual(unreliableDrops, Array(6).fill('invalid_kind'));
  assert.deepEqual(validations, ['accepted']);
});
