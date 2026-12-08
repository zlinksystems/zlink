const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkManagedStream } = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  DefaultZLinkSessionSendCall,
  DefaultZLinkSessionReplyCall,
  DefaultZLinkBoundSessionSendCall
} = require('../../packages/framework/dist/runtime/streams/session-calls');
const {
  decodeStreamFrame, decodeStreamHeader
} = require('../../packages/framework/dist/runtime/streams/protocol');

class Session {}
const key = new Uint8Array(32).fill(197);
const verification = { enabled: true, key, protocolId: 23n, spotAddress: '127.0.0.1:40100' };

test('UDP bind requires token settings and an encrypted fallback', () => {
  const register = (bind, fallbackEndpoint, connectTokenVerification = verification) =>
    framework.createFrameworkRegistration({
      streamNodes: { udp: {
        bind, fallbackEndpoint, connectTokenVerification, authenticationPacketName: 'Join',
        session: Session
      } }
    }).streamNodes.get('udp');
  assert.equal(register('UDP://127.0.0.1:0', 'wss://example.com:443/play').fallbackEndpoint,
    'wss://example.com:443/play');
  for (const fallback of [undefined, 'tcp://127.0.0.1:123', 'ws://127.0.0.1:123']) {
    assert.throws(() => register('udp://127.0.0.1:0', fallback), { name: 'ZLinkConfigurationException' });
  }
  assert.throws(() => register('udp://127.0.0.1:0', 'tls://127.0.0.1:123', { enabled: false }),
    { name: 'ZLinkConfigurationException' });
  assert.throws(() => register('udp://127.0.0.1', 'tls://127.0.0.1:123'),
    { name: 'ZLinkConfigurationException' });
  assert.throws(() => register('udp://127.0.0.1:0', 'tls://127.0.0.1:123', {
    ...verification, key: key.subarray(0, 31)
  }), (error) => !error.message.includes(Buffer.from(key).toString('hex')));
});

test('session and bound Send accept a byte channel while Request and Reply have no modifier', () => {
  const { ZlinkStreamRequestBuilder } = require('../../packages/stream-connector/dist/Runtime/Calls/ZlinkStreamCallBuilders');
  assert.equal(ZlinkStreamRequestBuilder.prototype.unreliable, undefined);
  assert.equal(new DefaultZLinkSessionReplyCall({}, {}).unreliable, undefined);
  for (const call of [new DefaultZLinkSessionSendCall({}, {}),
    new DefaultZLinkBoundSessionSendCall({}, 'actor', {})]) {
    assert.equal(call.unreliable(0), call);
    assert.equal(call.unreliable(255), call);
    for (const invalid of [-1, 256, 1.5]) assert.throws(() => call.unreliable(invalid), RangeError);
  }
});

test('UDP binding submits the generation immediately after bound', async () => {
  const frames = [];
  const boundPending = deferred();
  let failGeneration = false;
  const stream = new ZLinkManagedStream({
    async submit(_rid, message) {
      const frame = decodeStreamFrame(message.data());
      const name = decodeStreamHeader(frame.header).name;
      frames.push([name, Buffer.from(frame.payload)]);
      if (name === '$zlink.actor.bound') await boundPending.promise;
      if (failGeneration && name === '$zlink.actor.generation') throw new Error('generation failed');
    },
    sendUnreliable(_rid, _channel, _generation, length, body) {
      frames.push(['unreliable', decodeStreamHeader(body.subarray(0, length)).actorSlot]);
      return true;
    }
  }, 'session');
  const announcement = stream.enqueueActorBound(0x1234, 'actor', 0x5678);
  const snapshot = ZLinkBufferMessage.from(encodeStreamFrame(header(0x1234), Buffer.from('{}')));
  try {
    await stream.captureBoundSessionSubmission('actor')(snapshot);
    await stream.captureBoundSessionSubmission('actor', 0, 0x5678)(snapshot);
  } finally {
    snapshot.close();
    boundPending.resolve();
    await announcement;
  }
  assert.deepEqual(frames.map(([name]) => name), [
    '$zlink.actor.bound', '$zlink.actor.generation', 'Snapshot', 'unreliable'
  ]);
  assert.deepEqual(frames[1][1], Buffer.from([1, 0x12, 0x34, 0x56, 0x78]));
  assert.equal(frames[3][1], 0x1234);

  frames.length = 0;
  failGeneration = true;
  await assert.rejects(() => stream.enqueueActorBound(2, 'actor', 1), /generation failed/);
  assert.deepEqual(frames.map(([name]) => name), [
    '$zlink.actor.bound', '$zlink.actor.generation', '$zlink.actor.unbound'
  ]);
});

const { constants } = require('node:os');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  SubmitResult, ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  ZLinkNativeFallbackBoundSession
} = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const { ZLinkStreamSessionRuntime } = require('../../packages/framework/dist/runtime/streams/stream-session-runtime');
const { ZLinkStreamRuntimeManager } = require('../../packages/framework/dist/runtime/streams');
const {
  ZLinkStreamMessageKind, ZLinkStreamCodec, encodeStreamFrame
} = require('../../packages/framework/dist/runtime/streams/protocol');

function header(slot) {
  return { kind: ZLinkStreamMessageKind.Send, codec: ZLinkStreamCodec.Json, flags: 0,
    name: 'Snapshot', metadata: new Map(), actorSlot: slot };
}

test('UDP options precede primary and alternate binds and use the verification settings', async (t) => {
  t.mock.method(
    require('../../packages/framework/dist/runtime/streams/connect-token-opener'),
    'ConnectTokenOpener',
    class FakeOpener {}
  );
  const registration = framework.createFrameworkRegistrationWithBuilder((options) => {
    options.addStreamNode('game')
      .bind('udp://0.0.0.0:40100')
      .setFallbackEndpoint('tls://127.0.0.1:40101')
      .setAuthenticationAdmission('Join')
      .setConnectTokenVerification({ ...verification, previousKey: new Uint8Array(32).fill(89) })
      .registerSession(Session);
  });
  assert.equal(registration.streamNodes.get('game').fallbackEndpoint, 'tls://127.0.0.1:40101');
  const calls = [];
  const stop = new Error('stop after bind');
  const manager = new ZLinkStreamRuntimeManager({
    registration,
    applicationJobQueue: {},
    backendAdapterFactory: {
      createStreamAdapter: () => ({
        createStreamSocket: () => ({
          configureUdp(...args) { calls.push(args); },
          bind(endpoint) { calls.push(endpoint); },
          async dispose() {}
        })
      }),
      createMonitoringAdapter: () => ({ openSocketMonitor() { throw stop; } })
    }
  });
  assert.throws(() => manager.start(), (error) => error === stop);
  await manager.dispose();
  assert.deepEqual(calls, [
    [verification.key, new Uint8Array(32).fill(89), 23n, verification.spotAddress],
    'udp://0.0.0.0:40100', 'tls://127.0.0.1:40101'
  ]);
});

test('unreliable STREAM sends exact header and payload and lowers unsupported connections', async () => {
  const bytes = encodeStreamFrame(header(7), Buffer.from('{}'));
  const frame = ZLinkBufferMessage.from(bytes);
  const received = [];
  const reliable = [];
  let supported = true;
  const stream = new ZLinkManagedStream({
    sendUnreliable(...args) { received.push(args); return supported; },
    async submit(_rid, message) { reliable.push(message.data()); }
  }, 'session');
  try {
    assert.equal((await stream.submitRaw(frame, 0, 3)).status, ZLinkSubmitStatus.Submitted);
    supported = false;
    assert.equal((await stream.submitRaw(frame, 255)).status, ZLinkSubmitStatus.Submitted);
    const { header: wireHeader } = decodeStreamFrame(bytes);
    assert.deepEqual(received, [
      ['session', 0, 3, wireHeader.length, Buffer.from(bytes.subarray(6))],
      ['session', 255, 0, wireHeader.length, Buffer.from(bytes.subarray(6))]
    ]);
    assert.deepEqual(reliable.map((data) => Buffer.from(data)), [Buffer.from(bytes)]);
  } finally {
    frame.close();
  }
});

test('UDP size and closed session results do not submit a reliable frame', async () => {
  const bytes = encodeStreamFrame(header(), new Uint8Array(891));
  const frame = ZLinkBufferMessage.from(bytes);
  let outcome = new ZLinkBackendResultError('submit', SubmitResult.InvalidArgument, constants.errno.EMSGSIZE);
  const stream = new ZLinkManagedStream({
    sendUnreliable() { throw outcome; },
    async submit() { assert.fail('unexpected reliable fallback'); }
  }, 'session');
  try {
    await assert.rejects(() => stream.submitRaw(frame, 1), /exceed the Core size limit/);
    outcome = new ZLinkBackendResultError('submit', SubmitResult.NotConnected, constants.errno.ENOTCONN);
    await assert.rejects(() => stream.submitRaw(frame, 1), /disconnected/);
    outcome = new ZLinkBackendResultError('submit', SubmitResult.InvalidArgument, constants.errno.EINVAL);
    await assert.rejects(() => stream.submitRaw(frame, 1), (error) => error === outcome);
  } finally {
    frame.close();
  }
});

test('cross-node bound session unreliable modifier sends the regular relay payload', async () => {
  const relayed = [];
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {},
    targetProvider: () => ({
      actorRef: {
        actorId: 'actor', meshName: 'mesh', nodeRid: 'actor-node',
        objectGeneration: 1n, bindingGeneration: 1n
      },
      remoteTarget: {
        sessionNodeRid: 'session-node', routerChannelId: 'router',
        targetNodeRid: 'session-node', spotId: 'entry'
      }
    }),
    routedTransport: {
      async submit(...args) {
        relayed.push(args);
        return { status: ZLinkSubmitStatus.Submitted };
      }
    },
    actorId: 'actor',
    remoteActorPacketTargetProvider: () => undefined,
    localActorProvider: () => false,
    flowCreationEnabled: () => false
  });
  await session.send({ position: 1 }).packetName('Snapshot').submit();
  await session.send({ position: 1 }).packetName('Snapshot').unreliable(0).submit();
  assert.equal(relayed.length, 2);
  assert.deepEqual(relayed[0], relayed[1]);
});

test('UDP dispatch rejects stale and unknown generations and uses the same handler for both paths', async () => {
  const handled = [];
  const drops = [];
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime();
  const runtime = new ZLinkStreamSessionRuntime({
    socket: {},
    udpEnabled: true,
    bindingRuntime,
    metrics: { count(name, value, labels) { drops.push([name, value, labels]); } },
    sessionFactory: (context) => ({
      context,
      async onDispatch(dispatch, payload) { handled.push([dispatch, payload.decode()]); }
    })
  }, 'session');
  const session = await runtime.session;
  const actor = { actorId: 'actor' };
  session.context.bindLocal(actor, 'token', 3, 1);
  function dispatch(slot, packetId, unreliable) {
    return new Promise((resolve) => {
      runtime.enqueuePacket(
        ZLinkBufferMessage.from(Buffer.from(JSON.stringify({ packetId }))),
        header(slot),
        { close: resolve },
        undefined, undefined, undefined, unreliable
      );
    });
  }
  await dispatch(3, 'stale-slot', { channel: 2, sequence: 3, bindingGeneration: 2 });
  await dispatch(4, 'unknown-slot', { channel: 2, sequence: 4, bindingGeneration: 1 });
  await dispatch(undefined, 'stale-session', { channel: 2, sequence: 5, bindingGeneration: 1 });
  await dispatch(3, 'udp-bound', { channel: 2, sequence: 6, bindingGeneration: 1 });
  await dispatch(3, 'reliable-bound');
  await dispatch(undefined, 'udp-unbound', { channel: 0, sequence: 1, bindingGeneration: 0 });
  assert.deepEqual(drops, Array(3).fill([
    'zlink.stream.unreliable.dropped', 1, { reason: 'stale_binding' }
  ]));
  assert.deepEqual(handled.map(([, { packetId }]) => packetId), [
    'udp-bound', 'reliable-bound', 'udp-unbound'
  ]);
  assert.equal(handled[0][0].actor, actor);
  assert.equal(handled[1][0].actor, actor);
  assert.equal(handled[2][0].actor, undefined);
  for (const [dispatch] of handled) {
    assert.equal('unreliable' in dispatch, false);
  }
  assert.equal(runtime.stream.shutdownTransportClosed, false);
});

test('local bound Send uses the generation announced by its binding', async () => {
  const { guardStateLaneCompletion } = require('../../packages/framework/dist/runtime/execution/state-lane');
  const { ZLinkBoundSessionService } = require('../../packages/framework/dist/runtime/streams/bound-session-service');
  const { ZLinkStreamFrameMessageFactory } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
  const controls = [];
  const datagrams = [];
  const stream = new ZLinkManagedStream({
    async submit(_rid, message) {
      const frame = decodeStreamFrame(message.data());
      controls.push([decodeStreamHeader(frame.header).name, Buffer.from(frame.payload)]);
    },
    sendUnreliable(_rid, channel, generation, headerLength, body) {
      datagrams.push([channel, generation, decodeStreamHeader(body.subarray(0, headerLength)).actorSlot]);
      return true;
    }
  }, 'session');
  const context = {
    routingId: 'session',
    stream,
    actorSlotControls: {
      udpEnabled: true,
      enqueueBound: (...args) =>
        guardStateLaneCompletion(stream.enqueueActorBound(...args), 'binding transport completion'),
      enqueueUnbound: stream.enqueueActorUnbound.bind(stream)
    },
    bindLocal(_actor, _token, slot, generation) {
      this.slot = slot;
      this.generation = generation;
    },
    unbindLocal() {
      this.slot = undefined;
      this.generation = undefined;
    },
    udpBindingGenerationForSlot(slot) {
      return this.slot === slot ? this.generation : undefined;
    }
  };
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const service = new ZLinkBoundSessionService(
    routes, new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false }), {}
  );
  await routes.bind(context, actor, 'first');
  await service.submitLocalBoundSession('actor', {}, 'Snapshot', new Map(), undefined, 0);
  await routes.unbind('actor', context, 'first');
  await routes.bind(context, actor, 'second');
  await service.submitLocalBoundSession('actor', {}, 'Snapshot', new Map(), undefined, 255);
  assert.deepEqual(controls.map(([name]) => name), [
    '$zlink.actor.bound', '$zlink.actor.generation', '$zlink.actor.unbound',
    '$zlink.actor.bound', '$zlink.actor.generation'
  ]);
  assert.deepEqual(controls[1][1], Buffer.from([1, 0, 1, 0, 1]));
  assert.deepEqual(controls[4][1], Buffer.from([1, 0, 2, 0, 1]));
  assert.deepEqual(datagrams, [[0, 1, 1], [255, 1, 2]]);
});

test('bound session without local egress lowers unreliable Send to its regular relay', async () => {
  const { ZLinkBoundSessionService } = require('../../packages/framework/dist/runtime/streams/bound-session-service');
  const { ZLinkStreamFrameMessageFactory } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
  const relayed = [];
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  await routes.bind({
    bindLocal() {},
    udpBindingGenerationForSlot: () => 0,
    stream: {
      async submitRaw(_frame, channel) {
        assert.equal(channel, 0);
        return { status: ZLinkSubmitStatus.TargetNotFound };
      }
    }
  }, actor, 'current');
  const service = new ZLinkBoundSessionService(
    routes, new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false }),
    { transport: { async send(actorId, frame, options) {
      relayed.push([actorId, Buffer.from(frame.data()), options]);
      return { status: ZLinkSubmitStatus.Submitted };
    } } }
  );
  const metadata = new Map([['match', 'one']]);
  await service.sendBoundSession('actor', { position: 1 }, 'Snapshot', metadata);
  assert.equal((await service.sendBoundSession(
    'actor', { position: 1 }, 'Snapshot', metadata, undefined, 0
  )).status, ZLinkSubmitStatus.Submitted);
  assert.equal(relayed.length, 2);
  assert.deepEqual(relayed[1], relayed[0]);
  assert.equal(relayed[1][2].bindingToken, 'current');
});

test('same-node bound session without local egress lowers unreliable Send to native Send', async () => {
  const native = [];
  let localStatus = ZLinkSubmitStatus.TargetNotFound;
  const actorRef = { actorId: 'actor', nodeRid: 'node', objectGeneration: 1n, bindingGeneration: 1n };
  const node = {};
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {
      async submitLocalBoundSession(_actorId, _message, _name, _metadata, _signal, channel) {
        assert.equal(channel, 0);
        return { status: localStatus };
      },
      async sendNativeBoundSession(...args) {
        native.push(args);
        return { status: ZLinkSubmitStatus.Submitted };
      }
    },
    targetProvider: () => ({ actorRef }),
    nativeActorNodeProvider: () => node,
    localActorProvider: () => true,
    actorId: 'actor',
    flowCreationEnabled: () => false
  });
  const send = () => session.send({ position: 1 }).packetName('Snapshot');
  await send().submit();
  await send().unreliable(0).submit();
  assert.equal(native.length, 2);
  assert.deepEqual(native[1], native[0]);
  localStatus = ZLinkSubmitStatus.Submitted;
  await send().unreliable(0).submit();
  assert.equal(native.length, 2);
});

test('BindingEnd retires a slot even if generation announcement and its cleanup fail', async () => {
  const generation = deferred();
  const ended = deferred();
  const sent = [];
  let unboundAttempts = 0;
  const stream = new ZLinkManagedStream({
    async submit(_rid, frame) {
      const name = decodeStreamHeader(decodeStreamFrame(frame.data()).header).name;
      if (name === '$zlink.actor.generation') throw await generation.promise;
      if (name === '$zlink.actor.unbound' && ++unboundAttempts === 1) throw new Error('cleanup failed');
      sent.push(name);
    }
  }, 'session');
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const context = {
    routingId: 'session',
    actorSlotControls: {
      udpEnabled: true,
      enqueueBound: stream.enqueueActorBound.bind(stream),
      enqueueUnbound: stream.enqueueActorUnbound.bind(stream)
    },
    bindLocal() {},
    unbindLocal() { ended.resolve(); }
  };
  await routes.bind(context, actor, 'binding');
  const unbind = routes.unbind('actor', context, 'binding');
  await ended.promise;
  generation.resolve(new Error('generation failed'));
  await unbind;
  assert.deepEqual(sent, ['$zlink.actor.bound', '$zlink.actor.unbound']);
  assert.equal(unboundAttempts, 2);
});
