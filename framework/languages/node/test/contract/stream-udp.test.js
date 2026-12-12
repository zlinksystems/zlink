const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const framework = require('../../packages/framework/dist/internal');
const { METRIC_NAMES } = require('../../packages/framework/dist/runtime/diagnostics/runtime-metrics');
const { ZLinkFrameworkErrorKind, ZLinkFrameworkException } = require('../../packages/framework/dist');
const { ZLinkManagedStream, submitStreamRaw } = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  DefaultZLinkSessionSendCall,
  DefaultZLinkSessionReplyCall,
  DefaultZLinkBoundSessionSendCall
} = require('../../packages/framework/dist/runtime/streams/session-calls');
const {
  decodeStreamFrame, decodeStreamHeader, encodeActorGenerationFrame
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
  const ipv6 = register('UDP://[2001:DB8::1]:040100', 'WSS://Example.COM:00443/play/');
  assert.equal(ipv6.bind, 'udp://[2001:db8::1]:40100');
  assert.equal(ipv6.bindHost, '2001:db8::1');
  assert.equal(ipv6.port, 40100);
  assert.equal(ipv6.fallbackEndpoint, 'wss://example.com:443/play');
  for (const fallback of [undefined, 'tcp://127.0.0.1:123', 'ws://127.0.0.1:123',
    'wss://user@example.com:443/play', 'wss://example.com:443/play?ticket', 'tls://[::1]:0',
    'tls://[::1]:65536']) {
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
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  const announcement = stream.enqueueActorBound(0x1234, 'actor', 0x5678);
  const snapshot = ZLinkBufferMessage.from(encodeStreamFrame(header(0x1234), Buffer.from('{}')));
  try {
    await stream.captureBoundSessionSubmission('actor')(snapshot);
    const slot = { actorSlot: 0x1234, context: { udpBindingGenerationForSlot: () => 0x5678 } };
    const submit = stream.captureBoundActorSubmission('actor',
      (frame) => stream.submitUnreliableFrame(frame, 0, slot));
    await submit({ header: header(), payload: Buffer.from('{}') });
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

test('unreliable STREAM sends exact header and payload and never lowers an unsupported connection to reliable', async () => {
  const frame = { header: header(), payload: Buffer.from('{}') };
  const bytes = encodeStreamFrame(frame.header, frame.payload);
  const received = [];
  const reliable = [];
  let supported = true;
  const stream = new ZLinkManagedStream({
    sendUnreliable(rid, channel, generation, headerLength, body) {
      received.push([rid, channel, generation, headerLength, Buffer.from(body)]);
      return supported;
    },
    async submit(_rid, message) { reliable.push(message.data()); }
  }, 'session');
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  assert.equal((await stream.submitUnreliableFrame(frame, 0)).status, ZLinkSubmitStatus.Submitted);
  supported = false;
  await assert.rejects(() => stream.submitUnreliableFrame(frame, 255), (error) =>
    error.cause?.result === SubmitResult.NotSupported
  );
  const { header: wireHeader } = decodeStreamFrame(bytes);
  assert.deepEqual(received, [
    ['session', 0, 0, wireHeader.length, Buffer.from(bytes.subarray(6))],
    ['session', 255, 0, wireHeader.length, Buffer.from(bytes.subarray(6))]
  ]);
  assert.deepEqual(reliable, []);
});

test('unreliable STREAM classifies Core errors like reliable STREAM without a fallback', async () => {
  const frame = { header: header(), payload: new Uint8Array(891) };
  const reliableFrame = ZLinkBufferMessage.from(encodeStreamFrame(frame.header, frame.payload));
  let outcome;
  let reliableAttempts = 0;
  const socket = {
    sendUnreliable() { throw outcome; },
    async submit() { ++reliableAttempts; throw outcome; }
  };
  const stream = new ZLinkManagedStream(socket, 'session');
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  try {
    for (const [result, errno, status] of [
      [SubmitResult.NotConnected, constants.errno.ENOTCONN, ZLinkSubmitStatus.RouteNotConnected],
      [SubmitResult.Terminated, undefined, ZLinkSubmitStatus.Shutdown]
    ]) {
      outcome = new ZLinkBackendResultError('submit', result, errno);
      assert.deepEqual(await stream.submitUnreliableFrame(frame, 1), { status });
    }
    for (const [result, errno] of [
      [SubmitResult.InvalidArgument, constants.errno.EMSGSIZE],
      [SubmitResult.InvalidArgument, constants.errno.EINVAL],
      [SubmitResult.InvalidHandle, constants.errno.EFAULT]
    ]) {
      outcome = new ZLinkBackendResultError('submit', result, errno);
      const reliable = await submitStreamRaw(socket, 'session', reliableFrame).catch((error) => error);
      await assert.rejects(() => stream.submitUnreliableFrame(frame, 1), {
        name: reliable.name, kind: reliable.kind, message: reliable.message
      });
    }
    assert.equal(reliableAttempts, 3);
  } finally {
    reliableFrame.close();
  }
});

test('Node STREAM adapter translates binding submit errors for unreliable sends', async () => {
  const { wrapSocket } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
  const { zlink } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
  const socket = wrapSocket({
    recvPacket() {},
    sendUnreliable() {
      throw new zlink.SubmitError(zlink.SubmitResult.NotConnected, constants.errno.ENOTCONN);
    },
    close() {}
  });
  const stream = new ZLinkManagedStream(socket, zlink.RoutingId.from(Buffer.from([1])));
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  const frame = { header: header(), payload: new Uint8Array() };
  try {
    assert.deepEqual(await stream.submitUnreliableFrame(frame, 0), { status: ZLinkSubmitStatus.RouteNotConnected });
  } finally {
    await socket.dispose();
  }
});

test('oversized unreliable Send preserves the Core error for session and bound session', async (t) => {
  const { wrapSocket } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
  const { zlink } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
  const { ZLinkFrameworkErrorKind, ZLinkFrameworkException } = require('../../packages/framework/dist');
  const { ZLinkBoundSessionService } = require('../../packages/framework/dist/runtime/streams/bound-session-service');
  const { ZLinkStreamFrameMessageFactory } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
  const failure = new zlink.SubmitError(zlink.SubmitResult.InvalidArgument, constants.errno.EMSGSIZE);
  const sendUnreliable = t.mock.fn((_rid, _channel, _generation, _headerLength, body) => {
    assert.ok(body.byteLength > 890);
    throw failure;
  });
  const send = t.mock.fn();
  const socket = wrapSocket({ recvPacket() {}, sendUnreliable, send, close() {} });
  t.after(() => socket.dispose());

  const routingId = zlink.RoutingId.from(Buffer.from([1]));
  const stream = new ZLinkManagedStream(socket, routingId);
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  const frames = new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false });
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const service = new ZLinkBoundSessionService(routes, frames, {});
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  await routes.bind({
    routingId,
    stream,
    actorSlotControls: { async enqueueBound() {} },
    bindLocal() {},
    udpBindingGenerationForSlot: () => 1
  }, actor, 'binding');

  const message = { value: 'x'.repeat(891) };
  for (const [name, call] of [
    ['session', new DefaultZLinkSessionSendCall({
      stream, createJsonSendFrame: frames.createJsonSendFrame.bind(frames)
    }, message)],
    ['bound session', new DefaultZLinkBoundSessionSendCall(service, actor.actorId, message)]
  ]) {
    await t.test(name, async () => {
      const attempts = sendUnreliable.mock.callCount();
      await assert.rejects(() => call.packetName('Snapshot').unreliable(0).submit(), (error) => {
        assert.ok(error instanceof ZLinkFrameworkException);
        assert.equal(error.kind, ZLinkFrameworkErrorKind.InvalidOperation);
        assert.ok(error.cause instanceof ZLinkBackendResultError);
        assert.equal(error.cause.result, SubmitResult.InvalidArgument);
        assert.equal(error.cause.nativeErrno, constants.errno.EMSGSIZE);
        assert.equal(error.cause.cause, failure);
        return true;
      });
      assert.equal(sendUnreliable.mock.callCount(), attempts + 1);
      assert.equal(send.mock.callCount(), 0);
    });
  }
});

test('real addon submit failure preserves the Core result and errno in the public cause', async (t) => {
  // The installed addon has no UDP send, so this drives the real addon submit path
  // (STREAM send with a 1-byte routing id: Core INVALID_ARGUMENT + EINVAL) through the
  // same adapter and Framework conversion that unreliable sends use.
  const { wrapSocket } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
  const { zlink } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
  const { ZLinkFrameworkErrorKind, ZLinkFrameworkException } = require('../../packages/framework/dist');
  const context = zlink.createContext();
  const socket = wrapSocket(zlink.createStreamSocket(context));
  t.after(async () => { await socket.dispose(); context.close(); });
  const frame = ZLinkBufferMessage.from(new Uint8Array(5));
  await assert.rejects(
    () => submitStreamRaw(socket, zlink.RoutingId.from(Buffer.from([1])), frame),
    (error) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.InvalidOperation);
      assert.ok(error.cause instanceof ZLinkBackendResultError);
      assert.equal(error.cause.result, SubmitResult.InvalidArgument);
      assert.equal(error.cause.nativeErrno, constants.errno.EINVAL);
      assert.ok(error.cause.cause instanceof zlink.SubmitError);
      return true;
    }
  );
});

test('reliable STREAM submission completes without an extra promise turn', async () => {
  const order = [];
  const socket = { submit: () => Promise.resolve() };
  const stream = new ZLinkManagedStream(socket, 'session');
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  await Promise.all([
    stream.submitRaw(undefined).then(() => order.push('managed')),
    submitStreamRaw(socket, 'session', undefined).then(() => order.push('direct'))
  ]);
  assert.deepEqual(order, ['managed', 'direct']);
});

test('Actor generation encoder rejects zero and out-of-range wire fields', () => {
  for (const invalid of [0, -1, 1.5, 65536]) {
    assert.throws(() => encodeActorGenerationFrame(invalid, 1));
    assert.throws(() => encodeActorGenerationFrame(1, invalid));
  }
});

test('TCP binding submits bound, generation 1, and unbound on the reliable path', async () => {
  const frames = [];
  const stream = new ZLinkManagedStream({
    async submit(_rid, message) {
      const frame = decodeStreamFrame(message.data());
      frames.push([decodeStreamHeader(frame.header).name, Buffer.from(frame.payload)]);
    }
  }, 'tcp-session');
  stream.updateAddresses('tcp://127.0.0.1:1', 'peer');
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const context = {
    routingId: 'tcp-session',
    actorSlotControls: {
      enqueueBound: stream.enqueueActorBound.bind(stream),
      enqueueUnbound: stream.enqueueActorUnbound.bind(stream)
    },
    bindLocal() {},
    unbindLocal() {}
  };
  await routes.bind(context, actor, 'binding');
  await routes.unbind('actor', context, 'binding');
  assert.deepEqual(frames.map(([name]) => name), [
    '$zlink.actor.bound', '$zlink.actor.generation', '$zlink.actor.unbound'
  ]);
  assert.deepEqual(frames[1][1], Buffer.from([1, 0, 1, 0, 1]));
});

test('cross-node bound session bypasses the stale local route and preserves its channel', async () => {
  const native = [];
  const node = {};
  let localSubmissions = 0;
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {
      async submitLocalBoundSession() {
        localSubmissions++;
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async sendNativeBoundSession(...args) {
        native.push(args);
        return { status: ZLinkSubmitStatus.Submitted };
      }
    },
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
    nativeActorNodeProvider: () => node,
    actorId: 'actor',
    localActorProvider: () => true,
    flowCreationEnabled: () => false
  });
  await session.send({ position: 1 }).packetName('Snapshot').submit();
  await session.send({ position: 1 }).packetName('Snapshot').unreliable(0).submit();
  assert.equal(localSubmissions, 0);
  assert.equal(native.length, 2);
  assert.equal(native[0][0], node);
  assert.equal(native[0][1].bindingGeneration, 1n);
  assert.equal(native[0].at(-1), undefined);
  assert.deepEqual(native[1], [...native[0].slice(0, -1), 0]);
});
test('UDP dispatch rejects stale and unknown generations and uses the same handler for both paths', async () => {
  const handled = [];
  const drops = [];
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime();
  const runtime = new ZLinkStreamSessionRuntime({
    socket: {},
    bindingRuntime,
    metrics: {
      change() {},
      count(name, value, labels) {
        if (name === METRIC_NAMES.StreamUnreliableDrops) drops.push([name, value, labels]);
      }
    },
    sessionFactory: (context) => ({
      context,
      async onDispatch(dispatch, payload) { handled.push([dispatch, payload.decode()]); }
    })
  }, 'session');
  runtime.enqueueConnected('udp://local', 'udp://peer');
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
    METRIC_NAMES.StreamUnreliableDrops, 1, { reason: 'stale_binding' }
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
  await runtime.dispose();
});

test('same-node native binding sends unreliably with its announced generation', async (t) => {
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
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  const context = {
    routingId: 'session',
    stream,
    actorSlotControls: {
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
  const actorRef = { actorId: 'actor', nodeRid: 'node', bindingGeneration: 1n };
  const actor = { actorId: actorRef.actorId, ref: actorRef };
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const service = new ZLinkBoundSessionService(
    routes, new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false }), {}
  );
  const native = t.mock.fn();
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: service,
    targetProvider: () => ({ actorRef, remoteTarget: { sessionNodeRid: actorRef.nodeRid } }),
    nativeActorNodeProvider: () => ({ sendActorBoundSession: native }),
    localActorProvider: () => true,
    actorId: actor.actorId,
    flowCreationEnabled: () => false
  });
  await routes.bind(context, actor, 'first');
  await session.send({}).packetName('Snapshot').unreliable(0).submit();
  await routes.unbind('actor', context, 'first');
  await routes.bind(context, actor, 'second');
  await session.send({}).packetName('Snapshot').unreliable(255).submit();
  assert.equal(native.mock.callCount(), 0);
  assert.deepEqual(controls.map(([name]) => name), [
    '$zlink.actor.bound', '$zlink.actor.generation', '$zlink.actor.unbound',
    '$zlink.actor.bound', '$zlink.actor.generation'
  ]);
  assert.deepEqual(controls[1][1], Buffer.from([1, 0, 1, 0, 1]));
  assert.deepEqual(controls[4][1], Buffer.from([1, 0, 2, 0, 1]));
  assert.deepEqual(datagrams, [[0, 1, 1], [255, 1, 2]]);
});

async function assertRejectedAtSubmission(completion, kind) {
  const errors = [];
  void completion.catch(error => errors.push(error));
  // An already rejected Promise schedules its reaction before this checkpoint.
  await Promise.resolve();
  assert.equal(errors.length, 1, 'submit returned a pending Promise');
  assert.ok(errors[0] instanceof ZLinkFrameworkException);
  assert.equal(errors[0].kind, kind);
}

test('bound session without a route rejects at submission without using the regular relay', async () => {
  const { ZLinkBoundSessionService } = require('../../packages/framework/dist/runtime/streams/bound-session-service');
  const { ZLinkStreamFrameMessageFactory } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
  const relayed = [];
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const service = new ZLinkBoundSessionService(
    routes, new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false }),
    { transport: { async send(...args) {
      relayed.push(args);
      return { status: ZLinkSubmitStatus.Submitted };
    } } }
  );
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const context = { bindLocal() {}, unbindLocal() {} };
  await routes.bind(context, actor, 'current');
  const send = () => new DefaultZLinkBoundSessionSendCall(service, actor.actorId, { position: 1 })
    .packetName('Snapshot');
  await send().submit();
  await routes.unbind(actor.actorId, context, 'current');
  await assertRejectedAtSubmission(send().unreliable(0).submit(), ZLinkFrameworkErrorKind.InvalidOperation);
  assert.equal(relayed.length, 1);
  assert.equal(relayed[0][2].bindingToken, 'current');
});

for (const forced of [false, true]) {
  test(`bound session on a closed STREAM ends with the Core kind, Unavailable or ShuttingDown when forced (forced shutdown: ${forced})`, async (t) => {
    const expected = forced ? ZLinkFrameworkErrorKind.ShuttingDown : ZLinkFrameworkErrorKind.Unavailable;
    const runtime = new framework.ZLinkStreamBindingRuntime();
    const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
    const sendUnreliable = t.mock.fn(() => {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
    });
    const reliable = [];
    const stream = new ZLinkManagedStream({
      sendUnreliable,
      send(...args) { reliable.push(args); return true; },
      async submit(...args) { reliable.push(args); }
    }, 'session');
    stream.updateAddresses('udp://127.0.0.1:1', 'peer');
    await runtime.routes.bind({
      bindLocal() {},
      stream,
      udpBindingGenerationForSlot: () => 0
    }, actor, 'binding');
    stream.markTransportClosed();
    if (forced) stream.shutdownSignal = AbortSignal.abort();
    const call = new DefaultZLinkBoundSessionSendCall(runtime, actor.actorId, { position: 1 });
    await assert.rejects(call.packetName('Snapshot').unreliable(0).submit(), { kind: expected });
    assert.equal(sendUnreliable.mock.callCount(), forced ? 0 : 1);
    assert.equal(reliable.length, 0, 'nothing is sent reliably');
  });
}

test('bound session losing its route before the registry submission turn completes with Unavailable', async (t) => {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const context = {
    bindLocal() {},
    unbindLocal() {},
    stream: { async submitUnreliableFrame() { assert.fail('the retired route reached Core'); } }
  };
  await runtime.routes.bind(context, actor, 'binding');
  const entered = deferred();
  const resume = deferred();
  const submitCurrent = runtime.routes.submitCurrent.bind(runtime.routes);
  t.mock.method(runtime.routes, 'submitCurrent', async (...args) => {
    entered.resolve();
    await resume.promise;
    return submitCurrent(...args);
  });
  const call = new DefaultZLinkBoundSessionSendCall(runtime, actor.actorId, { position: 1 });
  const completion = assert.rejects(call.packetName('Snapshot').unreliable(0).submit(), {
    kind: ZLinkFrameworkErrorKind.Unavailable
  });
  await entered.promise;
  try {
    await runtime.routes.unbind(actor.actorId, context, 'binding');
  } finally {
    resume.resolve();
  }
  await completion;
});

test('bound session losing its slot inside the egress FIFO completes with Unavailable', async (t) => {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const entered = deferred();
  const resume = deferred();
  const sendUnreliable = t.mock.fn(() => true);
  const stream = new ZLinkManagedStream({ sendUnreliable }, 'session');
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  t.mock.method(stream, 'captureBoundActorSubmission', (_actorId, submit) => async (frame) => {
    entered.resolve();
    await resume.promise;
    return submit(frame);
  });
  let generation = 1;
  const context = {
    bindLocal() {},
    unbindLocal() { generation = undefined; },
    actorSlotControls: { async enqueueBound() {}, async enqueueUnbound() {} },
    stream,
    udpBindingGenerationForSlot: () => generation
  };
  await runtime.routes.bind(context, actor, 'binding');
  const call = new DefaultZLinkBoundSessionSendCall(runtime, actor.actorId, { position: 1 });
  const completion = assert.rejects(call.packetName('Snapshot').unreliable(0).submit(), {
    kind: ZLinkFrameworkErrorKind.Unavailable
  });
  await entered.promise;
  try {
    await runtime.routes.unbind(actor.actorId, context, 'binding');
  } finally {
    resume.resolve();
  }
  await completion;
  assert.equal(sendUnreliable.mock.callCount(), 0);
});

test('local bound submit reports missing route before a transport submission exists', async () => {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  for (const channel of [undefined, 0]) {
    assert.equal(await runtime.submitLocalBoundSession(
      'actor', {}, 'Snapshot', new Map(), undefined, channel
    ), undefined);
  }
});

for (const localActor of [true, false]) {
  test(`native binding without a ready Session route reports Unavailable (local Actor: ${localActor})`, async (t) => {
    const runtime = new framework.ZLinkStreamBindingRuntime();
    const actorRef = { actorId: 'actor', nodeRid: 'node', objectGeneration: 1n, bindingGeneration: 1n };
    const nativeSubmit = t.mock.fn(async () => ({ status: ZLinkSubmitStatus.RouteNotConnected }));
    const session = new ZLinkNativeFallbackBoundSession({
      runtime,
      targetProvider: () => ({ actorRef }),
      nativeActorNodeProvider: () => ({ sendActorBoundSession: nativeSubmit }),
      localActorProvider: () => localActor,
      actorId: actorRef.actorId,
      flowCreationEnabled: () => false
    });
    const send = () => session.send({ position: 1 }).packetName('Snapshot');
    await assert.rejects(send().submit(), { kind: ZLinkFrameworkErrorKind.Unavailable });
    await assert.rejects(send().unreliable(0).submit(), { kind: ZLinkFrameworkErrorKind.Unavailable });
    assert.equal(nativeSubmit.mock.callCount(), 1);
    assert.equal(nativeSubmit.mock.calls[0].arguments.at(-1), undefined);
  });
}

test('a packet-only Spot hint preserves the unreliable channel on the local route', async () => {
  const channels = [];
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {
      async submitLocalBoundSession(_actorId, _message, _name, _metadata, _signal, channel) {
        channels.push(channel);
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async sendNativeBoundSession() { assert.fail('expected local submission'); }
    },
    targetProvider: () => ({
      actorRef: { actorId: 'actor', nodeRid: 'node', bindingGeneration: 1n },
      remoteTarget: { routerChannelId: 'router', targetNodeRid: 'spot-node', spotId: 'spot' }
    }),
    nativeActorNodeProvider: () => ({}),
    localActorProvider: () => true,
    actorId: 'actor',
    flowCreationEnabled: () => false
  });
  await session.send({ position: 1 }).packetName('Snapshot').unreliable(0).submit();
  assert.deepEqual(channels, [0]);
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
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  const routes = new framework.ZLinkActorSessionBindingRegistry();
  const actor = { actorId: 'actor', ref: { actorId: 'actor' } };
  const context = {
    routingId: 'session',
    actorSlotControls: {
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
