const { OperationRegistry } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
const assert = require('node:assert/strict');
const test = require('node:test');
const net = require('node:net');
const { once } = require('node:events');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const { wrapSocket, disconnectSocketPeer } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { ZLinkMeshCompletionTable } = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const { encodeMultipartApplicationPayload } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  registerServiceSessionBindingIngressPort
} = require('../../packages/framework/dist/runtime/foundation/service-session-binding-ingress-port');
const {
  actorSessionBindingRuntimeOwner
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-runtime-owner');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');

function sessionFixture(disconnectFailure, nativeSocket, routingId = zlink.RoutingId.from(1)) {
  const actor = { nodeRid: 'actor-node', actorId: 'actor-a', generation: 7n };
  const nextActor = { ...actor, actorId: 'actor-b' };
  const fence = { actor, targetNodeGeneration: 3n, authorityOwnerGeneration: 9n, ownerLeaseGeneration: 10n };
  let ingress;
  const stateful = withTestSessionOwners(new ServiceStatefulRuntime({
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() { return () => {}; },
    setServiceIngress(handler) { ingress = handler; },
    async requestService(_target, parts) {
      const record = wire.decodeStatefulHeader(parts[0]);
      assert.equal(record.kind, 'boundSessionBind');
      const binding = record.binding.state === 'active';
      return [wire.encodeStatefulReply(record.correlation, zlink.RequestResult.Ok, 0,
        binding ? { kind: 'streamBind', bindingGeneration: 11n, authorityOwnerGeneration: 9n } : undefined)];
    }
  }, 'session-node', 3n));
  stateful.rememberActorRoute(fence);
  stateful.rememberActorRoute({ ...fence, actor: nextActor });
  const backend = new ZLinkNodeRawMeshBackend('play', 'session-node', {}, undefined, undefined, undefined, undefined, { stateful });
  const completions = new ZLinkMeshCompletionTable();
  backend.setCompletionHandler((terminal, materialize) => completions.complete(terminal, materialize));
  let dropped = false;
  let disconnectCalls = 0;
  const delivered = [];
  const native = {
    close() {},
    recvPacket() { return false; },
    disconnectRid(rid) {
      disconnectCalls++;
      if (nativeSocket !== undefined) return nativeSocket.disconnectRid(rid);
      if (disconnectFailure !== undefined) throw disconnectFailure;
    },
    send(rid) {
      if (nativeSocket !== undefined) return nativeSocket.send(rid);
      const parts = [];
      const operation = {
        message(part) { parts.push(Buffer.from(part)); return operation; },
        submit() {
          if (dropped && String(rid) === String(routingId)) {
            throw new zlink.SubmitError(zlink.SubmitResult.NotFound, 2);
          }
          delivered.push(...parts);
          return { result: zlink.SubmitResult.Ok, admitted: Promise.resolve() };
        }
      };
      return operation;
    }
  };
  const service = backend.createStreamSessionService(native);
  service.start();
  const lookups = new OperationRegistry();
  stateful.lookupRemoteActor = (_node, actorId, timeoutMs) => {
    const pending = lookups.register(timeoutMs);
    queueMicrotask(() => pending.complete({
      terminalResult: zlink.RequestResult.Ok, failureCode: 0,
      kindData: { kind: 'actorLookupCompletion', location: { actor: actorId === actor.actorId ? actor : nextActor } }
    }));
    return pending;
  };
  let closed = 0;
  let removed = 0;
  let resolveRemoved;
  const removal = new Promise(resolve => { resolveRemoved = resolve; });
  const datagrams = [];
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime();
  const bindingOwner = actorSessionBindingRuntimeOwner(bindingRuntime);
  registerServiceSessionBindingIngressPort(service, {
    actorSlot: (actorId, sessionRid) => bindingOwner.actorSlot(actorId, sessionRid),
    async submitUnreliable(_actorId, _sessionRid, frame, channel) {
      datagrams.push({ frame, channel });
      return true;
    },
    async retainOutbound() { return 'passThrough'; },
    clearOutbound() {}
  });
  const session = new framework.ZLinkStreamSessionRuntime({
    socket: wrapSocket(native), nativeSessionService: service, meshCompletions: completions,
    bindingRuntime,
    sessionFactory(context) {
      return { context, async onDisconnected() { closed++; } };
    }
  }, routingId, () => { removed++; resolveRemoved(); });
  return {
    session, service, bindingRuntime, delivered, datagrams, removal, nextActor,
    get counts() { return { closed, removed, disconnectCalls }; },
    drop() { dropped = true; },
    async bind() {
      await session.context.actors.bind({ ...actor, objectGeneration: actor.generation, meshName: 'play' });
      assert.equal(await bindingOwner.actorSlot(actor.actorId, routingId), 1);
    },
    async bindNext() {
      const stream = new framework.ZLinkManagedStream(
        wrapSocket(native), zlink.RoutingId.from(2), undefined, service, completions
      );
      const nextContext = bindingRuntime.createSessionContext(stream);
      await nextContext.actors.bind({
        ...nextActor,
        objectGeneration: nextActor.generation,
        meshName: 'play'
      });
    },
    deliver(targetActor = actor, channel, flags = streamProtocol.ZLinkStreamHeaderFlags.None) {
      const frame = streamProtocol.encodeStreamFrame(
        {
          kind: streamProtocol.ZLinkStreamMessageKind.Send,
          codec: streamProtocol.ZLinkStreamCodec.Raw,
          flags,
          name: 'notice',
          metadata: new Map()
        },
        Buffer.from('notice')
      );
      return ingress({
        command: wire.M6bServiceWireCommand.boundSessionSend,
        flags: channel === undefined ? 0 : wire.M6bServiceWireFlag.unreliable,
        sourceRoutingId: actor.nodeRid, sourceNodeGeneration: fence.targetNodeGeneration,
        parts: [wire.encodeBoundSessionSendHeader({ ...fence, actor: targetActor }, 11n, channel),
          encodeMultipartApplicationPayload([frame], 'notice', 'application/octet-stream')]
      });
    },
    async dispose() {
      await session.dispose();
      service.close(); stateful.close(); completions.dispose();
    }
  };
}

test('raw bound-session datagram delivery rejects the compressed flag', async () => {
  const fixture = sessionFixture();
  try {
    await fixture.bind();
    assert.equal(await fixture.deliver(undefined, 7), 'application');
    assert.equal(await fixture.deliver(undefined, 7, streamProtocol.ZLinkStreamHeaderFlags.PayloadCompressed),
      'protocolError');
    assert.deepEqual(fixture.datagrams.map(({ channel }) => channel), [7]);
  } finally {
    await fixture.dispose();
  }
});

test('RouteMesh liveness disconnect helper treats absent peers as already closed and continues', () => {
  const absent = new zlink.ConnectError(zlink.ConnectResult.NotFound, 2);
  const calls = [];
  const socket = { disconnectRid(rid) { calls.push(rid); if (String(rid) === 'absent') throw absent; } };
  assert.doesNotThrow(() => disconnectSocketPeer(socket, 'absent'));
  assert.doesNotThrow(() => disconnectSocketPeer(socket, 'next-peer'));
  assert.deepEqual(calls, ['absent', 'next-peer']);

  const failure = new zlink.ConnectError(zlink.ConnectResult.Busy, 16);
  assert.throws(() => disconnectSocketPeer({ disconnectRid() { throw failure; } }, 'peer'), error => error === failure);
});

for (const absent of [false, true]) {
  test(`raw session delivery close completes through the session owner (RID absent=${absent})`, async () => {
    const fixture = sessionFixture(absent ? new zlink.ConnectError(zlink.ConnectResult.NotFound, 2) : undefined);
    try {
      await fixture.bind();
      await fixture.bindNext();
      assert.equal(await fixture.deliver(), 'application');
      fixture.drop();
      assert.equal(await fixture.deliver(), 'application', 'remote command 36 must not throw out of ingress');
      assert.equal(await fixture.deliver(fixture.nextActor), 'application', 'the same ingress must process the next bound session');
      const written = fixture.delivered.map((bytes) => {
        const frame = streamProtocol.decodeStreamFrame(bytes);
        return streamProtocol.decodeStreamHeader(frame.header).name;
      });
      assert.deepEqual(written, [
        '$zlink.actor.bound', '$zlink.actor.generation',
        '$zlink.actor.bound', '$zlink.actor.generation',
        'notice', 'notice'
      ]);
      // The Core monitor already owns the disconnect observation, including
      // when its RID disappeared before the final command 36 was delivered.
      fixture.session.enqueueDisconnected();
      fixture.session.enqueueDisconnected();
      await fixture.removal;
      assert.equal(await fixture.bindingRuntime.find('actor-a'), undefined);
      assert.deepEqual(fixture.session.context.actors.bound, []);
      assert.deepEqual(fixture.counts, { closed: 1, removed: 1, disconnectCalls: 1 });
    } finally {
      await fixture.dispose();
    }
  });
}

test('STREAM explicit close treats an absent RID as completed and cleans the session once', async () => {
  const fixture = sessionFixture(new zlink.ConnectError(zlink.ConnectResult.NotFound, 2));
  try {
    await fixture.bind();
    await fixture.session.context.close();
    fixture.session.enqueueDisconnected();
    await fixture.removal;
    assert.equal(await fixture.bindingRuntime.find('actor-a'), undefined);
    assert.deepEqual(fixture.session.context.actors.bound, []);
    assert.deepEqual(fixture.counts, { closed: 1, removed: 1, disconnectCalls: 1 });
  } finally { await fixture.dispose(); }
});

for (const error of [
  new zlink.ConnectError(zlink.ConnectResult.Busy, 16),
  new zlink.ConnectError(zlink.ConnectResult.InternalError, 2),
  Object.assign(new Error('not a binding ConnectError'), { result: 605, code: 605, nativeErrno: 2 })
]) {
  test(`STREAM close preserves other disconnect failures: ${error.name}/${error.result}`, async () => {
    const fixture = sessionFixture(error);
    try {
      await fixture.bind();
      fixture.drop();
      await assert.rejects(fixture.deliver(), failure => failure === error);
      await assert.rejects(fixture.session.context.close(), failure => failure === error);
    } finally { await fixture.dispose(); }
  });
}

test('raw bound delivery survives a RID already removed by installed Core', { timeout: 5000 }, async () => {
  const context = zlink.createContext();
  const socket = zlink.createStreamSocket(context);
  socket.options.recvMode = zlink.StreamRecvMode.Packet;
  socket.options.linger = 0;
  const packet = new zlink.StreamPacket();
  let client;
  let fixture;
  try {
    // Bind an OS-assigned port and connect to the port the socket bound.
    socket.bind('tcp://127.0.0.1:*');
    const port = Number(socket.options.lastEndpoint.split(':').pop());
    client = net.createConnection({ host: '127.0.0.1', port });
    await once(client, 'connect');
    client.resume();
    // Core STREAM framing: 16-bit header length, 32-bit body length, then bytes.
    client.write(Buffer.from([0, 1, 0, 0, 0, 1, 0, 0]));
    const deadline = performance.now() + 1000;
    while (!socket.recvPacket(packet, zlink.RecvFlags.DontWait)) {
      assert(performance.now() < deadline, 'Core must receive the initial STREAM packet');
      await new Promise(resolve => setImmediate(resolve));
    }
    const routingId = packet.routingId;
    assert(routingId !== null);
    fixture = sessionFixture(undefined, socket, routingId);
    await fixture.bind();
    packet.close();
    const disconnected = once(client, 'close');
    socket.disconnectRid(routingId);
    await disconnected;
    assert.throws(() => socket.disconnectRid(routingId), error =>
      error instanceof zlink.ConnectError && error.result === zlink.ConnectResult.NotFound && error.nativeErrno === 2);
    assert.equal(await fixture.deliver(), 'application');
    fixture.session.enqueueDisconnected();
    fixture.session.enqueueDisconnected();
    await fixture.removal;
    assert.equal(await fixture.bindingRuntime.find('actor-a'), undefined);
    assert.deepEqual(fixture.session.context.actors.bound, []);
    assert.deepEqual(fixture.counts, { closed: 1, removed: 1, disconnectCalls: 1 });
  } finally {
    client?.destroy();
    await fixture?.dispose();
    packet.close(); socket.close(); context.close();
  }
});

test('local bound push distinguishes lost peer route from Session service shutdown', async () => {
  const { sessionBindingControlPorts } = require('./fixtures/session-binding-control');
  const { ZLinkNativeFallbackBoundSession } = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
  const { meshActorSessionNodeAdapter } = require('../../packages/framework/dist/runtime/backend/mesh-actor-session-node-adapter');
  const stateful = withTestSessionOwners(new ServiceStatefulRuntime(
    { ...sessionBindingControlPorts(), setServiceIngress() {} }, 'session-node', 1n
  ));
  const backend = new ZLinkNodeRawMeshBackend('play', 'session-node', {},
    undefined, undefined, undefined, undefined, { stateful });
  const completions = new ZLinkMeshCompletionTable();
  backend.setCompletionHandler((terminal, materialize) => completions.complete(terminal, materialize));
  const service = backend.createStreamSessionService({
    disconnectRid() {},
    send() {
      const operation = {
        message() { return operation; },
        submit() {
          throw new zlink.SubmitError(zlink.SubmitResult.NotFound, 2);
        }
      };
      return operation;
    }
  });
  service.start();
  registerServiceSessionBindingIngressPort(service, { async actorSlot() { return 1; } });
  try {
    const actor = stateful.createActor('actor').ref;
    const sessionRid = zlink.RoutingId.from('session');
    await completions.submit(() => service.bindActor(sessionRid, actor));
    const [binding] = service.bindings(sessionRid);
    const node = meshActorSessionNodeAdapter(backend);
    const actorRef = {
      ...actor, objectGeneration: actor.generation, bindingGeneration: binding.bindingGeneration
    };
    const bound = new ZLinkNativeFallbackBoundSession({
      actorId: actor.actorId,
      runtime: new framework.ZLinkStreamBindingRuntime(),
      localActorProvider: () => true,
      nativeActorNodeProvider: () => node,
      targetProvider: () => ({ actorRef })
    });
    const push = () => bound.send({}).packetName('Push').submit().catch((error) => error);
    const peerLoss = await push();
    service.close();
    const shutdown = await push();
    assert.deepEqual(
      [peerLoss?.kind, shutdown?.kind],
      [framework.ZLinkFrameworkErrorKind.Unavailable, framework.ZLinkFrameworkErrorKind.ShuttingDown]
    );
  } finally {
    service.close();
    stateful.close();
    completions.dispose();
  }
});
