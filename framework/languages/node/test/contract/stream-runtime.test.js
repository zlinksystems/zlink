const { serviceRecord } = require('./helpers/framework-record');
const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const { goldenPath } = require('../../scripts/wire-paths');
const { parseServiceWireMessage } = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const { DefaultZLinkActorContext } = require('../../packages/framework/dist/runtime/actors/actor-context');
const { ZLinkActorSerialExecutor } = require('../../packages/framework/dist/runtime/actors/actor-mailbox');
const { acceptSessionBindingControl, sessionBindingControlPorts } = require('./fixtures/session-binding-control');
const { admitRawMeshPeer, rawMeshFixture } = require('./fixtures/raw-mesh-binding');
const { createRelayMeshHost } = require('./fixtures/relay-host');
const { createMeshHost } = require('./fixtures/mesh-host');
const { createRelayHost } = require('./fixtures/relay-host');
const { prepareZLinkRequestReply, identityRequestReply } = require('../../packages/framework/dist/runtime/messaging/request-result');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const connector = require('../../packages/stream-connector/dist');
const protocolCodecs = require('./helpers/stream-protocol-codecs');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkSubmitStatus,
  requireOneWayCompletion
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  resolveActorIngress
} = require('../../packages/framework/dist/runtime/spots/spot-actor-ingress-admission');

function dispatchEntryIngress(
  host, origin, actorId, parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef
) {
  const admitted = resolveActorIngress(
    { origin, actorId, parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef },
    true,
    {
      membership: host.entryActorRuntime.actorIngressMembership,
      resolveActor: (id) => host.entryActorRuntime.resolveActor(id)
    }
  );
  assert.equal(admitted.kind, 'follow');
  return admitted.terminal;
}
const {
  createSessionDispatchContext
} = require('../../packages/framework/dist/runtime/streams/session-context');
const {
  ZLinkNativeFallbackBoundSession
} = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const {
  ZLinkRemoteBoundSessionRelay
} = require('../../packages/framework/dist/runtime/host/remote-bound-session-relay');
const {
  ZLinkBoundSessionRelay
} = require('../../packages/framework/dist/runtime/host/bound-session-relay');
const {
  ZLinkRemoteActorPacketTargetStore
} = require('../../packages/framework/dist/runtime/host/remote-actor-packet-target-store');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const {
  ZLinkActorSessionBindingRegistry
} = require('../../packages/framework/dist/internal');
const {
  ZLinkActorSessionLifecycleCoordinator
} = require('../../packages/framework/dist/runtime/streams/actor-session-lifecycle-coordinator');
const {
  ZLinkBoundActorRelaySender
} = require('../../packages/framework/dist/runtime/streams/bound-actor-relay-sender');
const {
  actorSessionBindingRuntimeOwner,
  registerActorSessionBindingRuntimeOwner
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-runtime-owner');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const serviceStatefulWire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const serviceWire = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const { encodeActorReply } = require('../../packages/framework/dist/runtime/actors/actor-reply');
const actorPacketWire = require('../../packages/framework/dist/runtime/actors/actor-packet-relay-wire');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ServiceWireProtocolError
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const zlink = require('@zlink-systems/zlink');
const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

test('stream runtime is exported from framework root surface', () => {
  assert.equal(typeof framework.ZLinkStreamBindingRuntime, 'function');
  assert.equal(typeof framework.DefaultZLinkSessionContext, 'function');
});

for (const ended of [false, true]) {
  for (const error of [false, true]) {
    test(`terminal reply submitted after binding end=${ended} error=${error} preserves request sequence`, async () => {
      const frames = [];
      const runtime = new framework.ZLinkStreamBindingRuntime({
        messageFactory: binaryMessageFactory()
      });
      const stream = fakeStream('late-reply', 'session');
      stream.writeRaw = (message) => {
        frames.push(decodeFrame(message.bytes).header);
        return true;
      };
      stream.enqueueActorBound = async (slot, actorId) => {
        frames.push({ name: '$zlink.actor.bound', actorSlot: slot });
      };
      stream.enqueueActorUnbound = async (slot) => {
        frames.push({ name: '$zlink.actor.unbound', actorSlot: slot });
      };
      const context = runtime.createSessionContext(stream);
      const actor = await context.actors.bind({
        actorId: 'late-reply-actor',
        nodeRid: 'actor-owner',
        generation: 1n
      });
      context.enterDispatch({
        ...serviceRelayDispatchHeader('LateReply'),
        actorSlot: 1,
        requestSeq: 17n,
        correlationId: 'late-reply-correlation'
      });
      const reply = context.client.reply({ result: 'done' });
      if (ended) await runtime.unbind(actor.actorId, context, actor.bindingToken);
      if (error) {
        await context.submitReply(
          context.dispatchHeader,
          streamProtocol.ZLinkStreamMessageKind.Error,
          new Map(),
          false,
          { code: 'InvalidOperation', message: 'ended' }
        );
      } else {
        await reply.submit();
      }
      assert.deepEqual(
        frames.map((frame) => frame.name),
        ended ? ['$zlink.actor.bound', '$zlink.actor.unbound', ''] : ['$zlink.actor.bound', '']
      );
      const terminal = frames.at(-1);
      assert.equal(
        terminal.kind,
        error
          ? streamProtocol.ZLinkStreamMessageKind.Error
          : streamProtocol.ZLinkStreamMessageKind.Response
      );
      assert.equal(terminal.actorSlot, ended ? undefined : 1);
      assert.equal(terminal.requestSeq, 17n);
      assert.equal(terminal.correlationId, 'late-reply-correlation');
      context.exitDispatch();
    });
  }
}

test('STREAM server header codec round-trips Actor slots and rejects malformed slot headers', () => {
  const encoded = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Send,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    name: 'ActorPacket',
    metadata: new Map(),
    actorSlot: 513
  });
  const decoded = streamProtocol.decodeStreamHeader(encoded);
  assert.equal(decoded.actorSlot, 513);
  assert.notEqual(decoded.flags & streamProtocol.ZLinkStreamHeaderFlags.HasActorSlot, 0);

  const missingSlot = encoded.slice(0, -2);
  assert.throws(() => streamProtocol.decodeStreamHeader(missingSlot), /actor slot is incomplete/);
  assert.throws(
    () =>
      streamProtocol.encodeStreamHeader({
        kind: streamProtocol.ZLinkStreamMessageKind.Send,
        codec: streamProtocol.ZLinkStreamCodec.Json,
        flags: streamProtocol.ZLinkStreamHeaderFlags.None,
        name: 'ActorPacket',
        metadata: new Map(),
        actorSlot: 0
      }),
    /actor slot is invalid/
  );
  assert.throws(
    () =>
      streamProtocol.encodeStreamHeader({
        kind: streamProtocol.ZLinkStreamMessageKind.Control,
        codec: streamProtocol.ZLinkStreamCodec.Raw,
        flags: streamProtocol.ZLinkStreamHeaderFlags.None,
        name: '$zlink.actor.bound',
        metadata: new Map(),
        actorSlot: 1
      }),
    /Control packet must not contain/
  );
});

test('managed STREAM binding orders lifecycle controls around slotted Actor packets', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-slot-a', generation: 1n };
  const actor = await context.actors.bind(actorRef);

  assert.equal(socket.sends.length, 2);
  const bound = decodeServerFrame(bytesOf(socket.sends[0][1]));
  assert.equal(bound.header.name, '$zlink.actor.bound');
  assert.equal(bound.header.actorSlot, undefined);
  assert.deepEqual([...bound.payload], [1, 0, 1, 12, ...Buffer.from('actor-slot-a')]);

  assert.equal(
    await runtime.sendLocalBoundSession(actor.actorId, { ready: true }, 'ActorReady', new Map()),
    true
  );
  const generation = decodeServerFrame(bytesOf(socket.sends[1][1]));
  assert.equal(generation.header.name, '$zlink.actor.generation');
  assert.deepEqual([...generation.payload], [1, 0, 1, 0, 1]);
  const packet = decodeServerFrame(bytesOf(socket.sends[2][1]));
  assert.equal(packet.header.actorSlot, 1);
  const dispatch = createSessionDispatchContext(packet.header, context.actorForSlot(1));
  assert.equal(dispatch.actor, actor);
  assert.equal(
    createSessionDispatchContext({ ...packet.header, actorSlot: 99 }, context.actorForSlot(99))
      .actor,
    undefined
  );

  assert.equal(await context.actors.bindOrGet(actorRef), actor);
  assert.equal(socket.sends.length, 3);

  await actor.notifyDisconnected();
  const unbound = decodeServerFrame(bytesOf(socket.sends[3][1]));
  assert.equal(unbound.header.name, '$zlink.actor.unbound');
  assert.equal(unbound.header.actorSlot, undefined);
  assert.deepEqual([...unbound.payload], [1, 0, 1]);

  await context.actors.bind({ nodeRid: 'node-b', actorId: 'actor-slot-b', generation: 1n });
  const rebound = decodeServerFrame(bytesOf(socket.sends[4][1]));
  assert.equal(rebound.header.name, '$zlink.actor.bound');
  assert.deepEqual([...rebound.payload.slice(0, 4)], [1, 0, 2, 12]);
  const reboundGeneration = decodeServerFrame(bytesOf(socket.sends[5][1]));
  assert.equal(reboundGeneration.header.name, '$zlink.actor.generation');
  assert.deepEqual([...reboundGeneration.payload], [1, 0, 2, 0, 1]);
});

test('managed STREAM submits both binding controls before first slotted delivery', async () => {
  const socket = new FakeStreamSocket();
  let releaseBound;
  const boundCanFinish = new Promise((resolve) => {
    releaseBound = resolve;
  });
  let boundStarted;
  const boundDidStart = new Promise((resolve) => {
    boundStarted = resolve;
  });
  socket.submit = async function submit(...args) {
    this.sends.push(args);
    if (decodeServerFrame(bytesOf(args[1])).header.name === '$zlink.actor.bound') {
      boundStarted();
      await boundCanFinish;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );

  const binding = context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-racing-push',
    generation: 1n
  });
  await boundDidStart;
  const delivery = runtime.sendLocalBoundSession(
    'actor-racing-push',
    { ready: true },
    'ActorReady',
    new Map()
  );
  assert.equal(await delivery, true);
  releaseBound();
  await binding;
  assert.deepEqual(
    socket.sends.map(([, message]) => decodeServerFrame(bytesOf(message)).header.name),
    ['$zlink.actor.bound', '$zlink.actor.generation', 'ActorReady']
  );
  assert.equal(decodeServerFrame(bytesOf(socket.sends[2][1])).header.actorSlot, 1);
});

test('managed STREAM relocation preserves the Actor slot and emits no lifecycle controls', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-relocated-slot',
    generation: 7n
  });

  await runtime.refreshActor({
    nodeRid: 'node-b',
    actorId: 'actor-relocated-slot',
    generation: 7n
  });
  assert.equal((await context.actors.find(actor.actorId)).ref.nodeRid, 'node-b');
  assert.deepEqual(
    socket.sends.map(([, message]) => decodeServerFrame(bytesOf(message)).header.name),
    ['$zlink.actor.bound', '$zlink.actor.generation']
  );

  assert.equal(
    await runtime.sendLocalBoundSession(actor.actorId, { moved: true }, 'Relocated', new Map()),
    true
  );
  assert.equal(decodeServerFrame(bytesOf(socket.sends[2][1])).header.actorSlot, 1);
});

test('managed STREAM serializes concurrent Actor slot exhaustion at binding commit', async () => {
  const socket = new FakeStreamSocket();
  const stream = new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session');
  stream.nextActorSlot = 0xffff;
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(stream);
  runtime.routes.nextActorSlots?.set(context, 0xffff);
  let releaseBinds;
  const bindsCanFinish = new Promise((resolve) => {
    releaseBinds = resolve;
  });
  let bindCount = 0;
  let bothStarted;
  const bothDidStart = new Promise((resolve) => {
    bothStarted = resolve;
  });
  socket.bindActor = async function bindActor(sessionRid, actor, timeoutMs) {
    this.boundActors.push({ sessionRid, actor, timeoutMs });
    bindCount += 1;
    if (bindCount === 2) bothStarted();
    await bindsCanFinish;
  };

  const first = context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-last-slot',
    generation: 1n
  });
  const second = context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-overflow',
    generation: 1n
  });
  await bothDidStart;
  releaseBinds();
  const outcomes = await Promise.allSettled([first, second]);

  assert.equal(outcomes.filter(({ status }) => status === 'fulfilled').length, 1);
  const rejected = outcomes.find(({ status }) => status === 'rejected');
  assert.equal(rejected?.reason?.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
  assert.equal(socket.sends.length, 2);
  assert.deepEqual(
    [...decodeServerFrame(bytesOf(socket.sends[0][1])).payload.slice(0, 3)],
    [1, 0xff, 0xff]
  );
  const generation = decodeServerFrame(bytesOf(socket.sends[1][1]));
  assert.equal(generation.header.name, '$zlink.actor.generation');
  assert.deepEqual([...generation.payload], [1, 0xff, 0xff, 0, 1]);
});

test('managed stream synchronous writes preserve blocking defaults and explicit DontWait', () => {
  const socket = new FakeStreamSocket();
  const stream = new framework.ZLinkManagedStream(socket, 'session-rid', 'public-session');
  const raw = zlink.Message.from('raw');
  try {
    assert.equal(
      stream.write(
        framework.ZLinkMessage.fromEncoded(framework.ZLinkEncodedPayload.from(Buffer.from('typed')))
      ),
      true
    );
    assert.equal(stream.writeRaw(raw), true);
    assert.equal(stream.writeRaw(raw, zlink.SendFlags.DontWait), true);
  } finally {
    raw.close();
  }

  assert.deepEqual(
    socket.sends.map((args) => args[2]),
    [0, 0, zlink.SendFlags.DontWait]
  );
});

test('managed stream heartbeat awaits the asynchronous binding terminal', async () => {
  let complete;
  let control;
  const stream = new framework.ZLinkManagedStream(
    {
      send() {
        assert.fail('heartbeat must not block in synchronous admission');
      },
      async submit(_routingId, payload) {
        control = payload;
        await new Promise((resolve) => {
          complete = resolve;
        });
        assert.ok(payload.data().length > 0);
      }
    },
    'session-rid'
  );
  let completed = false;
  const pending = stream.writeControl('$zlink.heartbeat.ping').then(() => {
    completed = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(completed, false);
  assert.ok(control.data().length > 0);
  complete();
  await pending;
  assert.equal(completed, true);
});

test('clearing an Actor packet target preserves Session relocation terminal ownership', () => {
  const relay = new ZLinkBoundSessionRelay({
    currentOwner: () => undefined,
    routeTransport: {},
    streamBindingRuntime: () => ({}),
    meshRouters: {},
    actorManager: () => undefined,
    spotManager: () => undefined,
    spotNodeRuntime: () => undefined,
    detachedTaskRunner: { runDetached() {} },
    actorSessionNode: () => undefined,
    authorityStore: () => undefined,
    destroyedActorRefs: new Map(),
    errorSink: () => ({ reportRuntimeTaskException() {} }),
    boundSessionFactory() {
      throw new Error('not used');
    }
  });
  let packetTargetClears = 0;
  let ownershipClears = 0;
  relay.actorPackets.clearRemoteActorPacketTarget = () => {
    packetTargetClears++;
  };
  relay.boundSessions.clearOwnership = () => {
    ownershipClears++;
  };

  relay.clearRemoteActorPacketTarget('actor-relocating');

  assert.equal(packetTargetClears, 1);
  assert.equal(ownershipClears, 0);
});

for (const notConnected of [false, true]) {
  test(notConnected
    ? 'managed stream propagates the first service NotConnected without resubmitting'
    : 'managed stream binds Session Actors through the Framework service without binding service APIs', async (t) => {
  const actor = {
    actorId: 'actor-framework-service',
    generation: 7n,
    nodeRid: 'node-play'
  };
  const operations = new Map();
  const bindings = [];
  const bindAuthorities = [];
  let bindAttempts = 0;
  let bindOperationId;
  const transportAttempts = [];
  const firstFailure = new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
  const serviceRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        observePeerRoute: () => ({ generation: 1n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved() {
          return () => {};
        },
        setServiceIngress() {},
        async requestService(targetNodeRid, parts) {
          assert.equal(targetNodeRid, actor.nodeRid);
          transportAttempts.push(Buffer.from(parts[0]));
          if (notConnected) throw firstFailure;
          const request = serviceStatefulWire.decodeStatefulHeader(parseServiceWireMessage('ServiceRecord', parts[0]));
          return [
            serviceStatefulWire.encodeStatefulReply(request.correlation, RequestResult.Ok, 0, {
              kind: 'streamBind',
              bindingGeneration: request.binding.generation,
              authorityOwnerGeneration: 9n
            })
          ];
        }
      },
      'session-owner',
      3n
    )
  );
  t.after(() => serviceRuntime.close());
  let nextOperation = 1n;
  const operation = (kind, promise) => {
    const id = { high: 0n, low: nextOperation++ };
    operations.set(id.low, { kind, promise });
    return id;
  };
  const service = {
    start() {},
    shutdown() {
      return 0;
    },
    close() {},
    status() {
      return {
        state: 2,
        lifecycleGeneration: 1n,
        sessionCount: 1n,
        bindingCount: BigInt(bindings.length),
        pendingMessageCount: 0n,
        pendingByteCount: 0n,
        lastError: 0
      };
    },
    lookupActor() {
      return operation('lookup');
    },
    bindActor(sessionRid, value, timeoutMs, onBindingReplaced, actorAuthority) {
      bindAttempts += 1;
      bindAuthorities.push(actorAuthority);
      const pending = serviceRuntime.bindSession(
        sessionRid,
        value,
        timeoutMs,
        async () => true,
        onBindingReplaced,
        actorAuthority
      );
      bindOperationId = pending.id;
      return operation('bind', pending.promise);
    },
    unbindActor() {
      return operation('unbind');
    },
    bindings() {
      return bindings;
    },
    sendToActor() {
      return 0;
    }
  };
  const completions = {
    async submit(operation) {
      const id = operation();
      const { kind, promise } = operations.get(id.low);
      const result = await promise;
      if (kind === 'bind') bindings.push(...serviceRuntime.allSessionBindings());
      return {
        terminalResult: result?.terminalResult ?? 0,
        failureCode: result?.failureCode ?? 0,
        operationKind: 0,
        kindData: kind === 'lookup' ? { kind: 'actorLookupCompletion', location: { actor } } : null,
        parts: []
      };
    }
  };
  const rawStreamSocket = {
    sendTimeoutMs: 1000,
    sendHighWaterMark: 16,
    onSendReady() {},
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    }
  };
  const stream = new framework.ZLinkManagedStream(
    rawStreamSocket,
    'session-rid',
    undefined,
    service,
    completions
  );

  const actorAuthority = {
    authorityOwnerGeneration: 9n,
    ownerLeaseGeneration: 10n,
    ownerNodeGeneration: 3n
  };
  const bind = stream.bindActor(
    {
      actorId: actor.actorId,
      objectGeneration: actor.generation,
      meshName: 'play',
      nodeRid: actor.nodeRid
    },
    1000,
    undefined,
    undefined,
    actorAuthority
  );

  if (notConnected) {
    await assert.rejects(bind, (error) => {
      assert.equal(error, firstFailure);
      assert.ok(error instanceof ZLinkBackendResultError);
      assert.equal(error.operation, 'submit');
      assert.equal(error.result, SubmitResult.NotConnected);
      assert.equal(error.phase, 'completion');
      return true;
    });
  } else {
    await bind;
  }
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(bindings.length, notConnected ? 0 : 1);
  assert.equal(serviceRuntime.allSessionBindings().length, notConnected ? 0 : 1);
  assert.equal(bindAttempts, 1);
  assert.equal(transportAttempts.length, 1);
  assert.deepEqual(transportAttempts[0], serviceStatefulWire.encodeBoundSessionBindHeader(
    bindOperationId,
    { actor, targetNodeGeneration: 3n, authorityOwnerGeneration: 9n, ownerLeaseGeneration: 10n },
    'session-rid',
    { state: 'active', generation: 1n }
  ));
  assert.deepEqual(serviceStatefulWire.decodeStatefulHeader(parseServiceWireMessage('ServiceRecord', transportAttempts[0])).actor, {
    actor,
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 9n,
    ownerLeaseGeneration: 10n
  });
  assert.deepEqual(bindAuthorities, [
    {
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 9n,
      ownerLeaseGeneration: 10n
    }
  ]);
  assert.equal(typeof rawStreamSocket.bindActor, 'undefined');
  assert.equal(typeof rawStreamSocket.unbindActor, 'undefined');
  assert.equal(typeof rawStreamSocket.sendBoundActor, 'undefined');
  });
}

test('session Actor bind forwards the resolved Location authority to the native bind', async () => {
  const stream = new framework.ZLinkManagedStream(
    new FakeStreamSocket(),
    'session-rid',
    'public-session'
  );
  const bindCalls = [];
  const bindActor = stream.bindActor.bind(stream);
  stream.bindActor = async (...args) => {
    bindCalls.push(args);
    await bindActor(...args);
  };
  const actorAuthority = {
    authorityOwnerGeneration: 9n,
    ownerLeaseGeneration: 10n,
    ownerNodeGeneration: 3n,
    ownerId: 'actor-owner',
    authorityStoreVersion: 'store-v1'
  };
  const runtime = new framework.ZLinkStreamBindingRuntime({
    actorAuthorityFenceResolver: async () => actorAuthority
  });
  const context = runtime.createSessionContext(stream);

  await context.actors.bind({
    nodeRid: 'actor-node',
    actorId: 'actor-authoritative-bind',
    generation: 7n
  });

  assert.equal(bindCalls.length, 1);
  assert.deepEqual(bindCalls[0][4], actorAuthority);
});

test('managed stream preserves synchronous service failure without reserving another bind operation', async () => {
  const routeFailure = Object.assign(new Error('remote route is not connected'), {
    result: SubmitResult.NotConnected
  });
  let bindAttempts = 0;
  const service = {
    start() {},
    shutdown() {
      return 0;
    },
    close() {},
    status() {
      return {
        state: 2,
        lifecycleGeneration: 1n,
        sessionCount: 4n,
        bindingCount: 0n,
        pendingMessageCount: 0n,
        pendingByteCount: 0n,
        lastError: 0
      };
    },
    lookupActor() {
      return { low: 1n };
    },
    bindActor() {
      bindAttempts++;
      throw routeFailure;
    },
    unbindActor() {
      throw new Error('not used');
    },
    bindings() {
      return [];
    },
    sendToActor() {
      return 0;
    }
  };
  const stream = new framework.ZLinkManagedStream(
    {
      send() {
        return true;
      },
      async submit() {},
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    },
    'session-rid',
    undefined,
    service,
    {
      submit(operation) {
        const result = operation();
        return Promise.resolve({
          terminalResult: 0,
          failureCode: 0,
          operationKind: 0,
          kindData:
            result?.low === 1n
              ? {
                  kind: 'actorLookupCompletion',
                  location: {
                    actor: { actorId: 'actor-deadline', generation: 1n, nodeRid: 'node-a' }
                  }
                }
              : null,
          parts: []
        });
      }
    }
  );

  await assert.rejects(
    stream.bindActor(
      {
        actorId: 'actor-deadline',
        objectGeneration: 1n,
        meshName: 'play',
        nodeRid: 'node-a'
      },
      0
    ),
    (error) => {
      assert.equal(error, routeFailure);
      assert.equal(bindAttempts, 1);
      return true;
    }
  );
});

test('session actor dispatch relay preserves the supplied request correlation', async () => {
  const relayed = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    async relay(_actor, header) {
      relayed.push(header);
      return true;
    }
  });
  const context = runtime.createSessionContext(fakeStream('dispatch-relay', 'dispatch-relay-rid'));
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-dispatch-relay',
    generation: 1n
  });
  const header = {
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: 'CorrelatedRelay',
    metadata: connector.ZlinkStreamMetadataMap.empty,
    requestSeq: 81n
  };
  context.enterDispatch(header);
  try {
    await actor.relay(
      createSessionDispatchContext(header),
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(Buffer.from('{"relay":true}'))
      )
    );
  } finally {
    context.exitDispatch();
  }
  assert.equal(relayed.length, 1);
  assert.equal(relayed[0].requestSeq, 81n);
  assert.equal(relayed[0].name, 'CorrelatedRelay');
});

test('managed stream treats an actor-destroy stale unbind as idempotent cleanup', async () => {
  const operations = new Map();
  let nextOperation = 1n;
  const operation = (kind) => {
    const id = { high: 0n, low: nextOperation++ };
    operations.set(id.low, kind);
    return id;
  };
  const service = {
    start() {},
    shutdown() {
      return 0;
    },
    close() {},
    status() {
      return {
        state: 2,
        lifecycleGeneration: 1n,
        sessionCount: 1n,
        bindingCount: 0n,
        pendingMessageCount: 0n,
        pendingByteCount: 0n,
        lastError: 0
      };
    },
    lookupActor() {
      return operation('lookup');
    },
    bindActor() {
      return operation('bind');
    },
    unbindActor() {
      return operation('unbind');
    },
    bindings() {
      return [{ actor: { actorId: 'actor-destroy', generation: 1n }, bindingGeneration: 1n }];
    },
    sendToActor() {
      return 0;
    }
  };
  const completions = {
    async submit(operation) {
      const id = operation();
      const kind = operations.get(id.low);
      return {
        terminalResult: kind === 'unbind' ? RequestResult.NotFound : RequestResult.Ok,
        failureCode: kind === 'unbind' ? code.actorLocationStale : code.none,
        operationKind: 0,
        kindData:
          kind === 'lookup'
            ? {
                kind: 'actorLookupCompletion',
                location: { actor: { actorId: 'actor-destroy', generation: 1n, nodeRid: 'node-a' } }
              }
            : null,
        parts: []
      };
    }
  };
  const stream = new framework.ZLinkManagedStream(
    {
      sendTimeoutMs: 1000,
      sendHighWaterMark: 16,
      onSendReady() {},
      send() {
        return true;
      },
      async submit() {},
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    },
    'session-rid',
    undefined,
    service,
    completions
  );

  await stream.bindActor(
    {
      actorId: 'actor-destroy',
      objectGeneration: 1n,
      meshName: 'play',
      nodeRid: 'node-a'
    },
    1000
  );
  await assert.doesNotReject(() => stream.unbindActor('actor-destroy', 1000));
});

test('managed stream submits without a per-call timeout', async () => {
  const observed = [];
  const socket = {
    sendTimeoutMs: 10,
    sendHighWaterMark: 16,
    onSendReady() {},
    send() {
      return true;
    },
    async submit(_routingId, _payload, timeoutMs) {
      observed.push(timeoutMs);
    },
    disconnectPeer() {},
    recv() {
      return undefined;
    }
  };
  const stream = new framework.ZLinkManagedStream(socket, 'session-timeout-bound');
  const message = zlink.Message.from('payload');
  try {
    assert.deepEqual(await stream.submitRaw(message), {
      status: ZLinkSubmitStatus.Submitted
    });
    assert.deepEqual(await stream.submitRaw(message), {
      status: ZLinkSubmitStatus.Submitted
    });
  } finally {
    message.close();
  }
  assert.deepEqual(observed, [undefined, undefined]);
});

test('managed stream projects STREAM submit failures by admission phase', async () => {
  const {
    requireOneWayCompletion
  } = require('../../packages/framework/dist/runtime/messaging/submission-result');
  const {
    ZLinkFrameworkException,
    ZLinkFrameworkErrorKind
  } = require('../../packages/framework/dist/contracts');
  const failures = [
    [
      SubmitResult.NotConnected,
      'completion',
      ZLinkSubmitStatus.RouteNotConnected,
      ZLinkFrameworkErrorKind.Unavailable
    ],
    [
      SubmitResult.NotConnected,
      'submit',
      ZLinkSubmitStatus.RouteNotConnected,
      ZLinkFrameworkErrorKind.Unavailable
    ],
    [
      SubmitResult.Backpressured,
      'completion',
      ZLinkSubmitStatus.RouteNotConnected,
      ZLinkFrameworkErrorKind.Unavailable
    ],
    [
      SubmitResult.Backpressured,
      'submit',
      ZLinkSubmitStatus.RouteNotConnected,
      ZLinkFrameworkErrorKind.Unavailable
    ]
  ];
  for (const [result, phase, status, kind] of failures) {
    const socket = {
      sendTimeoutMs: 10,
      sendHighWaterMark: 16,
      onSendReady() {},
      send() {
        return true;
      },
      async submit() {
        throw new ZLinkBackendResultError('submit', result, undefined, { phase });
      },
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    };
    const stream = new framework.ZLinkManagedStream(socket, 'session-disconnected');
    const message = zlink.Message.from('payload');
    try {
      const submitted = await stream.submitRaw(message);
      assert.deepEqual(submitted, { status });
      assert.throws(
        () => requireOneWayCompletion(submitted, 'STREAM session reply'),
        (error) => error instanceof ZLinkFrameworkException && error.kind === kind
      );
    } finally {
      message.close();
    }
  }
});

test('submit result classification maps wrong-state results to InvalidOperation, not a missing target', () => {
  const {
    classifySubmitResult
  } = require('../../packages/framework/dist/runtime/messaging/submission-result');
  const {
    ZLinkFrameworkException,
    ZLinkFrameworkErrorKind
  } = require('../../packages/framework/dist/contracts');
  for (const result of [
    SubmitResult.InvalidState,
    SubmitResult.InvalidArgument,
    SubmitResult.InvalidHandle,
    SubmitResult.ThreadViolation
  ]) {
    assert.throws(
      () => classifySubmitResult(result, 'STREAM submit'),
      (error) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.InvalidOperation
    );
  }
  assert.deepEqual(classifySubmitResult(SubmitResult.NotFound, 'x'), {
    status: ZLinkSubmitStatus.TargetNotFound
  });
});

test('managed stream skips native unbind after transport teardown', async () => {
  const operations = new Map();
  let nextOperation = 1n;
  let nativeUnbinds = 0;
  const operation = (kind) => {
    const id = { high: 0n, low: nextOperation++ };
    operations.set(id.low, kind);
    return id;
  };
  const binding = {
    actor: { actorId: 'actor-closed', generation: 1n },
    bindingGeneration: 1n
  };
  const service = {
    start() {},
    shutdown() {
      return 0;
    },
    close() {},
    status() {
      return {
        state: 2,
        lifecycleGeneration: 1n,
        sessionCount: 1n,
        bindingCount: 1n,
        pendingMessageCount: 0n,
        pendingByteCount: 0n,
        lastError: 0
      };
    },
    lookupActor() {
      return operation('lookup');
    },
    bindActor() {
      return operation('bind');
    },
    unbindActor() {
      nativeUnbinds += 1;
      return operation('unbind');
    },
    bindings() {
      return [binding];
    },
    sendToActor() {
      return 0;
    }
  };
  const completions = {
    async submit(operation) {
      const id = operation();
      const kind = operations.get(id.low);
      return {
        terminalResult: 0,
        failureCode: 0,
        operationKind: 0,
        kindData:
          kind === 'lookup'
            ? {
                kind: 'actorLookupCompletion',
                location: {
                  actor: {
                    actorId: 'actor-closed',
                    generation: 1n,
                    nodeRid: 'node-a'
                  }
                }
              }
            : null,
        parts: []
      };
    }
  };
  const stream = new framework.ZLinkManagedStream(
    {
      sendTimeoutMs: 1000,
      sendHighWaterMark: 16,
      onSendReady() {},
      send() {
        return true;
      },
      async submit() {},
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    },
    'session-rid',
    undefined,
    service,
    completions
  );

  await stream.bindActor(
    {
      actorId: 'actor-closed',
      objectGeneration: 1n,
      meshName: 'play',
      nodeRid: 'node-a'
    },
    1000
  );
  await stream.close();
  await stream.unbindActor('actor-closed', 1000);

  assert.equal(nativeUnbinds, 0);
});

test('managed stream fences a native bind that completes after transport teardown', async () => {
  const operations = new Map();
  let nextOperation = 1n;
  let releaseBind;
  const bindCanFinish = new Promise((resolve) => {
    releaseBind = resolve;
  });
  let nativeUnbinds = 0;
  const operation = (kind) => {
    const id = { high: 0n, low: nextOperation++ };
    operations.set(id.low, kind);
    return id;
  };
  const binding = {
    actor: { actorId: 'actor-bind-closed', generation: 1n },
    bindingGeneration: 9n
  };
  const service = {
    start() {},
    shutdown() {
      return 0;
    },
    close() {},
    status() {
      return {
        state: 2,
        lifecycleGeneration: 1n,
        sessionCount: 1n,
        bindingCount: 1n,
        pendingMessageCount: 0n,
        pendingByteCount: 0n,
        lastError: 0
      };
    },
    lookupActor() {
      return operation('lookup');
    },
    bindActor() {
      return operation('bind');
    },
    unbindActor(_sessionRid, _actor, bindingGeneration) {
      nativeUnbinds += 1;
      assert.equal(bindingGeneration, 9n);
      return operation('unbind');
    },
    bindings() {
      return [binding];
    },
    sendToActor() {
      throw new Error('closed binding must not send');
    }
  };
  const completions = {
    async submit(work) {
      const id = work();
      const kind = operations.get(id.low);
      if (kind === 'bind') await bindCanFinish;
      return {
        terminalResult: 0,
        failureCode: 0,
        operationKind: 0,
        kindData:
          kind === 'lookup'
            ? {
                kind: 'actorLookupCompletion',
                location: {
                  actor: {
                    actorId: 'actor-bind-closed',
                    generation: 1n,
                    nodeRid: 'node-a'
                  }
                }
              }
            : null,
        parts: []
      };
    }
  };
  const stream = new framework.ZLinkManagedStream(
    {
      send() {
        return true;
      },
      async submit() {},
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    },
    'session-rid',
    undefined,
    service,
    completions
  );

  const bindingAttempt = stream.bindActor(
    {
      actorId: 'actor-bind-closed',
      objectGeneration: 1n,
      meshName: 'play',
      nodeRid: 'node-a'
    },
    1000
  );
  await new Promise((resolve) => setImmediate(resolve));
  stream.markTransportClosed();
  releaseBind();

  await assert.rejects(bindingAttempt, (error) => {
    assert.equal(
      framework.internalFrameworkErrorKind(error),
      framework.ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
    return true;
  });
  assert.equal(nativeUnbinds, 1);
  await assert.rejects(() => stream.sendBoundActor('actor-bind-closed', []));
});

test('managed stream accepts an internal unbind result after the exact delivery is gone', async () => {
  const operations = new Map();
  let nextOperation = 1n;
  let bound = true;
  const operation = (kind) => {
    const id = { high: 0n, low: nextOperation++ };
    operations.set(id.low, kind);
    return id;
  };
  const service = {
    start() {},
    shutdown() {
      return 0;
    },
    close() {},
    status() {
      return {
        state: 2,
        lifecycleGeneration: 1n,
        sessionCount: 1n,
        bindingCount: bound ? 1n : 0n,
        pendingMessageCount: 0n,
        pendingByteCount: 0n,
        lastError: 0
      };
    },
    lookupActor() {
      return operation('lookup');
    },
    bindActor() {
      return operation('bind');
    },
    unbindActor() {
      bound = false;
      return operation('unbind');
    },
    bindings() {
      return bound
        ? [
            {
              sessionRid: 'session-rid',
              actor: { actorId: 'actor-stale', generation: 1n },
              bindingGeneration: 1n,
              membershipEpoch: 1n
            }
          ]
        : [];
    },
    sendToActor() {
      return 0;
    }
  };
  const completions = {
    async submit(operation) {
      const id = operation();
      const kind = operations.get(id.low);
      return {
        terminalResult: kind === 'unbind' ? RequestResult.InternalError : 0,
        failureCode: kind === 'unbind' ? code.requestFailed : code.none,
        operationKind: 0,
        kindData:
          kind === 'lookup'
            ? {
                kind: 'actorLookupCompletion',
                location: {
                  actor: {
                    actorId: 'actor-stale',
                    generation: 1n,
                    nodeRid: 'node-a'
                  }
                }
              }
            : null,
        parts: []
      };
    }
  };
  const stream = new framework.ZLinkManagedStream(
    {
      sendTimeoutMs: 1000,
      sendHighWaterMark: 16,
      onSendReady() {},
      send() {
        return true;
      },
      async submit() {},
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    },
    'session-rid',
    undefined,
    service,
    completions
  );

  await stream.bindActor(
    {
      actorId: 'actor-stale',
      objectGeneration: 1n,
      meshName: 'play',
      nodeRid: 'node-a'
    },
    1000
  );
  await assert.doesNotReject(() => stream.unbindActor('actor-stale', 1000));
});

test('ZLinkStreamBindingRuntime creates dotnet-shaped session context and closes through stream', async () => {
  let closed = 0;
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext({
    sessionId: 'session-1',
    routingId: 'rid-1',
    localAddr: 'tcp://local',
    remoteAddr: 'tcp://remote',
    write() {
      return true;
    },
    async close() {
      closed += 1;
    }
  });

  assert.equal(context.sessionId, 'session-1');
  assert.equal(context.routingId, 'rid-1');
  assert.equal(context.localAddr, 'tcp://local');
  assert.equal(context.remoteAddr, 'tcp://remote');
  await context.close();
  assert.equal(closed, 1);
});

test('built stream runtime rejects an unbound fallback disconnect without native or transport close', async () => {
  let nativeDisconnects = 0;
  let transportDisconnects = 0;
  const runtime = new framework.ZLinkStreamBindingRuntime({
    transport: {
      async send() {
        throw new Error('unbound fallback must not send through the transport');
      },
      async disconnect() {
        transportDisconnects += 1;
      }
    },
    nativeActorNodeProvider: () => ({
      async closeActorBoundSession() {
        nativeDisconnects += 1;
      }
    })
  });
  const session = new ZLinkNativeFallbackBoundSession({
    runtime,
    routedTransport: {},
    targetProvider: () => ({
      actorRef: {
        actorId: 'actor-unbound-runtime',
        objectGeneration: 1n,
        meshName: 'mesh',
        nodeRid: 'node-a',
        bindingGeneration: 0n
      },
      remoteTarget: undefined
    }),
    nativeActorNodeProvider: () => ({
      async closeActorBoundSession() {
        nativeDisconnects += 1;
      }
    }),
    localActorProvider: () => true,
    remoteActorPacketTargetProvider: () => undefined,
    actorId: 'actor-unbound-runtime',
    reportError: () => undefined
  });

  await assert.rejects(
    () => session.disconnect(),
    (error) => error?.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(nativeDisconnects, 0);
  assert.equal(transportDisconnects, 0);
});

test('session actors bind actor refs, expose bound actors, and reject missing routing id', async () => {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(fakeStream('session-2', 'rid-2'));

  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-a',
    generation: 1
  });

  assert.equal(actor.actorId, 'actor-a');
  assert.equal(await context.actors.find('actor-a'), actor);
  assert.deepEqual(
    context.actors.bound.map((entry) => entry.actorId),
    ['actor-a']
  );

  const missingRoutingContext = runtime.createSessionContext(fakeStream('session-3', undefined));
  await assert.rejects(
    () =>
      missingRoutingContext.actors.bind({ nodeRid: 'node-a', actorId: 'actor-b', generation: 1 }),
    /routing id/
  );
});

test('managed stream actor bind opens the exact native route before local binding is visible', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime({ actorBindTimeoutMs: 1234 });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-a', generation: 1n };

  const actor = await context.actors.bind(actorRef);

  assert.equal(actor.actorId, 'actor-a');
  assert.equal(socket.boundActors.length, 1);
  const { timeoutMs } = socket.boundActors[0];
  assert.ok(timeoutMs > 0 && timeoutMs <= 1234);
  assert.deepEqual(socket.boundActors[0], {
    sessionRid: 'backend-rid',
    actor: actorRef,
    timeoutMs
  });
  assert.equal(socket.boundActorSends.length, 0);
  assert.equal(await context.actors.find('actor-a'), actor);
  assert.equal(await runtime.find('actor-a'), actor);
});

test('managed stream actor bind uses the framework request timeout by default', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );

  await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-default-timeout',
    generation: 1n
  });

  assert.ok(socket.boundActors[0].timeoutMs > 0 && socket.boundActors[0].timeoutMs <= 30_000);
});

test('runtime host passes the app request timeout to native session bind', async () => {
  const registration = framework.createFrameworkRegistration();
  registration.requestTimeoutMs = 1735;
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
  const socket = new FakeStreamSocket();
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  await context.actors.bind({ nodeRid: 'node-a', actorId: 'actor-a', generation: 1n });
  const { timeoutMs } = socket.boundActors[0];
  assert.ok(timeoutMs > 0 && timeoutMs <= 1735);
});

test('owner lookup consumes the session bind budget before native submission', async () => {
  for (const timeout of [5000, 1]) {
    const socket = new FakeStreamSocket();
    const runtime = new framework.ZLinkStreamBindingRuntime({
      actorBindTimeoutMs: timeout,
      actorAuthorityFenceResolver: async () => {
        await new Promise((resolve) => setTimeout(resolve, 80));
      }
    });
    const context = runtime.createSessionContext(
      new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
    );
    const binding = context.actors.bind({ nodeRid: 'node-a', actorId: 'actor-a', generation: 1n });
    if (timeout === 1) {
      await assert.rejects(binding, { kind: framework.ZLinkFrameworkErrorKind.DeadlineExceeded });
      assert.equal(socket.boundActors.length, 0);
    } else {
      await binding;
      assert.ok(socket.boundActors[0].timeoutMs > 0 && socket.boundActors[0].timeoutMs <= 4990);
    }
  }
});

test('managed stream remote actor bind records the remote actor ref on the stream', async () => {
  const socket = new FakeStreamSocket();
  const node = new FakeSpotNode('node-local');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    actorBindTimeoutMs: 1234,
    nativeActorNodeProvider: () => node
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actorRef = { nodeRid: 'node-remote', actorId: 'actor-a', generation: 1n };

  const actor = await context.actors.bind(actorRef);

  assert.equal(actor.actorId, 'actor-a');
  assert.equal(socket.boundActors.length, 1);
  const { timeoutMs } = socket.boundActors[0];
  assert.ok(timeoutMs > 0 && timeoutMs <= 1234);
  assert.deepEqual(socket.boundActors[0], {
    sessionRid: 'backend-rid',
    actor: actorRef,
    timeoutMs
  });
  assert.deepEqual(node.remoteSessionBinds, []);
  assert.equal(await context.actors.find('actor-a'), actor);
});

test('managed stream remote binding keeps the opaque backend session routing id', async () => {
  const socket = new FakeStreamSocket();
  const backendSessionRid = zlink.RoutingId.from(Buffer.from([0x00, 0x81, 0xfe, 0x7f]));
  const confirmedActorIds = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    actorBindTimeoutMs: 1234,
    confirmRemoteActorSessionBinding: async (actor) => {
      confirmedActorIds.push(actor.actorId);
    }
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, backendSessionRid)
  );
  const actorRef = { nodeRid: 'node-remote', actorId: 'actor-opaque-session', generation: 1n };

  await context.actors.bind(actorRef);

  assert.equal(context.sessionId, backendSessionRid.toHex());
  assert.equal(confirmedActorIds[0], actorRef.actorId);
  assert.equal(socket.boundActors[0].sessionRid, backendSessionRid);
});

test('initial managed stream actor bind waits for remote Session route admission', async () => {
  const socket = new FakeStreamSocket();
  let releaseConfirmation;
  let confirmationStarted = false;
  const confirmation = new Promise((resolve) => {
    releaseConfirmation = resolve;
  });
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async confirmRemoteActorSessionBinding(_actor, _signal, options) {
      confirmationStarted = true;
      assert.equal(options.waitForAcknowledgement, true);
      await confirmation;
    }
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  let completed = false;

  const binding = context.actors
    .bind({
      nodeRid: 'node-remote',
      actorId: 'actor-confirm-before-return',
      generation: 1n
    })
    .then(() => {
      completed = true;
    });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(confirmationStarted, true);
  assert.equal(completed, false);
  releaseConfirmation();
  await binding;
  assert.equal(completed, true);
});

test('remote Session Actor binding submits command 38 to the Actor owner', async (t) => {
  const { actor, bind, requests, stream } = actorCommand38Fixture(t);
  await bind();

  assert.equal(requests.length, 1);
  const [{ meshName, targetNodeRid, command, parts }] = requests;
  assert.equal(meshName, actor.meshName);
  assert.equal(targetNodeRid, actor.nodeRid);
  assert.equal(parts.length, 1);
  assert.equal(command.kind, 'boundSessionBind');
  assert.ok(command.correlation > 0n);
  assert.equal(command.sessionRid, 'session-rid');
  assert.deepEqual(command.actor, {
    actor: { actorId: actor.actorId, generation: 3n, nodeRid: actor.nodeRid },
    targetNodeGeneration: 5n,
    authorityOwnerGeneration: 9n,
    ownerLeaseGeneration: 10n
  });
  assert.deepEqual(command.binding, { state: 'active', generation: 1n });
  const binding = stream.actorBinding(actor.actorId);
  assert.equal(binding.sessionOwnerNodeRid, 'session-node');
  assert.equal(binding.sessionRid, 'session-rid');
  assert.equal(binding.bindingGeneration, 1n);
});

test('remote Session Actor binding waits for the command 38 terminal', async (t) => {
  let acknowledge;
  const replyGate = new Promise((resolve) => {
    acknowledge = resolve;
  });
  const { bind, requests, stream, actor } = actorCommand38Fixture(t, async (command) => {
    await replyGate;
    return actorBindingReply(command);
  });
  let completed = false;
  const binding = bind().then(() => {
    completed = true;
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(requests.length, 1);
  assert.equal(stream.actorBinding(actor.actorId), undefined);
  assert.equal(completed, false);
  acknowledge();
  await binding;
  assert.equal(completed, true);
  assert.equal(stream.actorBinding(actor.actorId).bindingGeneration, 1n);
});

test('remote Session Actor binding rejection preserves the command 38 failure classification', async (t) => {
  const lastFailure = 'actor does not hold a current session binding';
  const {
    internalFrameworkWireReply
  } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  let replyError = internalFrameworkWireReply(
    framework.ZLinkFrameworkInternalErrorKind.ActorSessionNotBound
  );
  const { bind, requests } = actorCommand38Fixture(t, (command) => [
    serviceStatefulWire.encodeStatefulReply(
      command.correlation, replyError.terminalResult, replyError.failureCode, replyError.tail
    )
  ]);

  await assert.rejects(bind, (error) => {
    assert.ok(error instanceof framework.ZLinkFrameworkException);
    assert.notEqual(error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
    assert.equal(
      framework.internalFrameworkErrorKind(error),
      framework.ZLinkFrameworkInternalErrorKind.ActorSessionNotBound
    );
    assert.match(error.message, /native session bind failed/);
    return true;
  });

  replyError = internalFrameworkWireReply(framework.ZLinkFrameworkInternalErrorKind.RequestFailed);
  await assert.rejects(bind, (error) => {
    assert.ok(error instanceof framework.ZLinkFrameworkException);
    assert.notEqual(error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    assert.equal(
      framework.internalFrameworkErrorKind(error),
      framework.ZLinkFrameworkInternalErrorKind.RequestFailed
    );
    assert.match(error.message, /native session bind failed/);
    return true;
  });

  replyError = {
    ...internalFrameworkWireReply(framework.ZLinkFrameworkInternalErrorKind.RequestRejected),
    tail: { kind: 'streamBindRejected', rejectionMessage: lastFailure }
  };
  await assert.rejects(bind, (error) => {
    assert.ok(error instanceof framework.ZLinkFrameworkException);
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.Rejected);
    assert.equal(error.message, lastFailure);
    return true;
  });
  assert.equal(requests.length, 3);
});

test('initial managed stream actor bind removes its provisional route and surfaces an acknowledged confirmation failure', async () => {
  // Spec 20: the first bind has no current route to preserve. It only becomes
  // current after the Actor owner accepts it, so the relay's typed failure is
  // the public bind failure and the provisional native/local binding is gone.
  const socket = new FakeStreamSocket();
  const confirmationFailure = new framework.ZLinkFrameworkException(
    framework.ZLinkFrameworkErrorKind.InvalidOperation,
    'remote session binding was rejected'
  );
  const runtime = new framework.ZLinkStreamBindingRuntime({
    confirmRemoteActorSessionBinding: async (_actor, _signal, options) => {
      assert.equal(options.waitForAcknowledgement, true);
      throw confirmationFailure;
    }
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );

  await assert.rejects(
    () =>
      context.actors.bind({
        nodeRid: 'node-remote',
        actorId: 'actor-confirm-nack-observed',
        generation: 1n
      }),
    (error) => error === confirmationFailure
  );
  assert.equal(await context.actors.find('actor-confirm-nack-observed'), undefined);
  assert.equal(await runtime.find('actor-confirm-nack-observed'), undefined);
  assert.deepEqual(socket.unboundActors, ['actor-confirm-nack-observed']);
});

test('remote Session Actor binding propagates the first command 38 submit failure', async (t) => {
  const sendFailure = new Error('route send failed');
  const { bind, requests } = actorCommand38Fixture(t, () => {
    throw sendFailure;
  });

  await assert.rejects(bind, (error) => error === sendFailure);
  assert.equal(requests.length, 1);
});

// Session–Actor binding §5·§6: the Actor binding control (command 38) installs the binding; the
// relay confirmation only acknowledges it.
test('remote actor session binding confirmation leaves the command 38 binding unchanged', async () => {
  let writes = 0;
  const actorRef = {
    nodeRid: 'actor-node', actorId: 'actor-bind-route', objectGeneration: 4n, meshName: 'actor.route'
  };
  const { host, relay, meshRuntime } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'actor.route' }]
    })
  });
  meshRuntime.primaryMeshNode = { status: () => ({ routingId: 'session-node' }) };
  host.setActorManager({
    getState() {
      return {
        installBoundSessionBinding() { writes += 1; },
        retireBoundSessionBinding() { writes += 1; }
      };
    }
  });
  const binding = actorRelayBinding(actorRef, 'session-rid', 'session-node', 5n);
  assert.equal(
    await relay.actorPackets.confirmRemoteSessionBinding(
      actorRef, undefined, { binding }
    ),
    undefined
  );
  assert.equal(writes, 0);
});

test('managed stream local actor bind does not relay a remote ownership marker', async () => {
  const socket = new FakeStreamSocket();
  const node = new FakeSpotNode('node-local');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    nativeActorNodeProvider: () => node
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );

  await context.actors.bind({ nodeRid: 'node-local', actorId: 'actor-local', generation: 1n });

  assert.equal(socket.boundActors.length, 1);
  assert.equal(socket.boundActorSends.length, 0);
});

test('managed stream actor rebind is idempotent for the same actor ref', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime({ actorBindTimeoutMs: 1234 });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-a', generation: 1n };

  await context.actors.bind(actorRef);
  await runtime.rebindActor(actorRef);

  assert.equal(socket.boundActors.length, 1);
  const { sessionRid, actor } = socket.boundActors[0];
  assert.equal(sessionRid, 'backend-rid');
  assert.deepEqual(actor, actorRef);
  // Remaining part of the bind budget; the exact value depends on the wall clock.
  assert.ok(socket.boundActors[0].timeoutMs > 0 && socket.boundActors[0].timeoutMs <= 1234);
});

test('managed stream actor route commit preserves the physical binding for a new owner', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime({ actorBindTimeoutMs: 1234 });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-a', generation: 1n };

  const actor = await context.actors.bind(actorRef);
  await runtime.commitActorRoute({ ...actorRef, nodeRid: 'node-b' });

  // Session–Actor binding §4: relocation is a route change, not a rebind.
  assert.equal(await context.actors.find(actorRef.actorId), actor);
  assert.equal(actor.ref.nodeRid, 'node-b');
  assert.equal(socket.boundActors.length, 1);
  const { sessionRid, actor: boundActor } = socket.boundActors[0];
  assert.equal(sessionRid, 'backend-rid');
  assert.deepEqual(boundActor, actorRef);
  // Remaining part of the bind budget; the exact value depends on the wall clock.
  assert.ok(socket.boundActors[0].timeoutMs > 0 && socket.boundActors[0].timeoutMs <= 1234);
  assert.equal(socket.boundActorSends.length, 0);
});

test('managed stream actor bind failure does not create stale local binding', async () => {
  const socket = new FakeStreamSocket();
  const typedFailure = new framework.ZLinkFrameworkException(
    framework.ZLinkFrameworkErrorKind.DeadlineExceeded,
    'native bind deadline exceeded'
  );
  socket.bindError = typedFailure;
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );

  await assert.rejects(
    () => context.actors.bind({ nodeRid: 'node-a', actorId: 'actor-a', generation: 1n }),
    (error) => {
      assert.equal(error, typedFailure);
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
      return true;
    }
  );

  assert.equal(await context.actors.find('actor-a'), undefined);
  assert.equal(await runtime.find('actor-a'), undefined);
});

test('initial managed stream remote bind deadline failure does not leave a provisional binding', async () => {
  const operations = [];
  let nativeActor;
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor(_sessionRid, actor) {
      operations.push(`bind:${actor.actorId}`);
      nativeActor = actor;
    },
    async unbindActor(_sessionRid, actorId) {
      operations.push(`unbind:${actorId}`);
      nativeActor = undefined;
    },
    sendBoundActor() {
      return true;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async confirmRemoteActorSessionBinding() {
      throw new Error('remote bound session bind confirmation failed');
    }
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid')
  );

  await assert.rejects(
    () =>
      context.actors.bind({
        nodeRid: 'remote-node',
        actorId: 'actor-relay-fail',
        generation: 1n
      }),
    /remote bound session bind confirmation failed/
  );

  assert.equal(nativeActor, undefined);
  assert.equal(await context.actors.find('actor-relay-fail'), undefined);
  assert.equal(await runtime.find('actor-relay-fail'), undefined);
  assert.deepEqual(operations, ['bind:actor-relay-fail', 'unbind:actor-relay-fail']);
});

for (const [state, expected] of [
  ['missing', framework.ZLinkFrameworkErrorKind.NotFound],
  ['reserved', framework.ZLinkFrameworkErrorKind.Unavailable]
]) {
  test(`runtime host STREAM bind classifies ${state} Store authority`, async () => {
    const { host } = createMeshHost({ registration: framework.createFrameworkRegistration() });
    let reads = 0;
    const store = {
      async readAuthority() {
        reads++;
        return state === 'missing'
          ? { kind: 'missing', storeNow: new Date(0) }
          : { kind: 'snapshot', allocation: { state } };
      }
    };
    const resolvers = new framework.ZLinkStoreLocationResolvers({
      stores: { authorityStore: store }
    });
    host.createActorLocationResolver = () => resolvers;
    const stream = new framework.ZLinkManagedStream({
      async bindActor() {
        throw new framework.ZLinkFrameworkException(
          framework.ZLinkFrameworkErrorKind.Unavailable,
          'The Actor route is unavailable.'
        );
      }
    }, 'session-owner');
    const context = host.streamBindingRuntime.createSessionContext(stream);

    await assert.rejects(
      context.actors.bind({
        actorId: 'bind-target',
        objectGeneration: 7n,
        meshName: 'play',
        nodeRid: 'actor-owner'
      }),
      { kind: expected }
    );
    assert.equal(reads, 1);
    assert.equal(await context.actors.find('bind-target'), undefined);
  });
}

test('runtime host bindOrGet preserves the Store error and previous binding', async (t) => {
  const { host } = createMeshHost({ registration: framework.createFrameworkRegistration() });
  const actor = {
    actorId: 'bind-target',
    objectGeneration: 7n,
    meshName: 'play',
    nodeRid: 'actor-owner'
  };
  const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');
  const snapshot = {
    kind: 'snapshot',
    objectGeneration: actor.objectGeneration,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    ownerId: 'owner',
    storeVersion: { value: 'v1' },
    payload: actorAuthorityPayload(actor.actorId, {
      meshName: actor.meshName,
      nodeRid: actor.nodeRid,
      nodeLifecycleGeneration: 1n,
      owner: { ownerId: 'owner', leaseGeneration: 1n }
    }, 'ready'),
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: actor.meshName, rid: actor.nodeRid },
      descriptorLifecycleGeneration: 1n
    }
  };
  let authority = snapshot;
  host.createActorLocationResolver = () => resolver;
  const resolver = new framework.ZLinkStoreLocationResolvers({
    stores: { authorityStore: { readAuthority: async () => authority } },
    leaseTracker: { ownerTokenLeaseDeadlineMs: async () => 1000 },
    monotonicNowMs: () => 0
  });
  const stream = new framework.ZLinkManagedStream({ async bindActor() {} }, 'session-owner');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  const bound = await context.actors.bind(actor);

  await t.test('different ObjectGeneration', async () => {
    await assert.rejects(
      context.actors.bindOrGet({ ...actor, objectGeneration: 8n }),
      { kind: framework.ZLinkFrameworkErrorKind.InvalidOperation }
    );
    assert.equal(await context.actors.find(actor.actorId), bound);
  });
  await t.test('missing authority', async () => {
    authority = { kind: 'missing', storeNow: new Date(0) };
    await assert.rejects(
      context.actors.bindOrGet({ ...actor, nodeRid: 'new-owner' }),
      { kind: framework.ZLinkFrameworkErrorKind.NotFound }
    );
    assert.equal(await context.actors.find(actor.actorId), bound);
  });
});

function actorBoundSession(options, state) {
  return state.ensureContext(() => new DefaultZLinkActorContext(
    state,
    options.joinCoordinator,
    options.boundSessionFactory,
    options.messageSerializers,
    options.actorMeshNameProvider
  )).boundSession;
}

function actorStateWithBoundSession({ actor, nativeActorRef, boundSession, locationGeneration }) {
  const actorId = nativeActorRef?.actorId ?? actor?.actorId ?? 'remote-actor';
  const state = new framework.ZLinkActorRuntimeState(actorId);
  if (nativeActorRef !== undefined) state.setNativeActorRef(nativeActorRef);
  if (actor !== undefined) {
    const context = { actorId };
    state.bindActor({ ...actor, context }, context);
  }
  if (locationGeneration !== undefined) state.setLocationGeneration(locationGeneration);
  state.boundSessionValue = boundSession;
  return state;
}

test('runtime host bound session uses local stream route before native SessionRelay', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-native', generation: 7n };
  const nativeSends = [];
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession(actor, bindingGeneration, parts, flags) {
        nativeSends.push({
          actor,
          bindingGeneration,
          frame: decodeFrame(bytesOf(parts[0])),
          flags
        });
        return zlink.SubmitResult.Ok;
      },
      async closeActorBoundSession() {}
    }
  });

  const stream = recordingStream('session-native', 'rid-native');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  await context.actors.bind(actorRef);

  const state = new framework.ZLinkActorRuntimeState(actorRef.actorId);
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });
  const submit = actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  await submit;
  assert.equal(nativeSends.length, 0);
  assert.equal(stream.writes.length, 1);
  const frame = decodeFrame(bytesOf(stream.writes[0]));
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(frame.header.name, 'Notify');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { ok: true });
});

test('runtime host local actor falls back to native SessionRelay when no JavaScript route exists', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-native', generation: 7n };
  const nativeSends = [];
  const routeCalls = [];
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.send = (routerChannelId, targetNodeRid, packetName, message, signal) => {
    routeCalls.push({ routerChannelId, targetNodeRid, packetName, message, signal });
    return Promise.resolve({ ok: true });
  };
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession(actor, bindingGeneration, parts, flags) {
        nativeSends.push({
          actor,
          bindingGeneration,
          frame: decodeFrame(bytesOf(parts[0])),
          flags
        });
        return zlink.SubmitResult.Ok;
      },
      async closeActorBoundSession() {}
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: { sessionNodeRid: actorRef.nodeRid, bindingGeneration: 11n }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  const result = await actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  assert.equal(result, undefined);
  assert.equal(nativeSends.length, 1);
  assert.equal(routeCalls.length, 0);
  assert.deepEqual(nativeSends[0].actor, actorRef);
  assert.equal(nativeSends[0].bindingGeneration, 11n);
  assert.equal(nativeSends[0].flags, 1);
  assert.equal(nativeSends[0].frame.header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(nativeSends[0].frame.header.name, 'Notify');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(nativeSends[0].frame.payload)), {
    ok: true
  });
});

test('native bound-session send awaits binding admission without Framework retry ownership', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-native-ready', generation: 7n };
  let attempts = 0;
  let releaseAdmission;
  const admission = new Promise((resolve) => {
    releaseAdmission = resolve;
  });
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession() {
        attempts += 1;
        return admission;
      }
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: { sessionNodeRid: actorRef.nodeRid, bindingGeneration: 11n }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  const submit = actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(attempts, 1, 'Framework must await the binding admission Promise once');
  releaseAdmission(zlink.SubmitResult.Ok);

  assert.equal(await submit, undefined);
  assert.equal(attempts, 1);
});

test('native bound-session send does not add an abort owner after binding admission starts', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-native-cancel', generation: 7n };
  let attempts = 0;
  let releaseAdmission;
  const admission = new Promise((resolve) => {
    releaseAdmission = resolve;
  });
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession() {
        attempts += 1;
        return admission;
      }
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: { sessionNodeRid: actorRef.nodeRid, bindingGeneration: 12n }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });
  const controller = new AbortController();
  const submit = actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit(controller.signal);

  await waitForCondition(() => attempts === 1, 'first native bound-session admission');
  controller.abort();
  releaseAdmission(zlink.SubmitResult.Ok);
  assert.equal(await submit, undefined);
  assert.equal(attempts, 1);
});

test('native bound-session send propagates binding admission failure without retry', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-native-timeout', generation: 7n };
  let attempts = 0;
  const bindingFailure = new Error('binding admission timed out');
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration({
      spotNodes: {
        play: {
          router: {
            bind: 'inproc://native-bound-session-timeout',
            sendTimeoutMs: 5
          }
        }
      }
    })
  });
  Object.assign(hostMesh, {
    primaryMeshName: 'play',
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession() {
        attempts += 1;
        return Promise.reject(bindingFailure);
      }
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: { sessionNodeRid: actorRef.nodeRid, bindingGeneration: 13n }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  await assert.rejects(
    () =>
      actorBoundSession(host.createActorManagerOptions(), state)
        .send({ ok: true })
        .packetName('Notify')
        .submit(),
    (error) => error === bindingFailure
  );
  assert.equal(attempts, 1);
});

test('runtime host bound session uses routed Session target before native SessionRelay', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-routed', generation: 7n };
  const sessionNodeRid = zlink.RoutingId.from('session-node');
  const sessionSpotId = zlink.RoutingId.from('session-entry');
  const nativeSends = [];
  const routeCalls = [];
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = async (
    routerChannelId,
    targetNodeRid,
    packetName,
    message,
    signal
  ) => {
    routeCalls.push({
      routerChannelId,
      targetNodeRid,
      packetName,
      message,
      signal
    });
    return { ok: true };
  };
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession(actor, parts, flags) {
        nativeSends.push({ actor, parts, flags });
        return zlink.SubmitResult.Ok;
      },
      async closeActorBoundSession() {}
    }
  });
  const state = actorStateWithBoundSession({
    nativeActorRef: actorRef,
    boundSession: {
      routerChannelId: 'room.route',
      targetNodeRid: sessionNodeRid,
      spotId: sessionSpotId
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  const submit = actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  assert.equal(nativeSends.length, 0);
  await waitForCondition(() => routeCalls.length === 1, 'routed bound session submit');
  assert.equal(routeCalls.length, 1);
  assert.equal(routeCalls[0].routerChannelId, 'room.route');
  assert.equal(String(routeCalls[0].targetNodeRid), 'session-node');
  assert.equal(routeCalls[0].packetName, '__zlink.actor.bound_session.send');
  assert.equal(decodeFrame(Buffer.from(routeCalls[0].message.frame, 'base64')).header.name, 'Notify');
});

test('runtime host local Actor uses native command 36 for its remote Session owner', async () => {
  const actorRef = { nodeRid: 'node-local', actorId: 'actor-native-bound', generation: 7n };
  const nativeSends = [];
  const routeCalls = [];
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = async (...args) => {
    routeCalls.push(args);
    return { status: ZLinkSubmitStatus.Submitted };
  };
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession(actor, bindingGeneration, parts, flags) {
        nativeSends.push({ actor, bindingGeneration, parts, flags });
        return zlink.SubmitResult.Ok;
      },
      async closeActorBoundSession() {}
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: {
      bindingGeneration: 11n,
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-entry'
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  await actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  assert.equal(nativeSends.length, 1);
  assert.equal(nativeSends[0].actor.actorId, actorRef.actorId);
  assert.equal(nativeSends[0].bindingGeneration, 11n);
  assert.equal(decodeFrame(nativeSends[0].parts[0].data()).header.name, 'Notify');
  assert.equal(routeCalls.length, 0);
});

// Session–Actor binding §8.1: the Session owner validates current binding identity;
// Actor pushes are submitted immediately while relocation holds only Session-to-Actor ingress.
test('runtime host local relocated Actor pushes to its Session owner without waiting for command 44', async () => {
  const actorRef = { nodeRid: 'node-local', actorId: 'actor-sealed-bound', generation: 7n };
  const nativeSends = [];
  const routeCalls = [];
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = async (...args) => {
    routeCalls.push(args);
    return { status: ZLinkSubmitStatus.Submitted };
  };
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession(actor, bindingGeneration, parts, flags) {
        nativeSends.push({ actor, bindingGeneration, parts, flags });
        return zlink.SubmitResult.Ok;
      },
      async closeActorBoundSession() {}
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-entry',
      sessionNodeRid: 'session-node',
      sessionRid: 'session-rid',
      bindingGeneration: 11n
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  await actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  assert.equal(nativeSends.length, 1);
  assert.equal(nativeSends[0].actor.actorId, actorRef.actorId);
  assert.equal(nativeSends[0].bindingGeneration, 11n);
  assert.equal(decodeFrame(nativeSends[0].parts[0].data()).header.name, 'Notify');
  assert.equal(routeCalls.length, 0);
});

test('runtime host bound session disconnect awaits the native close terminal for its current binding', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-routed-disconnect', generation: 7n };
  const nativeDisconnects = [];
  const registration = framework.createFrameworkRegistration();
  registration.requestTimeoutMs = 1234;
  const { host, meshRuntime: hostMesh } = createMeshHost({ registration });
  host.routeTransport.requestRawToSpot = () =>
    assert.fail('close must use command 54, not a forged disconnect notification');
  let finishClose;
  const closed = new Promise((resolve) => {
    finishClose = resolve;
  });
  Object.assign(hostMesh, {
    meshCompletionTable: () => ({
      async submit(start) {
        start();
        await closed;
        return { terminalResult: 0, failureCode: 0, parts: [] };
      }
    }),
    primaryMeshNode: {
      closeActorBoundSession(actor, generation, timeoutMs) {
        nativeDisconnects.push({ actor, generation, timeoutMs });
        return { high: 1n, low: 1n };
      }
    }
  });
  const state = actorStateWithBoundSession({
    nativeActorRef: actorRef,
    boundSession: { bindingGeneration: 9n }
  });
  state.remoteBoundSessionTargetFor = () => ({ bindingGeneration: 8n });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });
  let completed = false;
  const close = actorBoundSession(host.createActorManagerOptions(), state)
    .disconnect()
    .then(() => {
      completed = true;
    });
  await Promise.resolve();
  assert.equal(completed, false);
  assert.equal(nativeDisconnects.length, 1);
  assert.equal(nativeDisconnects[0].actor.generation, 7n);
  assert.equal(nativeDisconnects[0].generation, 9n);
  assert.equal(nativeDisconnects[0].timeoutMs, 1234);
  finishClose();
  await close;
});

test('runtime host bound session uses routed Session target before stale local route', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-routed-local', generation: 7n };
  const routeCalls = [];
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = async (
    routerChannelId,
    targetNodeRid,
    packetName,
    message,
    signal
  ) => {
    routeCalls.push({
      routerChannelId,
      targetNodeRid,
      packetName,
      message
    });
    return { ok: true };
  };
  const stream = recordingStream('session-stale', 'rid-stale');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  await context.actors.bind(actorRef);
  const state = actorStateWithBoundSession({
    nativeActorRef: actorRef,
    boundSession: {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-entry'
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  assert.equal(stream.writes.length, 0);
  await waitForCondition(() => routeCalls.length === 1, 'routed bound session submit');
  assert.equal(routeCalls.length, 1);
  assert.equal(routeCalls[0].routerChannelId, 'room.route');
  assert.equal(routeCalls[0].packetName, '__zlink.actor.bound_session.send');
  assert.equal(decodeFrame(Buffer.from(routeCalls[0].message.frame, 'base64')).header.name, 'Notify');
});

test('runtime host local actor keeps its current stream route when a remote packet target is present', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-local-current', generation: 7n };
  const routeCalls = [];
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.requestToSpot = (...args) => prepareZLinkRequestReply((async () => {
    routeCalls.push(args);
    return { ok: true };
  })(), identityRequestReply);
  const stream = recordingStream('session-current', 'rid-current');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  await context.actors.bind(actorRef);
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: {
      routerChannelId: 'room.route',
      targetNodeRid: 'remote-node',
      spotId: 'remote-entry'
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  const submit = actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  await submit;
  assert.equal(stream.writes.length, 1);
  assert.equal(routeCalls.length, 0);
});

test('runtime host bound session uses Spot route target even when route channel send is available', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-routed-rid', generation: 7n };
  const routeSends = [];
  const spotSends = [];
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: ['room.route']
    })
  });
  host.routeTransport.send = (routerChannelId, targetNodeRid, packetName, message, signal) => {
    routeSends.push({ routerChannelId, targetNodeRid, packetName, message, signal });
    return Promise.resolve();
  };
  host.routeTransport.submitInfrastructure = async (
    routerChannelId,
    targetNodeRid,
    packetName,
    request,
    signal
  ) => {
    spotSends.push({
      routerChannelId,
      targetNodeRid,
      packetName,
      message: request,
      signal
    });
    return { ok: true };
  };
  const state = actorStateWithBoundSession({
    nativeActorRef: actorRef,
    boundSession: {
      routerChannelId: 'room.route',
      targetNodeRid: zlink.RoutingId.from('session-node'),
      spotId: zlink.RoutingId.from('session-entry')
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  assert.equal(routeSends.length, 0);
  await waitForCondition(() => spotSends.length === 1, 'Spot bound session submit');
  assert.equal(spotSends.length, 1);
  assert.equal(spotSends[0].routerChannelId, 'room.route');
  assert.equal(String(spotSends[0].targetNodeRid), 'session-node');
  assert.equal(spotSends[0].packetName, '__zlink.actor.bound_session.send');
});

test('runtime host local spot join preserves routed Session target for stream-bound actor', async () => {
  class PlayerActor {
    constructor(actorId, context) {
      this.actorId = actorId;
      this.context = context;
    }
  }
  class PlayerFactory {
    async create(context) {
      return new PlayerActor(context.actorId, context);
    }
  }

  const actorRef = {
    nodeRid: zlink.RoutingId.from('play-node'),
    actorId: 'actor-routed-local-join',
    generation: 7n
  };
  const remoteTarget = {
    routerChannelId: 'room.route',
    targetNodeRid: zlink.RoutingId.from('session-node'),
    spotId: zlink.RoutingId.from('session-entry'),
    sessionNodeRid: zlink.RoutingId.from('session-node'),
    sessionRid: zlink.RoutingId.from('session-rid'),
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 3n
  };
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  const manager = new framework.DefaultZLinkActorManager(
    {
      actorFactories: new Map([['player', PlayerFactory]]),
      actorMeshNameProvider: () => 'play'
    },
    detachedTaskRunner
  );
  host.setActorManager(manager);
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      status: () => ({ routingId: zlink.RoutingId.from('play-node') }),
      actorLookup() {
        return undefined;
      },
      createActor(actorId) {
        return { nodeRid: zlink.RoutingId.from('play-node'), actorId, generation: 1n };
      }
    }
  });

  await manager.getOrCreateWithNativeRef('actor-routed-local-join', 'player', actorRef);
  manager.getState('actor-routed-local-join').installBoundSessionBinding(remoteTarget);

  await host
    .createSpotManagerOptions()
    .actorTransferRuntime.getOrCreateRoutedActor('actor-routed-local-join', 'player');

  const binding = manager.getState('actor-routed-local-join').remoteBoundSessionTarget;
  assert.equal(binding.routerChannelId, remoteTarget.routerChannelId);
  assert.equal(binding.sessionRid, remoteTarget.sessionRid);
  assert.equal(binding.bindingGeneration, remoteTarget.bindingGeneration);
});

test('runtime host local actor uses its current routed session target', async () => {
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-native', generation: 7n };
  const routed = [];
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = async (
    routerChannelId,
    targetNodeRid,
    packetName,
    payload
  ) => {
    routed.push({ routerChannelId, targetNodeRid, packetName, payload });
    return { ok: true };
  };
  host.streamBindingRuntime = new framework.ZLinkStreamBindingRuntime({ actorBindTimeoutMs: 100 });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession() {
        throw new Error('native binding must not replace the current routed session target');
      },
      async closeActorBoundSession() {}
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: {
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-entry'
    }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });

  actorBoundSession(host.createActorManagerOptions(), state)
    .send({ ok: true })
    .packetName('Notify')
    .submit();

  await waitForCondition(() => routed.length === 1, 'routed bound session send');
  assert.equal(routed[0].routerChannelId, 'room.route');
  assert.equal(routed[0].targetNodeRid, 'session-node');
  assert.equal(routed[0].packetName, '__zlink.actor.bound_session.send');
  assert.equal(decodeFrame(Buffer.from(routed[0].payload.frame, 'base64')).header.name, 'Notify');
  assert.deepEqual(JSON.parse(decodeFrame(Buffer.from(routed[0].payload.frame, 'base64')).payload), { ok: true });
});

test('local actor push preserves native target-not-found after its remote session route is removed', async () => {
  const actorRef = { nodeRid: 'actor-node', actorId: 'actor-disconnected-local', generation: 1n };
  let nativeAttempts = 0;
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  host.streamBindingRuntime = new framework.ZLinkStreamBindingRuntime({ actorBindTimeoutMs: 1 });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      sendActorBoundSession() {
        nativeAttempts += 1;
        return zlink.SubmitResult.NotFound;
      }
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId: actorRef.actorId },
    nativeActorRef: actorRef,
    boundSession: { sessionNodeRid: actorRef.nodeRid, bindingGeneration: 11n }
  });
  host.setActorManager({ getState: (id) => id === actorRef.actorId ? state : undefined });
  await assert.rejects(
    () =>
      actorBoundSession(host.createActorManagerOptions(), state)
        .send({ stale: true })
        .packetName('Notify')
        .submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(nativeAttempts, 1);
});

test('actor response compression reaches local, native, and remote bound-session transports', async () => {
  const streamCalls = [];
  const remotePayloads = [];
  const remoteTargets = [];
  let localAccepted = true;
  let remoteBoundSessionTarget;
  let actorStateAvailable = true;
  const frameMessages = new framework.ZLinkStreamBindingRuntime({});
  const streamRuntime = {
    createJsonFrameMessage: frameMessages.createJsonFrameMessage.bind(frameMessages),
    async sendLocalBoundSessionFrame(...args) {
      streamCalls.push({ kind: 'frame', args });
      return true;
    },
    sendLocalBoundSessionResponse(...args) {
      streamCalls.push({ kind: 'local', args });
      return localAccepted;
    },
    async sendNativeBoundSessionResponse(...args) {
      streamCalls.push({ kind: 'native', args });
    }
  };
  const relay = new ZLinkRemoteBoundSessionRelay({
    currentOwner: () => undefined,
    routeTransport: {
      async submit(routerChannelId, targetNodeRid, packetName, payload) {
        remoteTargets.push({ routerChannelId, targetNodeRid, packetName });
        remotePayloads.push(payload);
        return { status: 'submitted' };
      }
    },
    streamBindingRuntime: () => streamRuntime,
    actorManager: () => ({
      getState() {
        if (!actorStateAvailable) return undefined;
        return {
          nativeActorRef: { nodeRid: 'node-a', actorId: 'actor-compress', objectGeneration: 1n },
          meshName: 'route-main',
          boundSessionBindingGeneration: 1n,
          remoteBoundSessionTarget
        };
      }
    }),
    actorSessionNode: () => ({}),
    destroyedActorRefs: new Map(),
    boundSessionFactory() {
      throw new Error('bound session factory must not be used by response delivery');
    },
    updateRemoteActorPacketTarget() {},
    actorPacketTargetForState: () => undefined
  });
  const actor = { context: { actorId: 'actor-compress' } };
  const replyOptions = {
    metadata: new Map([['reply-trace-id', 'reply:actor-compress']]),
    compressPayload: true
  };

  await relay.sendActorResponse(actor, 'Move', 41n, { accepted: 'local' }, replyOptions);
  assert.equal(streamCalls[0].kind, 'local');
  assert.equal(streamCalls[0].args[5], true);

  localAccepted = false;
  await relay.sendActorResponse(actor, 'Move', 42n, { accepted: 'native' }, replyOptions);
  assert.equal(streamCalls[2].kind, 'native');
  assert.equal(streamCalls[2].args[6], true);

  remoteBoundSessionTarget = {
    routerChannelId: 'route-main',
    targetNodeRid: 'node-b',
    spotId: 'entry-b'
  };
  await relay.sendActorResponse(actor, 'Move', 43n, { accepted: 'remote' }, replyOptions);
  assert.equal(remotePayloads.length, 1);
  const remoteFrame = decodeFrame(Buffer.from(remotePayloads[0].frame, 'base64'));
  assert.notEqual(remoteFrame.header.flags & connector.ZlinkStreamHeaderFlags.PayloadCompressed, 0);
  assert.equal(remoteFrame.header.metadata.get('reply-trace-id'), 'reply:actor-compress');
  assert.equal(remoteFrame.header.requestSeq, 43n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(unpickleLz4(remoteFrame.payload))), {
    accepted: 'remote'
  });

  actorStateAvailable = false;
  await relay.sendActorResponse(
    actor,
    'Move',
    44n,
    { accepted: 'after-transfer' },
    replyOptions,
    remoteBoundSessionTarget,
    {
      nodeRid: 'node-a',
      actorId: 'actor-compress',
      objectGeneration: 1n,
      meshName: 'route-main'
    }
  );
  assert.equal(remotePayloads.length, 2);
  const afterTransfer = decodeFrame(Buffer.from(remotePayloads[1].frame, 'base64'));
  assert.deepEqual(JSON.parse(new TextDecoder().decode(unpickleLz4(afterTransfer.payload))), {
    accepted: 'after-transfer'
  });

  actorStateAvailable = true;
  const requestBoundSessionTarget = {
    routerChannelId: 'request-route',
    targetNodeRid: 'request-node',
    spotId: 'request-entry'
  };
  await relay.sendActorResponse(
    actor,
    'Move',
    45n,
    { accepted: 'request-route' },
    replyOptions,
    requestBoundSessionTarget
  );
  assert.equal(remoteTargets.at(-1).routerChannelId, requestBoundSessionTarget.routerChannelId);
  assert.equal(remoteTargets.at(-1).targetNodeRid, requestBoundSessionTarget.targetNodeRid);
  assert.equal(
    remoteTargets.at(-1).packetName,
    framework.ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET
  );

  assert.deepEqual(await relay.receiveRemoteBoundSessionResponse(remotePayloads[1]), { ok: true });
  const receivedCall = streamCalls.at(-1);
  assert.equal(receivedCall.kind, 'frame');
  assert.deepEqual(receivedCall.args, [
    'actor-compress',
    Buffer.from(remotePayloads[1].frame, 'base64')
  ]);
});

test('runtime host remote bound session send submits a routed Session command', async () => {
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  const routeCalls = [];
  host.routeTransport.requestToSpot = () => prepareZLinkRequestReply((async () => {
    throw new Error('bound session send must not wait for a routed reply');
  })(), identityRequestReply);
  host.routeTransport.submitInfrastructure = async (
    routerChannelId,
    targetNodeRid,
    packetName,
    message,
    signal
  ) => {
    routeCalls.push({
      routerChannelId,
      targetNodeRid,
      packetName,
      packet: message,
      signal
    });
    return { status: ZLinkSubmitStatus.Submitted };
  };
  const actorId = 'actor-remote';
  const state = new framework.ZLinkActorRuntimeState(actorId);
  state.boundSessionValue = {
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-entry'
  };
  host.setActorManager({ getState: (id) => id === actorId ? state : undefined });

  const result = await actorBoundSession(host.createActorManagerOptions(), state)
    .send({ hello: 'world' })
    .packetName('Notify')
    .submit();

  assert.equal(result, undefined);
  await waitForCondition(() => routeCalls.length === 1, 'remote bound session route submit');
  assert.equal(routeCalls.length, 1);
  assert.equal(routeCalls[0].routerChannelId, 'room.route');
  assert.equal(routeCalls[0].targetNodeRid, 'session-node');
  assert.equal(routeCalls[0].packetName, '__zlink.actor.bound_session.send');
  assert.equal(routeCalls[0].packet.packetName, '__zlink.actor.bound_session.send');
  assert.equal(routeCalls[0].packet.actorId, 'actor-remote');
  assert.equal(decodeFrame(Buffer.from(routeCalls[0].packet.frame, 'base64')).header.name, 'Notify');
});

test('remote bound-session push rejects an absent local binding even if the actor has a remote target', async () => {
  const { host, relay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = () => assert.fail('Session owner must not forward');
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-hop');
      return actorStateWithBoundSession({
        boundSession: {
          routerChannelId: 'room.route',
          targetNodeRid: 'session-node',
          spotId: 'session-entry'
        }
      });
    }
  });

  const result = await relay.boundSessions.receiveRemoteBoundSessionSend({
    packetName: '__zlink.actor.bound_session.send',
    actorId: 'actor-hop',
    frame: boundPushFrame({ hello: 'world' }, 'Notify', { seq: '1' }).toString('base64')
  });

  assert.deepEqual(result, { ok: false });
});

test('runtime host remote bound session receiver delivers to the bound local stream', async () => {
  const actorRef = { nodeRid: 'session-node', actorId: 'actor-local-hop', generation: 1n };
  const routeCalls = [];
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.requestRawToSpot = async (remoteAddress, request, options) => {
    routeCalls.push({
      remoteAddress,
      message: JSON.parse(request.getString('utf8')),
      options
    });
    return [bindingMessage(JSON.stringify({ ok: true }))];
  };
  const stream = recordingStream('session-local-hop', 'rid-local-hop');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  await context.actors.bind(actorRef);
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-local-hop');
      return {
        nativeActorRef: actorRef,
        remoteBoundSessionTarget: {
          routerChannelId: 'room.route',
          targetNodeRid: 'other-session-node',
          spotId: 'other-session-entry'
        }
      };
    }
  });

  await hostRelay.boundSessions.receiveRemoteBoundSessionSend({
    packetName: '__zlink.actor.bound_session.send',
    actorId: 'actor-local-hop',
    frame: boundPushFrame({ hello: 'local' }, 'Notify', { seq: '2' }).toString('base64')
  });

  assert.equal(routeCalls.length, 0);
  assert.equal(stream.writes.length, 1);
  const frame = decodeFrame(bytesOf(stream.writes[0]));
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(frame.header.name, 'Notify');
  assert.equal(frame.header.metadata.get('seq'), '2');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { hello: 'local' });
});

test('remote bound session receiver completes a stale best-effort delivery without forwarding', async () => {
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  host.setActorManager({
    getState() {
      return {
        nativeActorRef: { nodeRid: 'actor-node', actorId: 'actor-disconnected', generation: 1n }
      };
    }
  });

  assert.deepEqual(
    await hostRelay.boundSessions.receiveRemoteBoundSessionSend({
      packetName: '__zlink.actor.bound_session.send',
      actorId: 'actor-disconnected',
      frame: boundPushFrame({ hello: 'stale-session' }, 'Notify', {}).toString('base64')
    }),
    { ok: false }
  );
  await host
    .createSpotManagerOptions()
    .boundSessionRuntime.receiveRoutedBoundSession(
      'actor-disconnected',
      boundPushFrame({ hello: 'stale-session' }, 'Notify')
    );
});

test('routed bound-session receive does not regress a newer ownership generation', async () => {
  let releaseOldTargetUpdate;
  const oldTargetUpdate = new Promise((resolve) => {
    releaseOldTargetUpdate = resolve;
  });
  const rebound = [];
  const delivered = [];
  const relay = new ZLinkRemoteBoundSessionRelay({
    currentOwner: () => undefined,
    async updateRemoteActorPacketTarget(_actorId, target) {
      if (target === 'old') await oldTargetUpdate;
    },
    streamBindingRuntime() {
      return {
        async rebindActor(actorRef) {
          rebound.push(actorRef.ownershipGeneration);
        },
        async sendLocalBoundSessionFrame(_actorId, bytes) {
          delivered.push(JSON.parse(decodeFrame(bytes).payload).marker);
          return true;
        }
      };
    },
    actorManager: () => undefined,
  });
  const oldReceive = relay.receiveRoutedBoundSession(
    'actor-generation-fence',
    boundPushFrame({ marker: 'old' }, 'Notify'),
    { actorId: 'actor-generation-fence', ownershipGeneration: 1n },
    'old'
  );
  await new Promise((resolve) => setImmediate(resolve));
  await relay.receiveRoutedBoundSession(
    'actor-generation-fence',
    boundPushFrame({ marker: 'new' }, 'Notify'),
    { actorId: 'actor-generation-fence', ownershipGeneration: 2n },
    'new'
  );
  releaseOldTargetUpdate();
  await oldReceive;

  assert.deepEqual(rebound, [2n]);
  assert.deepEqual(delivered, ['new']);
});

test('routed target push refreshes a bound session to the transferred actor ref before delivery', async () => {
  const sourceRef = {
    nodeRid: 'actor-a',
    actorId: 'actor-transfer',
    generation: 1n,
    ownershipGeneration: 1n,
    ownerLeaseGeneration: 3n,
    bindingGeneration: 7n,
    acceptedHighWater: 9n
  };
  const targetRef = {
    nodeRid: 'actor-b',
    actorId: 'actor-transfer',
    generation: 1n,
    ownershipGeneration: 2n,
    ownerLeaseGeneration: 4n,
    bindingGeneration: 7n,
    acceptedHighWater: 9n
  };
  const staleSourceRef = { ...sourceRef, ownershipGeneration: 1n };
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const stream = recordingStream('session-transfer', 'session-a');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  await context.actors.bind(sourceRef);
  const refreshed = [];
  const rebound = [];
  const packetTargets = [];
  hostRelay.actorPackets.updateRemoteActorPacketTarget = (actorId, target) => {
    packetTargets.push({ actorId, target });
  };
  const commitActorRoute = host.streamBindingRuntime.commitActorRoute.bind(
    host.streamBindingRuntime
  );
  host.streamBindingRuntime.commitActorRoute = async (...args) => {
    const [actorRef] = args;
    refreshed.push(actorRef);
    await commitActorRoute(...args);
  };
  host.streamBindingRuntime.rebindActor = async (actorRef) => {
    rebound.push(actorRef);
  };

  const seal = serviceSessionRelocationSeal('actor-transfer', {
    actorGeneration: 1n,
    sourceNodeRid: 'actor-a',
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n,
    sessionRid: 'session-a',
    bindingGeneration: 7n
  });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(
    serviceSessionRelocationRoute(seal, {
      targetNodeRid: 'actor-b',
      targetAuthorityOwnerGeneration: 2n
    })
  );
  await hostRelay.boundSessions.receiveRoutedBoundSession(
    'actor-transfer',
    boundPushFrame({ marker: 'stale-source-before-target-push' }, 'Notify'),
    staleSourceRef
  );
  await hostRelay.boundSessions.receiveRoutedBoundSession(
    'actor-transfer',
    boundPushFrame({ marker: 'after-transfer' }, 'Notify'),
    targetRef,
    {
      routerChannelId: 'actor.route',
      targetNodeRid: 'actor-b',
      spotId: 'zone-sw',
      spotKind: framework.ZLinkSpotKind.User
    }
  );
  await hostRelay.boundSessions.receiveRoutedBoundSession(
    'actor-transfer',
    boundPushFrame({ marker: 'stale-source' }, 'Notify'),
    staleSourceRef
  );

  assert.equal(refreshed.length, 1);
  assert.equal(refreshed[0].actorId, 'actor-transfer');
  assert.equal(String(refreshed[0].nodeRid), 'actor-b');
  assert.equal(refreshed[0].objectGeneration, 1n);
  assert.deepEqual(packetTargets[0], {
    actorId: 'actor-transfer',
    target: {
      routerChannelId: 'actor.route',
      targetNodeRid: 'actor-b',
      spotId: 'zone-sw',
      spotKind: framework.ZLinkSpotKind.User
    }
  });
  assert.deepEqual(rebound, [targetRef]);
  assert.equal(stream.writes.length, 1);
  const frame = decodeFrame(bytesOf(stream.writes[0]));
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
    marker: 'after-transfer'
  });
});

test('same actor route update preserves the active session while routed traffic changes the Spot target', async () => {
  const actorRef = {
    nodeRid: 'actor-a',
    actorId: 'actor-local-move',
    generation: 1n,
    ownershipGeneration: 1n,
    ownerLeaseGeneration: 3n,
    bindingGeneration: 7n,
    acceptedHighWater: 9n
  };
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    recordingStream('session-local-move', 'session-a')
  );
  const boundActor = await context.actors.bind(actorRef);
  let packetTarget;
  hostRelay.actorPackets.updateRemoteActorPacketTarget = (_actorId, target) => {
    packetTarget = target;
  };

  const seal = serviceSessionRelocationSeal(actorRef.actorId, {
    actorGeneration: 1n,
    sourceNodeRid: 'actor-a',
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n,
    sessionRid: 'session-a',
    bindingGeneration: 7n
  });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(
    serviceSessionRelocationRoute(seal, {
      targetNodeRid: 'actor-a',
      targetAuthorityOwnerGeneration: 2n
    })
  );
  await hostRelay.boundSessions.receiveRoutedBoundSession(
    actorRef.actorId,
    boundPushFrame({ marker: 'same-node-route-refresh' }, 'Notify'),
    (await host.streamBindingRuntime.find(actorRef.actorId)).ref,
    {
      routerChannelId: 'actor.route',
      targetNodeRid: 'actor-a',
      spotId: 'zone-sw',
      spotKind: framework.ZLinkSpotKind.User
    }
  );

  assert.equal(await host.streamBindingRuntime.find(actorRef.actorId), boundActor);
  assert.equal(String(boundActor.ref.nodeRid), 'actor-a');
  assert.equal(packetTarget.spotId, 'zone-sw');
});

test('internal route refresh preserves object generation while explicit bind can replace an incarnation', async () => {
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime();
  const context = bindingRuntime.createSessionContext(
    recordingStream('session-generation-fence', 'session-a')
  );
  const original = await context.actors.bind({
    nodeRid: 'actor-a',
    actorId: 'actor-generation-fence',
    objectGeneration: 1n,
    meshName: 'session-test'
  });

  await assert.rejects(
    bindingRuntime.refreshActor({
      nodeRid: 'actor-b',
      actorId: 'actor-generation-fence',
      objectGeneration: 2n,
      meshName: 'session-test'
    }),
    /cannot replace object generation/
  );
  assert.equal(await bindingRuntime.find('actor-generation-fence'), original);

  const replacement = await context.actors.bind({
    nodeRid: 'actor-b',
    actorId: 'actor-generation-fence',
    objectGeneration: 2n,
    meshName: 'session-test'
  });
  assert.notEqual(replacement, original);
  assert.equal(replacement.ref.objectGeneration, 2n);
});

test('one-way transferred actor route handler settles only after the local route replacement', async () => {
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    recordingStream('session-transfer-ack', 'session-a')
  );
  await context.actors.bind({
    nodeRid: 'actor-a',
    actorId: 'actor-transfer-ack',
    generation: 1n,
    ownershipGeneration: 1n,
    ownerLeaseGeneration: 3n,
    bindingGeneration: 7n,
    acceptedHighWater: 9n
  });
  let releaseRefresh;
  const refreshBlocked = new Promise((resolve) => {
    releaseRefresh = resolve;
  });
  const commitActorRoute = host.streamBindingRuntime.commitActorRoute.bind(
    host.streamBindingRuntime
  );
  host.streamBindingRuntime.commitActorRoute = async (...args) => {
    await refreshBlocked;
    await commitActorRoute(...args);
  };

  const seal = serviceSessionRelocationSeal('actor-transfer-ack', {
    actorGeneration: 1n,
    sourceNodeRid: 'actor-a',
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n,
    sessionRid: 'session-a',
    bindingGeneration: 7n
  });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);

  let settled = false;
  const pending = hostRelay.boundSessions
    .receiveServiceWireSessionRelocationRoute(
      serviceSessionRelocationRoute(seal, {
        targetNodeRid: 'actor-b',
        targetAuthorityOwnerGeneration: 2n
      })
    )
    .then((result) => {
      settled = true;
      return result;
    });

  await Promise.resolve();
  assert.equal(settled, false);

  releaseRefresh();
  assert.equal(await pending, undefined);
  assert.equal(
    String((await host.streamBindingRuntime.find('actor-transfer-ack')).ref.nodeRid),
    'actor-b'
  );
});

test('command 42 seal is exact and idempotent while command 43 echoes its immutable fence', async () => {
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    recordingStream('session-seal', 'session-a')
  );
  await context.actors.bind({
    nodeRid: 'actor-source',
    actorId: 'actor-seal',
    generation: 7n,
    ownershipGeneration: 10n,
    ownerLeaseGeneration: 20n,
    bindingGeneration: 17n,
    acceptedHighWater: 29n
  });

  const seal = serviceSessionRelocationSeal('actor-seal', {
    actorGeneration: 7n,
    sourceNodeRid: 'actor-source',
    authorityOwnerGeneration: 10n,
    ownerLeaseGeneration: 20n,
    sessionRid: 'session-a',
    bindingGeneration: 17n
  });
  const first =
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const retry =
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  assert.deepEqual(first, {
    sealResult: 'sealed',
    relocation: seal.relocation,
    coordinator: seal.coordinator,
    actor: seal.actor,
    session: seal.session
  });
  assert.deepEqual(retry, first);
  await assert.rejects(
    hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal({
      ...seal,
      actor: { ...seal.actor, authorityOwnerGeneration: 11n }
    }),
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );

  const unknownAbort = serviceSessionRelocationRoute(
    {
      ...seal,
      relocation: { high: 7n, low: 10n }
    },
    { action: 'abort' }
  );
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(unknownAbort);
  assert.equal(
    await host.streamBindingRuntime.validateActorRouteSeal(
      'actor-seal',
      serviceSessionSealKey(seal)
    ),
    true
  );

  const abort = serviceSessionRelocationRoute(seal, { action: 'abort' });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(abort);
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(abort);
  assert.equal(
    await host.streamBindingRuntime.validateActorRouteSeal(
      'actor-seal',
      serviceSessionSealKey(seal)
    ),
    false
  );

  const nextSeal = { ...seal, relocation: { high: 7n, low: 11n } };
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(nextSeal);
  assert.equal(
    await host.streamBindingRuntime.validateActorRouteSeal(
      'actor-seal',
      serviceSessionSealKey(nextSeal)
    ),
    true
  );
});

test('M1 actorJoin command 42 waits for every pre-seal accepted Actor frame to finish', async () => {
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  let releaseRelay;
  const relayCanFinish = new Promise((resolve) => {
    releaseRelay = resolve;
  });
  let relayStarted;
  const relayDidStart = new Promise((resolve) => {
    relayStarted = resolve;
  });
  host.streamBindingRuntime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    async relay() {
      relayStarted();
      await relayCanFinish;
      return true;
    }
  });
  const context = host.streamBindingRuntime.createSessionContext(
    fakeStream('session-active-frame', 'session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-active-frame',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });

  context.enterDispatch(serviceRelayDispatchHeader('AcceptedBeforeSeal'));
  const relaying = actor.relay(serviceRelayMessage('{"accepted":true}'));
  await relayDidStart;

  let sealSettled = false;
  const sealing = hostRelay.boundSessions
    .receiveServiceWireSessionRelocationSeal(serviceSessionRelocationSeal(actor.actorId))
    .then((value) => {
      sealSettled = true;
      return value;
    });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(
      sealSettled,
      false,
      'command 42 cannot confirm the seal while its accepted frame is still active'
    );
  } finally {
    releaseRelay();
    await relaying;
    context.exitDispatch();
  }

  const sealed = await sealing;
  assert.deepEqual(sealed, {
    sealResult: 'sealed',
    relocation: serviceSessionRelocationSeal(actor.actorId).relocation,
    coordinator: serviceSessionRelocationSeal(actor.actorId).coordinator,
    actor: serviceSessionRelocationSeal(actor.actorId).actor,
    session: serviceSessionRelocationSeal(actor.actorId).session
  });
});

test('route replacement survives retired unbound rejection and reports it', async () => {
  const reports = [];
  const registry = new ZLinkActorSessionBindingRegistry(16, 50, () => ({
    reportRuntimeTaskException(task, error) {
      reports.push({ task, error });
    }
  }));
  const actor = { actorId: 'actor-rebind-disconnected' };
  const oldFailure = new Error('NotConnected');
  const oldControls = [];
  const newControls = [];
  const oldContext = {
    routingId: 'old-session',
    actorSlotControls: {
      async enqueueBound(slot, actorId) {
        oldControls.push(['bound', slot, actorId]);
      },
      async enqueueUnbound(slot) {
        oldControls.push(['unbound', slot]);
        throw oldFailure;
      }
    },
    bindLocal() {},
    unbindLocal() {}
  };
  const newContext = {
    routingId: 'new-session',
    actorSlotControls: {
      async enqueueBound(slot, actorId) {
        newControls.push(['bound', slot, actorId]);
      },
      async enqueueUnbound(slot) {
        newControls.push(['unbound', slot]);
      }
    },
    bindLocal() {},
    unbindLocal() {}
  };

  await registry.bind(oldContext, actor, 'old-token');
  await registry.bind(newContext, actor, 'new-token');
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(oldControls, [
    ['bound', 1, actor.actorId],
    ['unbound', 1]
  ]);
  assert.deepEqual(newControls, [['bound', 1, actor.actorId]]);
  const current = await registry.requireRoute(actor.actorId);
  assert.equal(current.context, newContext);
  assert.equal(current.bindingToken, 'new-token');
  assert.deepEqual(reports, [{ task: 'retired session actor unbound', error: oldFailure }]);
});

test('bound control completion does not hold the committed route', async (t) => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const actor = { actorId: 'actor-bound-control-route' };
  let releaseBound;
  const bound = new Promise((resolve) => {
    releaseBound = resolve;
  });
  let signalBound;
  const boundStarted = new Promise((resolve) => {
    signalBound = resolve;
  });
  t.after(() => releaseBound());
  const context = {
    routingId: 'session-2',
    actorSlotControls: {
      enqueueBound: () => {
        signalBound();
        return bound;
      },
      async enqueueUnbound() {}
    },
    bindLocal() {},
    unbindLocal() {}
  };

  const binding = registry.bind(context, actor, 'binding-2');
  await boundStarted;
  assert.equal((await registry.requireRoute(actor.actorId)).context, context);
  releaseBound();
  await binding;
});

test('route replacement survives synchronous retired unbound failure', async () => {
  const reports = [];
  const registry = new ZLinkActorSessionBindingRegistry(16, 50, () => ({
    reportRuntimeTaskException(task, error) {
      reports.push({ task, error });
    }
  }));
  const actor = { actorId: 'actor-rebind-sync-failure' };
  const oldFailure = new Error('NotConnected');
  const oldContext = {
    actorSlotControls: {
      async enqueueBound() {},
      enqueueUnbound() {
        throw oldFailure;
      }
    },
    bindLocal() {},
    unbindLocal() {}
  };
  const bound = [];
  const newContext = {
    actorSlotControls: {
      async enqueueBound(slot, actorId) {
        bound.push([slot, actorId]);
      },
      async enqueueUnbound() {}
    },
    bindLocal() {},
    unbindLocal() {}
  };

  await registry.bind(oldContext, actor, 'old-token');
  await registry.bind(
    newContext,
    actor,
    'new-token'
  );
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(bound, [[1, actor.actorId]]);
  assert.equal((await registry.requireRoute(actor.actorId)).context, newContext);
  assert.deepEqual(reports, [{ task: 'retired session actor unbound', error: oldFailure }]);
});

test('route replacement completes while retired unbound is pending', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const actor = { actorId: 'actor-rebind-pending-unbound' };
  let finishUnbound;
  const pendingUnbound = new Promise((resolve) => {
    finishUnbound = resolve;
  });
  const oldContext = {
    actorSlotControls: {
      async enqueueBound() {},
      enqueueUnbound() {
        return pendingUnbound;
      }
    },
    bindLocal() {},
    unbindLocal() {}
  };
  let newBound = false;
  const newContext = {
    actorSlotControls: {
      async enqueueBound() {
        newBound = true;
      },
      async enqueueUnbound() {}
    },
    bindLocal() {},
    unbindLocal() {}
  };

  await registry.bind(oldContext, actor, 'old-token');
  const replacement = registry.bind(
    newContext,
    actor,
    'new-token'
  );
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(newBound, true);
  } finally {
    finishUnbound();
    await replacement;
  }
  assert.equal((await registry.requireRoute(actor.actorId)).context, newContext);
});

for (const unbindEntry of ['unbind', 'unbindActor']) {
  test(`${unbindEntry} releases the state lane while an unbound submission is pending`, async () => {
    const registry = new ZLinkActorSessionBindingRegistry();
    let submitted;
    let finishUnbound;
    const submissionStarted = new Promise((resolve) => {
      submitted = resolve;
    });
    const pendingUnbound = new Promise((resolve) => {
      finishUnbound = resolve;
    });
    const context = {
      actorSlotControls: {
        async enqueueBound() {},
        enqueueUnbound() {
          submitted();
          return pendingUnbound;
        }
      },
      bindLocal() {},
      unbindLocal() {}
    };
    await registry.bind(context, { actorId: 'actor-a' }, 'token-a');
    await registry.bind(context, { actorId: 'actor-b' }, 'token-b');

    const unbinding =
      unbindEntry === 'unbind'
        ? registry.unbind('actor-a', context, 'token-a')
        : registry.unbindActor('actor-a');
    await submissionStarted;
    let guard;
    try {
      const route = await Promise.race([
        registry.route('actor-b'),
        new Promise((_, reject) => {
          guard = setTimeout(
            () => reject(new Error('unrelated route blocked by unbound submission')),
            1000
          );
        })
      ]);
      assert.equal(route.actor.actorId, 'actor-b');
      assert.equal(await registry.route('actor-a'), undefined);
    } finally {
      clearTimeout(guard);
      finishUnbound();
      await unbinding;
    }
  });
}

test('route replacement shares the pre-bind active-frame drain with command 42', async () => {
  const registry = new ZLinkActorSessionBindingRegistry(16, 50);
  const actorId = 'actor-replaced-active-frame';
  const bindingToken = 'binding-replaced-active-frame';
  const oldContext = { routingId: 'old-session', bindLocal() {}, unbindLocal() {} };
  const newContext = { routingId: 'new-session', bindLocal() {}, unbindLocal() {} };
  const oldActor = {
    actorId,
    ref: { actorId, objectGeneration: 5n, nodeRid: 'source', bindingGeneration: 6n }
  };
  await registry.bind(oldContext, oldActor, bindingToken);

  let releaseFrame;
  const frame = registry.runAcceptedFrameWhenReady(
    actorId,
    bindingToken,
    async () =>
      new Promise((resolve) => {
        releaseFrame = resolve;
      })
  );
  await new Promise((resolve) => setImmediate(resolve));
  await registry.bind(
    newContext,
    {
      actorId,
      ref: { ...oldActor.ref, bindingGeneration: 7n }
    },
    bindingToken,
    undefined,
    'new-session'
  );

  let sealed = false;
  const sealing = registry
    .sealAndWait(actorId, 'replacement-seal', {
      objectGeneration: 5n,
      bindingGeneration: 7n
    })
    .then(() => {
      sealed = true;
    });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(sealed, false, 'replacement must retain the still-active previous frame');

  releaseFrame();
  await frame;
  await sealing;
  assert.equal(sealed, true, 'previous frame completion must drain the replacement route');
  assert.equal(await registry.abortSeal(actorId, 'replacement-seal'), true);
});

test('captured Session REQUEST claims its submission before awaiting command 44', async () => {
  const registry = new ZLinkActorSessionBindingRegistry(16, 50);
  const actorId = 'actor-request-synchronous-claim';
  const bindingToken = 'binding-request-synchronous-claim';
  const context = { routingId: 'session', bindLocal() {}, unbindLocal() {} };
  const actor = {
    actorId,
    ref: { actorId, objectGeneration: 5n, nodeRid: 'source', bindingGeneration: 6n }
  };
  await registry.bind(context, actor, bindingToken);

  const admission = await registry.beginAcceptedRequestFrameWhenReady(actorId, bindingToken);
  await registry.sealAndWait(actorId, 'request-synchronous-claim-seal', {
    objectGeneration: 5n,
    bindingGeneration: 6n
  });
  const first = admission.beginSubmission();
  assert.ok(first instanceof Promise);
  assert.equal(
    await admission.beginSubmission(),
    undefined,
    'an await boundary cannot leave the one-shot submission claim open'
  );

  await registry.abortSeal(actorId, 'request-synchronous-claim-seal');
  await first;
  await admission.complete();
});

test('seal captures an in-flight Session REQUEST frame and its detached terminal arrives after cutover once', async () => {
  const registry = new ZLinkActorSessionBindingRegistry(16, 50);
  const lifecycle = new ZLinkActorSessionLifecycleCoordinator();
  const actorId = 'actor-request-relocation-admission';
  const bindingToken = 'binding-request-relocation-admission';
  const context = {
    routingId: 'session',
    dispatchHeader: {
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      name: 'PlaceMarkReq',
      requestSeq: 2n,
      metadata: new Map()
    },
    bindLocal() {},
    unbindLocal() {}
  };
  const actor = {
    actorId,
    bindingToken,
    ref: { actorId, objectGeneration: 5n, nodeRid: 'source', bindingGeneration: 6n }
  };
  await registry.bind(context, actor, bindingToken);

  let relayStarted;
  const relayDidStart = new Promise((resolve) => {
    relayStarted = resolve;
  });
  let finishRelay;
  const relayCanFinish = new Promise((resolve) => {
    finishRelay = resolve;
  });
  let relaySubmissions = 0;
  let detachedTerminals = 0;
  let relaySettled = false;
  let cutoverPublished = false;
  const sender = new ZLinkBoundActorRelaySender(
    registry,
    {},
    {
      async relay(_actor, header) {
        relaySubmissions += 1;
        assert.equal(header.name, 'PlaceMarkReq');
        assert.equal(header.requestSeq, 2n, 'the original request correlation is preserved');
        relayStarted();
        await relayCanFinish;
        assert.equal(cutoverPublished, true, 'the detached terminal is delivered after cutover');
        detachedTerminals += 1;
        return true;
      }
    },
    lifecycle
  );
  const payload = framework.ZLinkMessage.fromEncoded(
    framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"position":4}'))
  );
  const relaying = sender.relay(actor, payload).then((result) => {
    relaySettled = true;
    return result;
  });
  await relayDidStart;

  await registry.sealAndWait(actorId, 'request-race-seal', {
    objectGeneration: 5n,
    bindingGeneration: 6n
  });
  assert.equal(
    relaySettled,
    false,
    'command 42 captures the Session frame without waiting for the submitted REQUEST terminal'
  );
  assert.equal(relaySubmissions, 1, 'capture cannot resubmit an already-started REQUEST');

  const previous = await registry.requireRoute(actorId);
  const targetContext = {
    ...context,
    routingId: 'session'
  };
  await lifecycle.run(actorId, async () => {
    await registry.replaceAndReleaseSeal(
      previous,
      targetContext,
      {
        ...actor,
        ref: { ...actor.ref, nodeRid: 'target' }
      },
      bindingToken,
      'request-race-seal',
      undefined,
      'session'
    );
    cutoverPublished = true;
  });
  assert.equal(cutoverPublished, true);

  finishRelay();
  await relaying;
  assert.equal(relaySubmissions, 1);
  assert.equal(cutoverPublished, true, 'the original REQUEST completes only after command 44');
  assert.equal(detachedTerminals, 1, 'the preserved request correlation has one terminal');
});

test('seal journals a captured REQUEST that has not submitted and replays it on the command 44 route once', async () => {
  const registry = new ZLinkActorSessionBindingRegistry(16, 50);
  const lifecycle = new ZLinkActorSessionLifecycleCoordinator();
  const actorId = 'actor-request-captured-before-submit';
  const bindingToken = 'binding-request-captured-before-submit';
  const context = {
    routingId: 'session',
    dispatchHeader: {
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      name: 'PlaceMarkReq',
      requestSeq: 3n,
      metadata: new Map()
    },
    bindLocal() {},
    unbindLocal() {}
  };
  const actor = {
    actorId,
    bindingToken,
    ref: { actorId, objectGeneration: 5n, nodeRid: 'source', bindingGeneration: 6n }
  };
  await registry.bind(context, actor, bindingToken);

  let releaseLane;
  const laneCanFinish = new Promise((resolve) => {
    releaseLane = resolve;
  });
  let laneStarted;
  const laneDidStart = new Promise((resolve) => {
    laneStarted = resolve;
  });
  const blockingTurn = lifecycle.run(actorId, async () => {
    laneStarted();
    await laneCanFinish;
  });
  await laneDidStart;

  const submittedRoutes = [];
  const sender = new ZLinkBoundActorRelaySender(
    registry,
    {},
    {
      async relay() {
        submittedRoutes.push((await registry.requireRoute(actorId)).actor.ref.nodeRid);
        return true;
      }
    },
    lifecycle
  );
  const relaying = sender.relay(
    actor,
    framework.ZLinkMessage.fromEncoded(
      framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"position":5}'))
    )
  );
  await new Promise((resolve) => setImmediate(resolve));

  await registry.sealAndWait(actorId, 'request-before-submit-seal', {
    objectGeneration: 5n,
    bindingGeneration: 6n
  });
  assert.deepEqual(
    submittedRoutes,
    [],
    'capture before submit must not execute on the source route'
  );

  releaseLane();
  await blockingTurn;
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(submittedRoutes, [], 'the journaled REQUEST remains held until command 44');

  const previous = await registry.requireRoute(actorId);
  await lifecycle.run(actorId, async () =>
    registry.replaceAndReleaseSeal(
      previous,
      context,
      { ...actor, ref: { ...actor.ref, nodeRid: 'target' } },
      bindingToken,
      'request-before-submit-seal',
      undefined,
      'session'
    )
  );
  await relaying;
  assert.deepEqual(
    submittedRoutes,
    ['target'],
    'held replay submits once on the published target route'
  );
});

test('one-way remote Actor relay releases its Session frame before a deferred Join terminal', async () => {
  const registry = new ZLinkActorSessionBindingRegistry(16, 100);
  const actorId = 'actor-deferred-join-relay';
  const bindingToken = 'binding-deferred-join-relay';
  const context = { routingId: 'session', bindLocal() {}, unbindLocal() {} };
  const actor = {
    actorId,
    ref: {
      actorId, objectGeneration: 5n, nodeRid: 'source', meshName: 'tictactoe', bindingGeneration: 6n
    }
  };
  await registry.bind(context, actor, bindingToken);

  let handlerStarted;
  const handlerDidStart = new Promise((resolve) => {
    handlerStarted = resolve;
  });
  let releaseHandler;
  const handlerCanFinish = new Promise((resolve) => {
    releaseHandler = resolve;
  });
  let handlerFinished = false;
  let detachedDispatch;
  const failures = [];
  const spotManager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    async dispatchEntryActorDelivery(delivery) {
      const header = streamProtocol.decodeStreamHeader(delivery.parts[0].data());
      assert.equal(delivery.actorId, actorId);
      assert.equal(delivery.returnResponse, false);
      assert.equal(header.name, 'JoinGameMsg');
      assert.deepEqual(JSON.parse(delivery.parts[1].data()), { roomId: 'room-a' });
      handlerStarted();
      await handlerCanFinish;
      handlerFinished = true;
    }
  });
  const header = {
    kind: streamProtocol.ZLinkStreamMessageKind.Send,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    name: 'JoinGameMsg',
    metadata: new Map()
  };
  const payload = bindingMessage('{"roomId":"room-a"}');
  const binding = actorRelayBinding(actor.ref, 'session', 'session-owner', 6n);
  const relay = new ZLinkActorPacketRelay({
    streamBindingRuntime: () => ({ sessionRouteFence: async () => undefined }),
    meshRouters: {},
    actorManager: () => undefined,
    spotNodeRuntime: () => ({
      meshNode: (meshName) => ({
        status: () => ({ routingId: 'session-owner' }),
        async sendToActor(target, parts, options) {
          const boundSession = { ...options.boundSession, sequence: 1n };
          const fence = {
            actor: target,
            targetNodeGeneration: 2n,
            authorityOwnerGeneration: 1n,
            ownerLeaseGeneration: 1n
          };
          const command = serviceStatefulWire.decodeStatefulHeader(parseServiceWireMessage(
            'ServiceRecord',
            serviceStatefulWire.encodeActorHeader('actorSend', fence, undefined, undefined, boundSession)
          ));
          assert.equal(command.kind, 'actorSend');
          assert.deepEqual(command.boundSession, {
            sessionRid: 'session', bindingGeneration: 6n, sequence: 1n
          });
          detachedDispatch = spotManager.dispatchMeshActor(
            'remote', meshName, { actor: command.target.actor, spotId: null },
            {
              kind: framework.ReceiveKind.ActorSend,
              parts: parts.map(bindingMessage),
              sourceBindingGeneration: command.boundSession.bindingGeneration,
              messageFollowOrigin: { target: command.target }
            }
          ).catch((error) => {
            failures.push(error);
            handlerStarted();
          });
          return SubmitResult.Ok;
        }
      })
    }),
    detachedTaskRunner
  });

  const frame = registry.runAcceptedFrameWhenReady(actorId, bindingToken, async () => {
    assert.equal(await relay.relayRemoteActorPacket(actor, header, payload, binding), true);
  });
  await frame;
  await handlerDidStart;
  assert.equal(handlerFinished, false, 'deferred Join terminal still owns the Actor FIFO turn');

  await registry.sealAndWait(actorId, 'deferred-join-seal', {
    objectGeneration: 5n,
    bindingGeneration: 6n
  });
  assert.equal(await registry.abortSeal(actorId, 'deferred-join-seal'), true);

  releaseHandler();
  await detachedDispatch;
  assert.equal(handlerFinished, true);
  assert.deepEqual(failures, []);
});

test('one-way Session Actor relay completes on seal admission before route publication', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const actorId = 'actor-seal-admission';
  const bindingToken = 'binding-seal-admission';
  const context = {
    routingId: 'session',
    dispatchHeader: { ...serviceRelayDispatchHeader('SealAdmission'), flowId: 'seal-flow' },
    bindLocal() {},
    unbindLocal() {}
  };
  const actor = {
    actorId,
    bindingToken,
    ref: { actorId, objectGeneration: 5n, nodeRid: 'source', bindingGeneration: 6n }
  };
  await registry.bind(context, actor, bindingToken);
  await registry.sealAndWait(actorId, 'seal-admission', {
    objectGeneration: 5n,
    bindingGeneration: 6n
  });
  const delivered = [];
  const dropped = [];
  const submittedPayloads = [];
  const sender = new ZLinkBoundActorRelaySender(
    registry,
    {},
    {
      dispatchErrors: {
        flow: {
          begin() {
            return {
              trace(event) {
                dropped.push(event);
              }
            };
          }
        }
      },
      async relay(_actor, _header, message) {
        delivered.push((await registry.requireRoute(actorId)).actor.ref.nodeRid);
        submittedPayloads.push(Buffer.from(message.data()).toString('utf8'));
        if (delivered.length === 2) throw new Error('injected target submission failure');
        return true;
      }
    }
  );
  const mutable = { accepted: true };
  let handlerReturned = false;
  const handlerTurn = new framework.ZLinkSpotSerialTurnExecutor();
  const result = await Promise.race([
    handlerTurn.execute(async () => {
      const admitted = await sender.relay(actor, framework.ZLinkMessage.from(mutable));
      handlerReturned = true;
      return admitted;
    }),
    new Promise((_, reject) => setTimeout(() => reject(new Error('relay waited for seal')), 100))
  ]);
  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
  assert.equal(handlerReturned, true);
  mutable.accepted = false;
  const failedDeliveryAdmission = await sender.relay(actor, serviceRelayMessage('{"drop":true}'));
  assert.equal(failedDeliveryAdmission.status, ZLinkSubmitStatus.Submitted);
  assert.deepEqual(delivered, []);
  const previous = await registry.requireRoute(actorId);
  await registry.replaceAndReleaseSeal(
    previous,
    context,
    {
      ...actor,
      ref: { ...actor.ref, nodeRid: 'target' }
    },
    bindingToken,
    'seal-admission',
    undefined,
    'session'
  );
  const later = await sender.relay(actor, serviceRelayMessage('{"after":true}'));
  assert.equal(later.status, ZLinkSubmitStatus.Submitted);
  await waitForCondition(
    () => delivered.length === 3 && dropped.length === 1,
    'held one-way relay delivery and drop'
  );
  assert.deepEqual(delivered, ['target', 'target', 'target']);
  assert.match(submittedPayloads[0], /true/);
  assert.match(submittedPayloads[1], /drop/);
  assert.match(submittedPayloads[2], /after/);
  assert.equal(dropped[0].flowId, 'seal-flow');
  assert.equal(dropped[0].outcome, 'dropped');
  assert.equal(dropped[0].surface, 'streamSession');
  assert.equal(dropped[0].errorReason, 'stale_target');
  assert.equal(dropped[0].errorMessage, 'injected target submission failure');
});

test('Session relocation seal timeout uses the configured Location option', async () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.configureLocations().sessionRelocationSealTimeoutMs(10);
    })
  );
  const { host, relay: hostRelay } = createRelayHost({ registration });
  let releaseFrame;
  host.streamBindingRuntime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    async relay() {
      await new Promise((resolve) => {
        releaseFrame = resolve;
      });
      return true;
    },
    sessionRelocationSealTimeoutMs: 10
  });
  const context = host.streamBindingRuntime.createSessionContext(
    fakeStream('session-configured-seal-timeout', 'session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-configured-seal-timeout',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const disconnected = [];
  host.streamBindingRuntime.closeSessionBinding = async (actorId) => {
    disconnected.push(actorId);
  };

  context.enterDispatch(serviceRelayDispatchHeader('FrameHeldAcrossSeal'));
  const frame = actor.relay(serviceRelayMessage('{"held":true}'));
  await waitForCondition(() => releaseFrame !== undefined, 'active Session frame');
  const keepAlive = setTimeout(() => {}, 1_000);
  try {
    await assert.rejects(
      hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(
        serviceSessionRelocationSeal(actor.actorId)
      ),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
  } finally {
    clearTimeout(keepAlive);
  }
  assert.deepEqual(disconnected, [actor.actorId]);
  releaseFrame();
  await frame;
  context.exitDispatch();
});

test('Session relocation seal timeout stops admission before physical close and delivers one disconnect', async () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.configureLocations().sessionRelocationSealTimeoutMs(10);
    })
  );
  const { host, relay: hostRelay } = createRelayHost({ registration });
  let releaseFrame;
  const disconnects = [];
  host.streamBindingRuntime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    async relay() {
      await new Promise((resolve) => {
        releaseFrame = resolve;
      });
      return true;
    },
    async notifyDisconnected(actor) {
      disconnects.push(actor.actorId);
    },
    sessionRelocationSealTimeoutMs: 10
  });
  const stream = fakeStream('session-seal-timeout-admission', 'session');
  const context = host.streamBindingRuntime.createSessionContext(stream);
  const actor1 = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-seal-timeout-admission-1',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const actor2 = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-seal-timeout-admission-2',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 7n,
    acceptedHighWater: 41n
  });
  const closeRequests = [];
  const originalClose = host.streamBindingRuntime.closeSessionBinding.bind(
    host.streamBindingRuntime
  );
  host.streamBindingRuntime.closeSessionBinding = async (actorId, expected, signal) => {
    closeRequests.push({ actorId, expected, signal });
  };

  context.enterDispatch(serviceRelayDispatchHeader('FrameHeldAcrossSeal'));
  const frame = actor1.relay(serviceRelayMessage('{"held":true}'));
  await waitForCondition(() => releaseFrame !== undefined, 'active Session frame');
  const keepAlive = setTimeout(() => {}, 1_000);
  try {
    await assert.rejects(
      hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(
        serviceSessionRelocationSeal(actor1.actorId)
      ),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
  } finally {
    clearTimeout(keepAlive);
  }
  assert.equal(closeRequests.length, 1);
  assert.equal(closeRequests[0].actorId, actor1.actorId);
  assert.equal(disconnects.length, 0);

  const routes = host.streamBindingRuntime.routes;
  assert.equal(await routes.find(actor1.actorId), undefined);
  assert.equal(await routes.find(actor2.actorId), undefined);
  assert.equal(await routes.route(actor1.actorId), undefined);
  assert.equal(await routes.route(actor2.actorId), undefined);
  assert.equal(
    await routes.submitCurrent(actor1.actorId, actor1.bindingToken, async () => 'sent'),
    undefined
  );
  assert.equal(
    await routes.submitCurrent(actor2.actorId, actor2.bindingToken, async () => 'sent'),
    undefined
  );
  assert.equal(
    await routes.capturePendingReplyClaim(actor1.actorId, actor1, actor1.bindingToken),
    undefined
  );
  await assert.rejects(routes.accept(actor1.actorId, actor1.bindingToken));
  await assert.rejects(routes.accept(actor2.actorId, actor2.bindingToken));
  await assert.rejects(
    context.actors.bind({
      nodeRid: 'source',
      actorId: 'actor-seal-timeout-admission-3',
      generation: 5n,
      ownershipGeneration: 11n,
      ownerLeaseGeneration: 13n,
      bindingGeneration: 8n,
      acceptedHighWater: 41n
    }),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );

  // Release the in-flight relay frame while keeping the timed-out Session's physical close held.
  releaseFrame();
  await frame;
  context.exitDispatch();
  assert.equal(disconnects.length, 0);

  // While the timed-out Session's physical disconnect is still held, another Session can bind
  // the same Actor immediately (§13), receives pushes exclusively, and survives old cleanup.
  const context2 = host.streamBindingRuntime.createSessionContext(
    fakeStream('session-seal-timeout-successor', 'session-2')
  );
  const successor = await context2.actors.bind({
    nodeRid: 'source',
    actorId: actor1.actorId,
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 9n,
    acceptedHighWater: 41n
  });
  assert.equal(await routes.find(actor1.actorId), successor);
  assert.equal(
    await routes.submitCurrent(actor1.actorId, actor1.bindingToken, async () => 'old'),
    undefined
  );
  assert.equal(
    await routes.submitCurrent(actor1.actorId, successor.bindingToken, async () => 'new'),
    'new'
  );

  // Releasing old Session's physical close notifies remaining bound actor2 once and leaves
  // the successor binding untouched; stale seal timeout also has no effect.
  await originalClose(closeRequests[0].actorId, closeRequests[0].expected);
  await host.streamBindingRuntime.cleanup(context);
  assert.deepEqual(disconnects.sort(), [actor2.actorId]);

  await routes.clearRelocation(
    actor1.actorId,
    new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.DeadlineExceeded,
      'stale seal timeout'
    ),
    'stale-seal-id'
  );
  assert.equal(await routes.find(actor1.actorId), successor);
  assert.equal(
    await routes.submitCurrent(actor1.actorId, successor.bindingToken, async () => 'sent'),
    'sent'
  );
});

test('command 42 sender deadline terminates even while RouteMesh submit is pending', async () => {
  const registration = framework.createFrameworkRegistration(
    framework.createFrameworkOptions((builder) => {
      builder.configureLocations().sessionRelocationSealTimeoutMs(10);
    })
  );
  const relocationRuntime = new ZLinkHostServiceRelocationRuntime({
    registration,
    spotManager: () => undefined,
    locationStore: () => undefined,
    liveDescriptors: async () => [],
    currentOwner: () => undefined,
    meshNode: () => ({
      status: () => ({ routingId: 'source' }),
      sendToNode: async () => await new Promise(() => {})
    })
  });

  const keepAlive = setTimeout(() => {}, 1_000);
  try {
    await assert.rejects(
      relocationRuntime.requestSessionRelocationSeal(
        'play.route',
        'session-owner',
        serviceSessionRelocationSeal('actor-pending-command-42')
      ),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
  } finally {
    clearTimeout(keepAlive);
  }
  await relocationRuntime.dispose();
});

test('service-wire command 42 accepts one-way ingress before matching abort delivers it', async () => {
  const socket = new FakeStreamSocket();
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session', 'public-session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-service-abort',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const seal = serviceSessionRelocationSeal('actor-service-abort');
  const first =
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const retry =
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  assert.deepEqual(retry, first);
  assert.deepEqual(first.actor, seal.actor);
  await assert.rejects(
    hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal({
      ...seal,
      actor: { ...seal.actor, authorityOwnerGeneration: 12n }
    }),
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );

  context.enterDispatch(serviceRelayDispatchHeader('HeldAfterSeal'));
  try {
    const relaying = actor.relay(serviceRelayMessage('{"held":true}'));
    await relaying;
    assert.equal(socket.boundActorSends.length, 0);

    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute({
      relocation: { ...seal.relocation, low: 10n },
      coordinator: seal.coordinator,
      senderRole: 'source',
      actor: seal.actor.actor,
      session: seal.session,
      route: { action: 'abort', currentAuthorityOwnerGeneration: 11n }
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(socket.boundActorSends.length, 0);

    const abort = {
      relocation: seal.relocation,
      coordinator: seal.coordinator,
      senderRole: 'source',
      actor: seal.actor.actor,
      session: seal.session,
      route: { action: 'abort', currentAuthorityOwnerGeneration: 11n }
    };
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(abort);
    await waitForCondition(
      () => socket.boundActorSends.length === 1,
      'accepted relay delivery after abort'
    );
    assert.equal(socket.boundActorSends.length, 1);
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(abort);
    assert.equal(socket.boundActorSends.length, 1);
  } finally {
    context.exitDispatch();
  }
});

test('one-way service-wire command 44 switches the route after relay admission', async () => {
  const socket = new FakeStreamSocket();
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session', 'public-session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-service-commit',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const seal = serviceSessionRelocationSeal('actor-service-commit');
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const commit = serviceSessionRelocationRoute(seal);

  context.enterDispatch(serviceRelayDispatchHeader('HeldUntilCommit'));
  try {
    const relaying = actor.relay(serviceRelayMessage('{"commit":true}'));
    await relaying;
    assert.equal(socket.boundActorSends.length, 0);
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit);
    assert.equal(
      String((await host.streamBindingRuntime.find(actor.actorId)).ref.nodeRid),
      'target'
    );
    await waitForCondition(
      () => socket.boundActorSends.length === 1,
      'accepted relay delivery after route commit'
    );
    assert.equal(socket.boundActorSends.length, 1);

    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit);
    assert.equal(socket.boundActorSends.length, 1);
    await assert.rejects(
      hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute({
        ...commit,
        route: { ...commit.route, targetNodeGeneration: 5n }
      }),
      (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
    );
  } finally {
    context.exitDispatch();
  }
});

test('command 36 preserves the generated Actor fence and channel presence', () => {
  const golden = JSON.parse(fs.readFileSync(goldenPath('bound-session-send-v2.json'), 'utf8'));
  const actor = {
    actor: { actorId: 'actor-a', generation: 1n, nodeRid: 'dst' },
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  const descriptor = { packetName: 'Ping', contentType: 'application/json' };
  for (const [index, channel] of [undefined, 0, 255].entries()) {
    const frames = golden.canonical[index].framesHex.map((hex) => Buffer.from(hex, 'hex'));
    const { wire } = decodeRouteMeshIngress(frames, false);
    assert.deepEqual(serviceStatefulWire.decodeStatefulHeader(wire), {
      kind: 'boundSessionSend', actor, expectedBindingGeneration: 5n,
      ...(channel === undefined ? {} : { channel })
    });
    assert.deepEqual(serviceStatefulWire.encodeBoundSessionSendHeader(actor, 5n, descriptor, channel), frames[0]);
  }
});

function boundSessionFixtureParts(fence, bindingGeneration, body) {
  const descriptor = { packetName: 'RelocationNotice', contentType: 'application/json' };
  const head = serviceStatefulWire.encodeBoundSessionSendHeader(fence, bindingGeneration, descriptor);
  return [head, Buffer.from(JSON.stringify(body))];
}

test('production command 36 is sent by binding identity after owner lifecycle fields advance', async () => {
  const actorId = 'actor-command36-sender-lease';
  const wireHeaders = [];
  const ingressResults = [];
  let reliableParts;
  let serviceIngress;
  const raw = {
    ...sessionBindingControlPorts(),
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler) {
      serviceIngress = handler;
    },
    async sendApplication(targetNodeRid, parts) {
      assert.equal(targetNodeRid, 'session-owner');
      reliableParts = parts;
      wireHeaders.push(serviceStatefulWire.decodeStatefulHeader(parseServiceWireMessage('ServiceRecord', parts[0])));
      const result = await serviceIngress({
        ...decodeRouteMeshIngress(parts, false),
        sourceRoutingId: 'actor-node',
        sourceNodeGeneration: 4n,
        parts
      });
      ingressResults.push(result);
      return result === 'application';
    }
  };
  const serviceRuntime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'actor-node', 4n));
  const serviceActor = serviceRuntime.restoreActorAuthority(
    actorId,
    'actor',
    5n,
    11n,
    'actor-node',
    4n,
    1n
  );
  const aggregateHost = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = aggregateHost.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(
      new FakeStreamSocket(),
      'session',
      undefined,
      undefined,
      undefined,
      'public-session'
    )
  );
  await context.actors.bind({
    nodeRid: 'actor-node',
    actorId,
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    ownerNodeGeneration: 4n,
    bindingGeneration: 1n,
    acceptedHighWater: 0n
  });
  const deliveredChannels = [];
  const bindingResult = await serviceRuntime.bindSession(
    'session',
    serviceActor.ref,
    1000,
    (_sessionRid, _payload, channel) => {
      deliveredChannels.push(channel);
      return true;
    },
    undefined
  ).promise;
  assert.equal(bindingResult.terminalResult, RequestResult.Ok);
  const binding = serviceRuntime.sessionBindings('session')[0];
  assert.ok(binding);
  serviceRuntime.restoreActorSessionBinding(
    serviceActor.ref,
    'session-owner',
    'session',
    binding.bindingGeneration
  );

  const serviceSubmitResults = [];
  const { host: senderHost, meshRuntime: senderHostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(senderHostMesh, {
    primaryMeshNode: {
      status: () => ({
        routingId: zlink.RoutingId.from('actor-node'),
        lifecycleGeneration: 4n
      }),
      async sendActorBoundSession(actor, bindingGeneration) {
        const result = await serviceRuntime.sendBoundSession(actor, bindingGeneration, {
          packetName: 'RelocationNotice',
          contentType: 'application/json',
          payload: Buffer.from('{"accepted":true}')
        });
        serviceSubmitResults.push(result);
        return result;
      },
      async closeActorBoundSession() {}
    }
  });
  const state = actorStateWithBoundSession({
    actor: { actorId },
    nativeActorRef: serviceActor.ref,
    boundSession: {
      sessionNodeRid: serviceActor.ref.nodeRid,
      bindingGeneration: binding.bindingGeneration
    },
    locationGeneration: 11n
  });
  senderHost.setActorManager({ getState: (id) => id === actorId ? state : undefined });

  await actorBoundSession(senderHost.createActorManagerOptions(), state)
    .send({ accepted: true })
    .packetName('RelocationNotice')
    .submit();

  assert.equal(wireHeaders.length, 1);
  assert.equal(wireHeaders[0].actor.targetNodeGeneration, 4n);
  assert.equal(wireHeaders[0].actor.authorityOwnerGeneration, 11n);
  assert.equal(wireHeaders[0].expectedBindingGeneration, binding.bindingGeneration);
  assert.deepEqual(serviceSubmitResults, [SubmitResult.Ok]);
  assert.deepEqual(ingressResults, ['application']);
  assert.deepEqual(deliveredChannels, [undefined]);

  // Session-Actor binding section 3 item 3: the binding survives an owner
  // lifecycle change, so the source keeps sending by SessionRid and binding
  // generation. The ActorRef's owner lifecycle copies are not send conditions.
  state.setLocationGeneration(12n);
  await actorBoundSession(senderHost.createActorManagerOptions(), state)
    .send({ accepted: true })
    .packetName('RelocationNotice')
    .submit();
  assert.deepEqual(serviceSubmitResults, [SubmitResult.Ok, SubmitResult.Ok]);
  assert.deepEqual(ingressResults, ['application', 'application']);
  assert.deepEqual(deliveredChannels, [undefined, undefined]);
  for (const channel of [0, 255]) {
    const head = serviceStatefulWire.encodeBoundSessionSendHeader(
      wireHeaders[0].actor, binding.bindingGeneration,
      { packetName: 'RelocationNotice', contentType: 'application/json' }, channel
    );
    const parts = [head, reliableParts[1]];
    assert.equal(await serviceIngress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: 'actor-node',
      sourceNodeGeneration: 4n,
      parts
    }), 'application');
  }
  assert.deepEqual(deliveredChannels, [undefined, undefined, 0, 255]);
  serviceRuntime.close();
});

test('M1 actorJoin actual command 36 reaches the current Session binding during relocation seal', async () => {
  let serviceIngress;
  const serviceRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        observePeerRoute: () => ({ generation: 1n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved() {
          return () => {};
        },
        setServiceIngress(handler) {
          serviceIngress = handler;
        }
      },
      'session-owner',
      4n
    )
  );
  const serviceActor = serviceRuntime.restoreActorAuthority(
    'actor-fifo-terminal',
    'actor',
    5n,
    11n,
    'session-owner',
    4n,
    1n
  );
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(new FakeStreamSocket(), 'session', 'public-session')
  );
  await context.actors.bind({
    nodeRid: 'session-owner',
    actorId: 'actor-fifo-terminal',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    ownerNodeGeneration: 4n,
    bindingGeneration: 1n,
    acceptedHighWater: 41n
  });
  const sealTemplate = serviceSessionRelocationSeal('actor-fifo-terminal');
  const seal = {
    ...sealTemplate,
    actor: {
      ...sealTemplate.actor,
      actor: { ...sealTemplate.actor.actor, nodeRid: 'session-owner' },
      targetNodeGeneration: 4n
    },
    session: {
      ...sealTemplate.session,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 4n,
      bindingGeneration: 1n
    }
  };
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const delivered = [];
  const bindingResult = await serviceRuntime.bindSession(
    'session',
    serviceActor.ref,
    1000,
    (_sessionRid, payloadFrame) => {
      delivered.push(
        JSON.parse(payloadFrame.payload.toString('utf8'))
          .order
      );
      return true;
    },
    undefined
  ).promise;
  assert.equal(bindingResult.terminalResult, RequestResult.Ok);
  const binding = serviceRuntime.sessionBindings('session')[0];
  assert.ok(binding);
  const command36 = async (
    order,
    actorFence = {
      actor: serviceActor.ref,
      targetNodeGeneration: 4n,
      authorityOwnerGeneration: serviceActor.authorityOwnerGeneration,
      ownerLeaseGeneration: 13n
    },
    expectedBindingGeneration = binding.bindingGeneration,
    sourceRoutingId = actorFence.actor.nodeRid
  ) => {
    const parts = boundSessionFixtureParts(actorFence, expectedBindingGeneration, { order });
    return serviceIngress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId,
      sourceNodeGeneration: actorFence.targetNodeGeneration,
      parts
    });
  };
  assert.equal(
    await command36(0, {
      actor: serviceActor.ref,
      targetNodeGeneration: 4n,
      authorityOwnerGeneration: serviceActor.authorityOwnerGeneration + 1n,
      ownerLeaseGeneration: 13n
    }),
    'application'
  );
  assert.equal(
    await command36(0, {
      actor: serviceActor.ref,
      targetNodeGeneration: 5n,
      authorityOwnerGeneration: serviceActor.authorityOwnerGeneration,
      ownerLeaseGeneration: 13n
    }),
    'application'
  );
  assert.equal(
    await command36(0, {
      actor: serviceActor.ref,
      targetNodeGeneration: 4n,
      authorityOwnerGeneration: serviceActor.authorityOwnerGeneration,
      ownerLeaseGeneration: 14n
    }),
    'application'
  );
  assert.equal(await command36(0, undefined, binding.bindingGeneration + 1n), 'protocolError');
  assert.equal(await command36(1), 'application');
  assert.equal(await command36(2), 'application');
  const targetFence = {
    actor: { ...serviceActor.ref, nodeRid: 'target' },
    targetNodeGeneration: 4n,
    authorityOwnerGeneration: 12n,
    ownerLeaseGeneration: 14n
  };
  assert.equal(await command36(3, targetFence), 'application');
  assert.equal(await command36(3, targetFence), 'application');
  assert.deepEqual(delivered, [0, 0, 0, 1, 2, 3, 3]);

  const commit = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'target',
    targetAuthorityOwnerGeneration: 12n
  });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute({
    ...commit,
    relocation: { ...commit.relocation, low: commit.relocation.low + 1n }
  });
  assert.deepEqual(delivered, [0, 0, 0, 1, 2, 3, 3]);

  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit);
  assert.deepEqual(delivered, [0, 0, 0, 1, 2, 3, 3]);
  await assert.rejects(
    hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute({
      ...commit,
      route: { ...commit.route, targetNodeGeneration: 5n }
    }),
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit);
  // Session-Actor binding section 3 item 3 and section 8.1: after the route
  // change the Session owner admits by binding identity alone. The producer
  // peer and the header's route fields are not a second admission decision.
  assert.equal(await command36(4), 'application');
  assert.equal(
    await command36(5, targetFence, binding.bindingGeneration, 'session-owner'),
    'application'
  );
  assert.equal(await command36(6, targetFence), 'application');
  assert.equal(
    await command36(7, {
      ...targetFence,
      ownerLeaseGeneration: 15n
    }),
    'application'
  );
  assert.equal(await command36(8, targetFence, binding.bindingGeneration + 1n), 'protocolError');
  assert.deepEqual(delivered, [0, 0, 0, 1, 2, 3, 3, 4, 5, 6, 7]);
  serviceRuntime.close();
});

test('command 36 refused as not current is traced with the closed flow vocabulary', async () => {
  let serviceIngress;
  const serviceRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        observePeerRoute: () => ({ generation: 1n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved() {
          return () => {};
        },
        setServiceIngress(handler) {
          serviceIngress = handler;
        }
      },
      'session-owner',
      4n
    )
  );
  const serviceActor = serviceRuntime.restoreActorAuthority(
    'actor-command36-stale-trace',
    'actor',
    5n,
    11n,
    'session-owner',
    4n,
    1n
  );
  const traced = [];
  const begun = [];
  let tracing = false;
  serviceRuntime.setDispatchErrorReporter(
    {
      captureEnabled: () => false,
      report() {},
      flow: {
        begin(outcome) {
          begun.push(outcome);
          return tracing ? { trace: (event) => traced.push(event) } : undefined;
        }
      }
    },
    'play.route'
  );
  let deliveries = 0;
  const bindingResult = await serviceRuntime.bindSession('session', serviceActor.ref, 1000, () => {
    deliveries += 1;
    return true;
  }).promise;
  assert.equal(bindingResult.terminalResult, RequestResult.Ok);
  const binding = serviceRuntime.sessionBindings('session')[0];
  assert.ok(binding);
  const command36 = (expectedBindingGeneration) => {
    const fence = {
      actor: serviceActor.ref, targetNodeGeneration: 4n,
      authorityOwnerGeneration: 11n, ownerLeaseGeneration: 13n
    };
    const parts = boundSessionFixtureParts(fence, expectedBindingGeneration, {});
    return serviceIngress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: 'session-owner',
      sourceNodeGeneration: 4n,
      parts
    });
  };

  // Tracing off: the refusal builds no event.
  assert.equal(await command36(binding.bindingGeneration + 1n), 'protocolError');
  assert.deepEqual(traced, []);

  // Session-Actor binding section 3 item 4: tracing on records the refusal.
  tracing = true;
  assert.equal(await command36(binding.bindingGeneration + 1n), 'protocolError');
  assert.equal(await command36(binding.bindingGeneration), 'application');
  assert.equal(deliveries, 1);
  assert.equal(traced.length, 1);
  assert.equal(traced[0].outcome, 'dropped');
  assert.equal(traced[0].surface, 'streamSession');
  assert.equal(traced[0].messageKind, 'send');
  assert.equal(traced[0].errorReason, 'stale_target');
  assert.equal(traced[0].packetName, 'RelocationNotice');
  assert.equal(traced[0].actorId, 'actor-command36-stale-trace');
  assert.equal(traced[0].sourceRid, 'session-owner');
  assert.deepEqual(begun, ['dropped', 'dropped']);
  serviceRuntime.close();
});

test('actual raw command 36 from an authenticated peer is admitted by the current binding alone', async () => {
  const actorId = 'actor-command36-authenticated-source';
  const { runtime: raw, records } = rawMeshFixture({
    descriptor: testServiceNodeDescriptor('session-owner', 4n),
    onMailboxReady(domain) {
      const claim = raw.mailbox.tryClaim(domain, 1, Number.MAX_SAFE_INTEGER);
      assert.ok(claim);
      try {
        acceptSessionBindingControl(claim.records[0]);
      } finally {
        raw.mailbox.release(claim);
      }
    },
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration())
  }, {
    routesSnapshot: () => [
      { routingId: 'source', routeGeneration: 1n },
      { routingId: 'target', routeGeneration: 2n }
    ],
    submitSend: () => ({ result: SubmitResult.Ok, admitted: Promise.resolve() })
  });
  await raw.observeSelectedRoutes();
  for (const [peer, generation, route] of [['source', 4n, 1n], ['target', 5n, 2n]]) {
    records.push({ sourceRid: peer, sourceRoute: Buffer.from(peer), routeGeneration: route,
      parts: serviceRecord([require('./helpers/route-mesh-wire').encodeRouteMeshAdmission(serviceWire.M6aServiceWireCommand.admit, testServiceNodeDescriptor(peer, generation))]), close() {} });
    assert.equal(await raw.pumpOne(0), 'infrastructure');
    assert.equal(raw.topology.peer(peer).descriptor.lifecycleGeneration, generation);
  }
  const serviceRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(raw, 'session-owner', 4n)
  );
  const serviceActor = serviceRuntime.restoreActorAuthority(
    actorId,
    'actor',
    5n,
    11n,
    'session-owner',
    4n,
    1n
  );
  let deliveries = 0;
  const bindingResult = await serviceRuntime.bindSession(
    'session',
    serviceActor.ref,
    1000,
    () => {
      deliveries += 1;
      return true;
    },
    undefined
  ).promise;
  assert.equal(bindingResult.terminalResult, RequestResult.Ok);
  const binding = serviceRuntime.sessionBindings('session')[0];
  assert.ok(binding);
  const parts = boundSessionFixtureParts({
    actor: { ...serviceActor.ref, nodeRid: 'target' }, targetNodeGeneration: 5n,
    authorityOwnerGeneration: 12n, ownerLeaseGeneration: 14n
  }, binding.bindingGeneration, { accepted: true });
  const ingress = (sourceRid) => {
    records.push({ sourceRid, routeGeneration: sourceRid === 'source' ? 1n : 2n,
      sourceRoute: Buffer.from(sourceRid), parts: serviceRecord(parts), close() {} });
    return raw.pumpOne(0);
  };

  // The transport boundary authenticated both peers. Which peer produced the
  // push is not compared with the header's Actor route (Session-Actor binding
  // section 8.1); the current binding admits both.
  assert.equal(await ingress('source'), 'application');
  assert.equal(deliveries, 1);
  assert.equal(await ingress('target'), 'application');
  assert.equal(deliveries, 2);
  serviceRuntime.close();
  raw.close();
});

test('source and target command 36 push reach the client before command 44', async () => {
  const actorId = 'actor-command36-off-wire-owner-advance';
  const sourceRef = {
    actorId,
    objectGeneration: 5n,
    generation: 5n,
    nodeRid: 'session-owner',
    meshName: 'play.route',
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    ownerNodeGeneration: 4n,
    bindingGeneration: 1n,
    acceptedHighWater: 0n
  };
  const aggregate = await testActorRouteAggregate(sourceRef, 8, 'session');
  let serviceIngress;
  const serviceRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        observePeerRoute: () => ({ generation: 1n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved() {
          return () => {};
        },
        setServiceIngress(handler) {
          serviceIngress = handler;
        }
      },
      'session-owner',
      4n
    )
  );
  const serviceActor = serviceRuntime.restoreActorAuthority(
    actorId,
    'actor',
    5n,
    11n,
    'session-owner',
    4n,
    1n
  );
  const delivered = [];
  const bindingResult = await serviceRuntime.bindSession(
    'session',
    serviceActor.ref,
    1000,
    (_sessionRid, payloadFrame) => {
      delivered.push(
        JSON.parse(payloadFrame.payload.toString('utf8'))
          .order
      );
      return true;
    },
    undefined
  ).promise;
  assert.equal(bindingResult.terminalResult, RequestResult.Ok);
  const binding = serviceRuntime.sessionBindings('session')[0];
  assert.ok(binding);

  const seal = {
    actorId,
    actorGeneration: 5n,
    actorOwnershipGeneration: 11n,
    bindingGeneration: 1n,
    ownerLeaseGeneration: 13n,
    sessionIdentity: 'session',
    actorNodeRid: 'session-owner',
    actorNodeGeneration: 4n,
    sealId: 'off-wire-owner-advance-seal'
  };
  await aggregate.sealRelocation(seal, {
    objectGeneration: 5n,
    authorityOwnerGeneration: 11n,
    bindingGeneration: 1n,
    ownerLeaseGeneration: 13n
  });
  const targetRef = {
    ...sourceRef,
    nodeRid: 'target',
    ownershipGeneration: 12n,
    ownerLeaseGeneration: 14n,
    ownerNodeGeneration: 5n
  };
  await aggregate.publish(targetRef);

  const command36 = async (order, actorNodeRid, actorNodeGeneration, authority, ownerLease) => {
    const fence = {
      actor: { ...serviceActor.ref, nodeRid: actorNodeRid }, targetNodeGeneration: actorNodeGeneration,
      authorityOwnerGeneration: authority, ownerLeaseGeneration: ownerLease
    };
    const parts = boundSessionFixtureParts(fence, binding.bindingGeneration, { order });
    return serviceIngress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: actorNodeRid,
      sourceNodeGeneration: actorNodeGeneration,
      parts
    });
  };

  assert.equal(await command36(0, 'session-owner', 4n, 11n, 13n), 'application');
  assert.equal(await command36(1, 'target', 5n, 12n, 14n), 'application');
  assert.equal(await command36(2, 'target', 5n, 11n, 13n), 'application');
  assert.equal(await command36(3, 'target', 5n, 12n, 15n), 'application');
  assert.equal(await command36(4, 'other-target', 6n, 12n, 14n), 'application');
  assert.equal(await command36(5, 'future-target', 6n, 13n, 15n), 'application');
  assert.deepEqual([...delivered].sort(), [0, 1, 2, 3, 4, 5].sort());

  await aggregate.owner.applyRelocation(
    actorId,
    seal.sealId,
    'off-wire-owner-advance-apply',
    async () => {
      assert.equal(await aggregate.port.abortActorRouteSeal(actorId, seal.sealId), true);
    }
  );
  assert.deepEqual([...delivered].sort(), [0, 1, 2, 3, 4, 5].sort());
  serviceRuntime.close();
});

test('relocation target binding republish delivers the post-Join bound-session push exactly once', async (t) => {
  const relocationBehavior = JSON.parse(
    fs.readFileSync(
      path.resolve(__dirname, '../../../../runtime/conformance/relocation-behavior-v1.json'),
      'utf8'
    )
  );
  const boundSessionBehavior = JSON.parse(
    fs.readFileSync(
      path.resolve(__dirname, '../../../../runtime/conformance/bound-session-relocation-v1.json'),
      'utf8'
    )
  );
  const behavior = relocationBehavior.trafficScenarios.find(
    (value) => value.name === 'target-lifecycle-callback-bound-session-push'
  );
  assert.ok(behavior, 'relocation behavior fixture must define the callback push scenario');
  assert.equal(boundSessionBehavior.trafficScenarios.actorJoinLifecycle, behavior.name);
  assert.equal(boundSessionBehavior.invariants.latePredecessorTerminalAffectsSuccessor, false);

  const actorId = 'actor-lifecycle-callback-push';
  const socket = new FakeStreamSocket();
  const { host: sessionHost, relay: sessionHostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const { host: targetHost, relay: targetHostRelay , meshRuntime: targetHostMesh } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = sessionHost.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session', 'public-session')
  );
  const sourceActorRef = {
    nodeRid: 'source',
    actorId,
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  };
  await context.actors.bind(sourceActorRef);
  const seal = serviceSessionRelocationSeal(actorId);
  const targetState = new framework.ZLinkActorRuntimeState(actorId);
  targetState.rememberMeshName('callback.mesh');
  targetState.setNativeActorRef({ nodeRid: 'target', actorId, generation: 5n });
  targetState.setLocationGeneration(12n);
  targetHost.locationOwner.runtime = {
    currentOwnerToken: { ownerId: 'target-owner', leaseGeneration: 14n }
  };
  // The relocation delivers the binding it carried; its seal stays with the relocation.
  targetState.installBoundSessionBinding({
    routerChannelId: 'session.route',
    targetNodeRid: 'session-owner',
    spotId: 'session-entry',
    sessionNodeRid: 'session-owner',
    sessionRid: 'session',
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 6n
  });
  targetHost.setActorManager({
    getState(requestedActorId) {
      return requestedActorId === actorId ? targetState : undefined;
    }
  });
  Object.assign(targetHostMesh, {
    meshNode(meshName) {
      assert.equal(meshName, 'callback.mesh');
      return {
        status: () => ({ routingId: 'target', lifecycleGeneration: 4n }),
        peers: () => [{ routingId: 'session-owner', lifecycleGeneration: 4n }],
        async sendActorBoundSession(actor, expectedBindingGeneration, parts) {
          assert.equal(actor.actorId, actorId);
          assert.equal(expectedBindingGeneration, 6n);
          remoteSubmissions += 1;
          socket.send('session', { bytes: Buffer.from(parts[0].data()) });
          return SubmitResult.Ok;
        },
        closeActorBoundSession: () => {
          throw new Error('unexpected closeActorBoundSession');
        }
      };
    }
  });
  targetHostRelay.boundSessions.resolveRemoteBoundSessionTarget = (
    sessionNodeRid,
    sessionRid
  ) => {
    assert.equal(String(sessionNodeRid), 'session-owner');
    assert.equal(String(sessionRid), 'session');
    return {
      routerChannelId: 'session.route',
      targetNodeRid: 'session-owner',
      spotId: 'session-entry',
      sessionNodeRid,
      sessionRid
    };
  };
  let remoteSubmissions = 0;
  targetHost.routeTransport.submitInfrastructure = async (
    _routerChannelId,
    _targetNodeRid,
    packetName,
    payload
  ) => {
    assert.equal(packetName, '__zlink.actor.bound_session.send');
    remoteSubmissions += 1;
    return await sessionHostRelay.boundSessions.receiveRemoteBoundSessionSend(payload);
  };

  await sessionHostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);

  let postJoinPush;
  class CallbackSpot {
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor() {
      // actorClient.sendToActor completes on one-way admission. The Actor
      // handler that issues the bound push runs on a later owner turn.
      postJoinPush = new Promise((resolve, reject) => {
        setImmediate(() => {
          actorBoundSession(targetHost.createActorManagerOptions(), targetState)
            .send({ event: 'joined' })
            .packetName('JoinedNotice')
            .submit()
            .then(resolve, reject);
        });
      });
    }
  }
  const bindingExecutor = new ZLinkActorSerialExecutor(actorId, undefined);
  t.after(() => bindingExecutor.close());
  const callbackManager = new framework.DefaultZLinkSpotManager({
    executeEntryActor: (_meshName, _actorId, operation) => bindingExecutor.execute(operation),
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [CallbackSpot],
    entrySpotCallbacks: { async onLeaveActor() {} }
  });
  targetHost.setSpotManager(callbackManager);
  await callbackManager.getOrCreate('callback.mesh', CallbackSpot, 'callback-spot');
  const callbackActor = {
    actorId,
    context: {
      actorId,
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: 'target', actorId, generation: 5n },
          actorType: 'CallbackActor',
          membershipEpoch: 1n
        };
      }
    }
  };
  const joinRequest = zlink.Message.from('join');
  try {
    await callbackManager.admitActorJoin(
      'callback-spot',
      callbackActor,
      joinRequest,
      () => undefined
    );
  } finally {
    joinRequest.close();
  }
  assert.notEqual(postJoinPush, undefined);
  await postJoinPush;
  await waitForCondition(
    () => remoteSubmissions === 1,
    'OnJoinedActor public bound-session push arrival at its Session owner'
  );
  const deliveredApplicationFrameCount = () =>
    socket.sends.filter(
      ([, message]) =>
        decodeServerFrame(bytesOf(message)).header.kind !==
        streamProtocol.ZLinkStreamMessageKind.Control
    ).length;
  assert.equal(deliveredApplicationFrameCount(), 1);

  const bindingTerminals = [];
  await targetHost.dispatchMeshRecord(
    () => 'remote',
    'callback.mesh',
    { ownerKind: framework.ReadyOwnerKind.Actor },
    {
      kind: framework.ReceiveKind.ActorBinding,
      kindData: {
        kind: 'actorBinding',
        transition: 'active',
        actor: { nodeRid: 'target', actorId, generation: 5n },
        actorNodeGeneration: 4n,
        authorityOwnerGeneration: 12n,
        ownerLeaseGeneration: 99n,
        bindingGeneration: 6n,
        sessionNodeRid: 'session-owner',
        sessionRid: 'session',
        sessionOwnerNodeGeneration: 4n,
        sessionOwnerId: 'session-owner-id',
        sessionOwnerLeaseGeneration: 8n
      },
      parts: [],
      reply() {
        bindingTerminals.push('ok');
        return SubmitResult.Ok;
      },
      replyFailure() {
        bindingTerminals.push('failed');
        return SubmitResult.Ok;
      }
    }
  );
  assert.equal(targetState.ownsLocation, false);
  assert.deepEqual(bindingTerminals, ['ok']);

  const commit = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'target',
    targetAuthorityOwnerGeneration: 12n
  });
  await sessionHostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(
    commit
  );
  assert.equal(deliveredApplicationFrameCount(), 1);

  const deliveryBeforeDuplicate = deliveredApplicationFrameCount();
  await sessionHostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(
    commit
  );
  assert.equal(deliveredApplicationFrameCount(), 1);
  assert.equal(
    deliveredApplicationFrameCount() - deliveryBeforeDuplicate,
    boundSessionBehavior.invariants.duplicateRouteTerminalAdditionalDelivery
  );
});

test('M2 actorJoin A-to-B-to-A successor command 42 proceeds after command 44 applies before target terminal', async () => {
  const actorId = 'actor-serialized-round-trip';
  const predecessorTemplate = serviceSessionRelocationSeal(actorId);
  const predecessor = {
    ...predecessorTemplate,
    coordinator: {
      ...predecessorTemplate.coordinator,
      leaseGeneration: 13n
    }
  };
  const successor = {
    ...predecessor,
    relocation: { high: 17n, low: 19n },
    coordinator: {
      ownerId: 'target-owner',
      leaseGeneration: 14n,
      nodeRid: 'target',
      nodeGeneration: 4n,
      expectedAuthorityStoreVersion: 'store-v18'
    },
    actor: {
      actor: { actorId, generation: 5n, nodeRid: 'target' },
      targetNodeGeneration: 4n,
      authorityOwnerGeneration: 12n,
      ownerLeaseGeneration: 14n
    }
  };
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(new FakeStreamSocket(), 'session', 'public-session')
  );
  await context.actors.bind({
    nodeRid: 'source',
    actorId,
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const route = serviceSessionRelocationRoute(predecessor, {
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    targetAuthorityOwnerGeneration: 12n
  });
  const successorRoute = serviceSessionRelocationRoute(successor, {
    targetNodeRid: 'source',
    targetNodeGeneration: 2n,
    targetAuthorityOwnerGeneration: 13n
  });
  let authorityReads = 0;
  const sentCommands = [];
  let routeCommitCalls = 0;
  let publishFirstCommit;
  const firstCommitPublished = new Promise((resolve) => {
    publishFirstCommit = resolve;
  });
  let releaseFirstCommit;
  const firstCommitTerminalGate = new Promise((resolve) => {
    releaseFirstCommit = resolve;
  });
  const commitActorRoute = host.streamBindingRuntime.commitActorRoute.bind(
    host.streamBindingRuntime
  );
  host.streamBindingRuntime.commitActorRoute = async (...args) => {
    routeCommitCalls += 1;
    const result = await commitActorRoute(...args);
    if (routeCommitCalls === 1) {
      publishFirstCommit();
      await firstCommitTerminalGate;
    }
    return result;
  };
  const relocationRuntime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    locationStore: () => ({
      readAuthority: async () => {
        authorityReads += 1;
        throw new Error('Session owner must not duplicate Location authority validation.');
      }
    }),
    liveDescriptors: async () => [],
    currentOwner: () => ({ ownerId: 'session-owner-id', leaseGeneration: 8n }),
    meshNode: () => ({
      status: () => ({ routingId: 'session-owner', lifecycleGeneration: 4n }),
      peers: () => [
        { routingId: 'source', lifecycleGeneration: 2n, state: 3 },
        { routingId: 'target', lifecycleGeneration: 4n, state: 3 }
      ],
      sendToNode: (_target, bytes) => {
        sentCommands.push(require('./helpers/route-mesh-wire').decodeHeader(bytes).command);
        return SubmitResult.Ok;
      }
    }),
    boundSessionRelocation: {
      receiveSeal: (value, signal, onInstalled) =>
        hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(
          value,
          signal,
          onInstalled
        ),
      receiveRoute: (value) =>
        hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(value),
      clear: () => hostRelay.boundSessions.clearServiceWireSessionRelocations()
    }
  });
  const dispatch = async (sourceNodeRid, bytes) => {
    const parts = [bytes];
    const ingress = require('./helpers/route-mesh-wire').decodeRouteMeshIngress(parts, false);
    return await relocationRuntime.tryHandleControl('play.route', {
      sourceNodeRid,
      parts: [toTestMessagePart(bytes)],
      serviceIngress: { ...ingress, sourceRoutingId: sourceNodeRid, parts }
    });
  };

  try {
    assert.equal(
      await dispatch('source', serviceStatefulWire.encodeSessionRelocationSeal(predecessor)),
      true
    );
    const routeBytes = serviceStatefulWire.encodeSessionRelocationRoute(route);
    const concurrentRoutePromises = [
      dispatch('target', routeBytes),
      dispatch('target', routeBytes)
    ];
    await firstCommitPublished;
    assert.equal(String((await host.streamBindingRuntime.find(actorId)).ref.nodeRid), 'target');
    let successorAdmitted = false;
    const successorSeal = dispatch(
      'target',
      serviceStatefulWire.encodeSessionRelocationSeal(successor)
    ).then((value) => {
      successorAdmitted = true;
      return value;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(successorAdmitted, true);
    assert.deepEqual(sentCommands, [
      serviceStatefulWire.M6bServiceWireCommand.sessionRelocationSealed,
      serviceStatefulWire.M6bServiceWireCommand.sessionRelocationSealed
    ]);
    releaseFirstCommit();
    const concurrentRoutes = await Promise.allSettled(concurrentRoutePromises);
    assert.equal(
      concurrentRoutes.every((result) => result.status === 'fulfilled' && result.value === true),
      true
    );
    assert.equal(routeCommitCalls, 1);
    assert.equal(await successorSeal, true);
    assert.equal(
      await dispatch('source', serviceStatefulWire.encodeSessionRelocationRoute(successorRoute)),
      true
    );
    assert.equal(String((await host.streamBindingRuntime.find(actorId)).ref.nodeRid), 'source');
    assert.equal(routeCommitCalls, 2);
    assert.equal(
      await dispatch('source', serviceStatefulWire.encodeSessionRelocationRoute(successorRoute)),
      true
    );
    assert.equal(routeCommitCalls, 2, 'an exact duplicate command 44 cannot reapply the route');
    assert.equal(authorityReads, 0);
    assert.deepEqual(sentCommands, [
      serviceStatefulWire.M6bServiceWireCommand.sessionRelocationSealed,
      serviceStatefulWire.M6bServiceWireCommand.sessionRelocationSealed
    ]);
  } finally {
    await relocationRuntime.dispose();
  }
});

test('concurrent identical ownership terminals commit once while push submits during seal', async (t) => {
  const actorId = 'actor-concurrent-ownership-terminal';
  const seal = serviceSessionRelocationSeal(actorId, {
    relocation: { high: 21n, low: 22n }
  });
  const sealId = serviceSessionSealKey(seal);
  let currentRef = {
    actorId,
    objectGeneration: 5n,
    meshName: 'test.mesh',
    nodeRid: 'source',
    bindingGeneration: 6n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    acceptedHighWater: 41n
  };
  const routeAggregate = await testActorRouteAggregate(currentRef);
  let commitCalls = 0;
  const deliveries = [];
  const streamRuntime = {
    ...routeAggregate.port,
    find(requestedActorId) {
      assert.equal(requestedActorId, actorId);
      return { ref: currentRef };
    },
    authorityFence() {
      return {
        authorityOwnerGeneration: currentRef.ownershipGeneration,
        ownerLeaseGeneration: currentRef.ownerLeaseGeneration
      };
    },
    sessionRouteFence(requestedActorId) {
      assert.equal(requestedActorId, actorId);
      return {
        actor: currentRef,
        sessionRid: 'session',
        bindingGeneration: 6n
      };
    },
    async commitActorRoute(actorRef, _session, options) {
      commitCalls += 1;
      assert.deepEqual(options.releaseSeal, { sealId });
      await routeAggregate.publish(actorRef, options.releaseSeal);
      currentRef = actorRef;
      await new Promise((resolve) => setImmediate(resolve));
    },
    sendLocalBoundSessionFrame(requestedActorId, bytes) {
      assert.equal(requestedActorId, actorId);
      deliveries.push(JSON.parse(decodeFrame(bytes).payload).operation);
      return true;
    }
  };
  routeAggregate.attach(streamRuntime);
  const relay = new ZLinkRemoteBoundSessionRelay({
    currentOwner: () => undefined,
    routeTransport: {},
    streamBindingRuntime: () => streamRuntime,
    actorManager: () => undefined,
    meshRouters: {},
    destroyedActorRefs: new Map(),
    updateRemoteActorPacketTarget() {},
    actorPacketTargetForState: () => undefined
  });
  await relay.receiveServiceWireSessionRelocationSeal(seal);
  const wrongIdentity = await relay.receiveRemoteBoundSessionSend({
    packetName: framework.ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET,
    actorId,
    relocationSealId: `${sealId}:stale`,
    frame: boundPushFrame({ operation: 'must-not-retain' }, 'RelocationNotice', {}).toString('base64')
  });
  assert.deepEqual(wrongIdentity, { ok: true });
  assert.deepEqual(
    await relay.receiveRemoteBoundSessionSend({
      packetName: framework.ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET,
      actorId,
      relocationSealId: sealId,
      frame: boundPushFrame({ operation: 'retained' }, 'RelocationNotice', {}).toString('base64')
    }),
    { ok: true }
  );
  const route = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'target',
    targetAuthorityOwnerGeneration: 12n
  });

  const encodeRoute = serviceStatefulWire.encodeSessionRelocationRoute;
  let routeEncodings = 0;
  t.mock.method(serviceStatefulWire, 'encodeSessionRelocationRoute', (...args) => {
    routeEncodings++;
    return encodeRoute(...args);
  });
  const [first, duplicate] = await Promise.all([
    relay.receiveServiceWireSessionRelocationRoute(route),
    relay.receiveServiceWireSessionRelocationRoute(route)
  ]);
  assert.equal(first, undefined);
  assert.equal(duplicate, undefined);
  assert.equal(commitCalls, 1);
  assert.equal(routeEncodings, 2, 'each command 44 is serialized once for the binding owner');
  assert.deepEqual(deliveries, ['must-not-retain', 'retained']);
  assert.deepEqual(
    await relay.receiveRemoteBoundSessionSend({
      packetName: framework.ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET,
      actorId,
      relocationSealId: sealId,
      frame: boundPushFrame({ operation: 'terminal-replay' }, 'RelocationNotice', {}).toString('base64')
    }),
    { ok: true }
  );
  assert.deepEqual(deliveries, ['must-not-retain', 'retained', 'terminal-replay']);
});

test('concurrent identical abort terminals reopen once after push submits during seal', async () => {
  const actorId = 'actor-concurrent-abort-terminal';
  const seal = serviceSessionRelocationSeal(actorId, {
    relocation: { high: 31n, low: 32n }
  });
  const sealId = serviceSessionSealKey(seal);
  let abortCalls = 0;
  const deliveries = [];
  const routeAggregate = await testActorRouteAggregate({
    actorId,
    objectGeneration: 5n,
    meshName: 'test.mesh',
    nodeRid: 'source',
    bindingGeneration: 6n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    acceptedHighWater: 41n
  });
  const streamRuntime = {
    ...routeAggregate.port,
    sessionRouteFence(requestedActorId) {
      assert.equal(requestedActorId, actorId);
      return {
        actor: {
          actorId,
          objectGeneration: 5n,
          nodeRid: 'source'
        },
        sessionRid: 'session',
        bindingGeneration: 6n
      };
    },
    abortActorRouteSeal(requestedActorId, requestedSealId) {
      assert.equal(requestedActorId, actorId);
      abortCalls += 1;
      return routeAggregate.port.abortActorRouteSeal(requestedActorId, requestedSealId);
    },
    sendLocalBoundSessionFrame(requestedActorId, bytes) {
      assert.equal(requestedActorId, actorId);
      deliveries.push(JSON.parse(decodeFrame(bytes).payload).operation);
      return true;
    }
  };
  routeAggregate.attach(streamRuntime);
  const relay = new ZLinkRemoteBoundSessionRelay({
    currentOwner: () => undefined,
    routeTransport: {},
    streamBindingRuntime: () => streamRuntime,
    actorManager: () => undefined,
    meshRouters: {},
    destroyedActorRefs: new Map(),
    updateRemoteActorPacketTarget() {},
    actorPacketTargetForState: () => undefined
  });
  await relay.receiveServiceWireSessionRelocationSeal(seal);
  const retained = (operation) =>
    relay.receiveRemoteBoundSessionSend({
      packetName: framework.ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET,
      actorId,
      frame: boundPushFrame({ operation }, 'RelocationNotice').toString('base64')
    });
  await retained('retained-first');
  await retained('retained-second');
  const abort = serviceSessionRelocationRoute(seal, { action: 'abort' });

  await relay.receiveServiceWireSessionRelocationRoute({
    ...abort,
    relocation: { ...abort.relocation, low: abort.relocation.low + 1n }
  });
  assert.equal(abortCalls, 0);
  assert.deepEqual(deliveries, ['retained-first', 'retained-second']);

  const valid = relay.receiveServiceWireSessionRelocationRoute(abort);
  const conflicting = relay.receiveServiceWireSessionRelocationRoute({
    ...abort,
    route: { ...abort.route, currentAuthorityOwnerGeneration: 12n }
  });
  const duplicate = relay.receiveServiceWireSessionRelocationRoute(abort);
  await assert.rejects(
    conflicting,
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );
  const [first, duplicateResult] = await Promise.all([valid, duplicate]);
  assert.equal(first, undefined);
  assert.equal(duplicateResult, undefined);
  assert.equal(abortCalls, 1);
  assert.deepEqual(deliveries, ['retained-first', 'retained-second']);
});

test('service-wire relocation single-flights concurrent commands and rejects conflicting bytes before mutation', async () => {
  const socket = new FakeStreamSocket();
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session', 'public-session')
  );
  await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-service-single-flight',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const seal = serviceSessionRelocationSeal('actor-service-single-flight');
  const firstSeal =
    hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const identicalSeal =
    hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const conflictingSeal =
    hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal({
      ...seal,
      actor: { ...seal.actor, authorityOwnerGeneration: seal.actor.authorityOwnerGeneration + 1n }
    });
  await assert.rejects(
    conflictingSeal,
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );
  assert.deepEqual(await identicalSeal, await firstSeal);

  const commit = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'target',
    targetAuthorityOwnerGeneration: 12n
  });
  const applying =
    hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit);
  await assert.rejects(
    hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute({
      relocation: seal.relocation,
      coordinator: seal.coordinator,
      senderRole: 'source',
      actor: seal.actor.actor,
      session: seal.session,
      route: { action: 'abort', currentAuthorityOwnerGeneration: 11n }
    }),
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );
  await applying;
  assert.equal(
    String((await host.streamBindingRuntime.find('actor-service-single-flight')).ref.nodeRid),
    'target'
  );
});

test('failed one-way command 44 route publication keeps prior relay admission complete', async () => {
  const socket = new FakeStreamSocket();
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session', 'public-session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-service-rebind-failure',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const seal = serviceSessionRelocationSeal('actor-service-rebind-failure');
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const commit = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'target',
    targetAuthorityOwnerGeneration: 12n
  });
  context.enterDispatch(serviceRelayDispatchHeader('HeldAcrossFailedRebind'));
  try {
    const relaying = actor.relay(serviceRelayMessage('{"held":true}'));
    await relaying;
    await new Promise((resolve) => setImmediate(resolve));
    const updateRef = actor.updateRef;
    actor.updateRef = () => {
      throw new Error('injected route publication failure');
    };
    await assert.rejects(
      hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit),
      /injected route publication failure/
    );
    assert.equal(await host.streamBindingRuntime.find(actor.actorId), undefined);
    assert.equal(
      await host.streamBindingRuntime.validateActorRouteSeal(
        actor.actorId,
        serviceSessionSealKey(seal)
      ),
      false
    );
    assert.equal(socket.boundActorSends.length, 0);

    actor.updateRef = updateRef;
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(commit);
    assert.equal(await host.streamBindingRuntime.find(actor.actorId), undefined);
    assert.equal(socket.boundActors.length, 1, 'a terminal duplicate cannot retry the native bind');
    assert.equal(socket.boundActorSends.length, 0);
  } finally {
    context.exitDispatch();
  }
});

test('command 44 without command 42 is a one-way no-op and preserves the active route', async () => {
  const socket = new FakeStreamSocket();
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session', 'public-session')
  );
  await context.actors.bind({
    nodeRid: 'source',
    actorId: 'actor-service-no-seal',
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  });
  const seal = serviceSessionRelocationSeal('actor-service-no-seal');
  const route = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'target',
    targetAuthorityOwnerGeneration: 12n
  });
  const result =
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(route);
  assert.equal(result, undefined);
  assert.equal(
    String((await host.streamBindingRuntime.find('actor-service-no-seal')).ref.nodeRid),
    'source'
  );
  assert.equal(socket.boundActors.length, 1);
  assert.equal(
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(route),
    undefined
  );
});

test('command 42 exact fences reject stale bindings and command 44 exact retry is idempotent', async () => {
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    recordingStream('session-fence', 'session-a')
  );
  await context.actors.bind({
    nodeRid: 'actor-source',
    actorId: 'actor-fence',
    generation: 7n,
    ownershipGeneration: 10n,
    ownerLeaseGeneration: 20n,
    bindingGeneration: 17n,
    acceptedHighWater: 29n
  });
  const seal = serviceSessionRelocationSeal('actor-fence', {
    actorGeneration: 7n,
    sourceNodeRid: 'actor-source',
    authorityOwnerGeneration: 10n,
    ownerLeaseGeneration: 20n,
    sessionRid: 'session-a',
    bindingGeneration: 17n
  });
  for (const stale of [
    {
      ...seal,
      actor: {
        ...seal.actor,
        ownerLeaseGeneration: 19n
      }
    },
    {
      ...seal,
      actor: {
        ...seal.actor,
        actor: { ...seal.actor.actor, generation: 8n }
      }
    },
    { ...seal, session: { ...seal.session, bindingGeneration: 18n } },
    { ...seal, session: { ...seal.session, sessionRid: 'session-b' } }
  ]) {
    await assert.rejects(
      hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(stale),
      (error) => error instanceof framework.ZLinkRemoteBoundSessionFenceError
    );
    assert.equal(
      String((await host.streamBindingRuntime.find('actor-fence')).ref.nodeRid),
      'actor-source'
    );
  }

  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const route = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'actor-target',
    targetAuthorityOwnerGeneration: 11n
  });
  assert.equal(
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(route),
    undefined
  );
  assert.equal(
    await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(route),
    undefined
  );
  assert.equal(
    String((await host.streamBindingRuntime.find('actor-fence')).ref.nodeRid),
    'actor-target'
  );
  await assert.rejects(
    hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute({
      ...route,
      route: { ...route.route, targetNodeGeneration: 5n }
    }),
    (error) => error instanceof ServiceWireProtocolError && /different bytes/.test(error.message)
  );
  assert.equal(
    String((await host.streamBindingRuntime.find('actor-fence')).ref.nodeRid),
    'actor-target'
  );
});

test('command 44 route apply does not require an ActorRef diagnostic high-water copy', async () => {
  const { host, relay: hostRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  const context = host.streamBindingRuntime.createSessionContext(
    recordingStream('session-fence-copy', 'session-a')
  );
  await context.actors.bind({
    nodeRid: 'actor-source',
    actorId: 'actor-fence-copy',
    generation: 7n,
    ownershipGeneration: 10n,
    ownerLeaseGeneration: 20n,
    bindingGeneration: 17n
  });
  const seal = serviceSessionRelocationSeal('actor-fence-copy', {
    actorGeneration: 7n,
    sourceNodeRid: 'actor-source',
    authorityOwnerGeneration: 10n,
    ownerLeaseGeneration: 20n,
    sessionRid: 'session-a',
    bindingGeneration: 17n
  });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const route = serviceSessionRelocationRoute(seal, {
    targetNodeRid: 'actor-target',
    targetAuthorityOwnerGeneration: 11n
  });
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(route);
  await hostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(route);

  assert.equal(
    String((await host.streamBindingRuntime.find('actor-fence-copy')).ref.nodeRid),
    'actor-target'
  );
});

test('legacy routed ownership control is not handled or acknowledged', async () => {
  const packetName = '__zlink.actor.bound_session.ownership';
  const requestParts = channelEnvelope
    .encodeChannelEnvelopeParts(
      1,
      'mesh',
      packetName,
      { packetName, actorId: 'actor-command-44' },
      1000
    )
    .map(toTestMessagePart);
  let replySubmitted = false;
  const dispatcher = new framework.ZLinkSpotRoutedBoundSessionDispatch({
    channelCodecs: () => undefined
  });
  const handled = await dispatcher.dispatch({
    parts: requestParts,
    requestSeq: 44n,
    reply() {
      return {
        message() {
          return this;
        },
        submit() {
          replySubmitted = true;
        }
      };
    }
  });

  assert.equal(handled, false);
  assert.equal(replySubmitted, false);
});

test('Spot-routed bound-session push stops at a Session owner without a local binding', async () => {
  const { host, relay } = createRelayHost({
    registration: framework.createFrameworkRegistration()
  });
  host.routeTransport.submitInfrastructure = () => assert.fail('Session owner must not forward');
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-routed-hop');
      return actorStateWithBoundSession({
        boundSession: {
          routerChannelId: 'room.route',
          targetNodeRid: 'session-node',
          spotId: 'session-entry'
        }
      });
    }
  });
  const update = relay.actorPackets.updateRemoteActorPacketTarget.bind(relay.actorPackets);
  const targets = [];
  relay.actorPackets.updateRemoteActorPacketTarget = (actorId, target) => {
    targets.push(actorId);
    return update(actorId, target);
  };

  await host.createSpotManagerOptions().boundSessionRuntime.receiveRoutedBoundSession(
    'actor-routed-hop',
    boundPushFrame({ hello: 'routed' }, 'Notify', { seq: '3' })
  );

  assert.deepEqual(targets, ['actor-routed-hop']);
  assert.equal(await host.streamBindingRuntime.find('actor-routed-hop'), undefined);
});

test('runtime host actor packet target prefers stored remote room target', () => {
  const { host, relay: hostRelay , meshRuntime: hostMesh } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      routingId: 'local-node'
    }
  });
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-remote-room');
      return {
        spotId: 'room-spot',
        nativeActorRef: {
          nodeRid: 'actor-home-node',
          actorId,
          generation: 1n
        },
        remoteActorPacketTarget: {
          routerChannelId: 'room.route',
          targetNodeRid: 'room-owner-node',
          spotId: 'room-spot',
          spotKind: framework.ZLinkSpotKind.User
        }
      };
    }
  });

  const target = hostRelay.actorPackets.actorPacketTargetForState('actor-remote-room');
  assert.equal(target.routerChannelId, 'room.route');
  assert.equal(target.targetNodeRid, 'room-owner-node');
  assert.equal(String(target.spotId), 'room-spot');
  assert.equal(target.spotKind, framework.ZLinkSpotKind.User);
});

test('remote Actor packet target refresh updates Actor state after a Spot transfer', async () => {
  const actorId = 'actor-transfer-target';
  const state = new framework.ZLinkActorRuntimeState(actorId);
  const store = new ZLinkRemoteActorPacketTargetStore({
    actorManager: () => ({ getState: () => state }),
    meshRouters: {},
    nodeRidForMesh: () => 'session-node'
  });
  await store.updateFromWire(actorId, {
    routerChannelId: 'zoneworld.zones',
    targetNodeRid: 'zone-node-1',
    spotId: 'zone-nw',
    spotKind: framework.ZLinkSpotKind.User
  });
  assert.equal(String(store.targetForState(actorId).spotId), 'zone-nw');

  await store.updateFromWire(actorId, {
    routerChannelId: 'zoneworld.zones',
    targetNodeRid: 'zone-node-1',
    spotId: 'zone-sw',
    spotKind: framework.ZLinkSpotKind.User
  });

  assert.equal(String(store.targetForState(actorId).spotId), 'zone-sw');
});

test('an older Actor Spot target does not change the committed Session Actor route', async () => {
  const oldRef = {
    actorId: 'actor-target-tenure',
    generation: 1n,
    meshName: 'game.route',
    nodeRid: 'old-node',
    bindingGeneration: 3n,
    ownerNodeGeneration: 2n,
    ownershipGeneration: 5n,
    ownerLeaseGeneration: 7n
  };
  const state = new framework.ZLinkActorRuntimeState(oldRef.actorId);
  const stream = recordingBoundActorStream(oldRef, 'session', 'session-node');
  const { host, relay, meshRuntime } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({ routeChannels: ['game.route'] })
  });
  host.setActorManager({ getState: () => state });
  const submissions = [];
  meshRuntime.meshNode = (meshName) => ({
    status: () => ({ routingId: 'session-node' }),
    async sendToActor(target, parts, options) {
      submissions.push({ meshName, target, parts, options });
      return SubmitResult.Ok;
    }
  });

  const context = host.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind(oldRef);
  await host.streamBindingRuntime.commitActorRoute({
    ...oldRef,
    nodeRid: 'new-node',
    ownerNodeGeneration: 3n,
    ownershipGeneration: 6n,
    ownerLeaseGeneration: 8n
  });
  await relay.actorPackets.updateRemoteActorPacketTarget(oldRef.actorId, {
    routerChannelId: 'game.route',
    targetNodeRid: 'old-node',
    spotId: 'old-room',
    spotKind: framework.ZLinkSpotKind.User
  });
  context.enterDispatch(serviceRelayDispatchHeader('AfterActorRouteCommit'));
  try {
    await actor.relay(serviceRelayMessage('{"current":true}'));
  } finally {
    context.exitDispatch();
  }

  assert.equal(submissions.length, 1);
  const [{ meshName, target, parts, options }] = submissions;
  assert.equal(meshName, 'game.route');
  assert.deepEqual(target, { actorId: oldRef.actorId, nodeRid: 'new-node', generation: 1n });
  assert.deepEqual(options.routeFence, {
    actor: target,
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 6n,
    ownerLeaseGeneration: 8n
  });
  assert.deepEqual(options.boundSession, { sessionRid: 'session', bindingGeneration: 3n });
  assert.equal(streamProtocol.decodeStreamHeader(parts[0]).name, 'AfterActorRouteCommit');
  assert.deepEqual(JSON.parse(parts[1]), { current: true });
});

test('remote actor packet target wire preserves the complete Ready authority fence', async () => {
  const actorId = 'actor-ready-fence';
  const state = new framework.ZLinkActorRuntimeState(actorId);
  const target = {
    routerChannelId: 'game.route',
    targetNodeRid: 'game-owner-node',
    spotId: 'game-spot',
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 7n,
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    targetOwnerId: 'owner-17',
    ownerLeaseGeneration: 19n,
    authorityStoreVersion: 'version-23'
  };
  const store = new ZLinkRemoteActorPacketTargetStore({
    actorManager: () => ({ getState: () => state }),
    meshRouters: {},
    nodeRidForMesh: () => 'session-node'
  });

  await store.updateFromWire(actorId, actorPacketWire.encodeRemoteActorPacketTarget(target));

  assert.deepEqual(store.targetForState(actorId), target);
});

test('actor packet target keeps a Ready snapshot across equivalent routing-id instances', () => {
  const target = {
    routerChannelId: 'game.route',
    targetNodeRid: zlink.RoutingId.from('game-owner-node'),
    spotId: zlink.RoutingId.from('game-spot'),
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 7n,
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    targetOwnerId: 'owner-17',
    ownerLeaseGeneration: 19n,
    authorityStoreVersion: 'version-23'
  };
  const store = new ZLinkRemoteActorPacketTargetStore({
    actorManager: () => ({
      getState(actorId) {
        assert.equal(actorId, 'actor-ready-fence');
        return {
          spotId: zlink.RoutingId.from('game-spot'),
          remoteActorPacketTarget: target
        };
      }
    }),
    streamBindingRuntime: () => ({ find: () => undefined }),
    meshRouters: {},
    nodeRidForMesh: () => 'session-node'
  });

  assert.strictEqual(store.targetForState('actor-ready-fence'), target);
});

test('actor packet target does not fabricate a Ready hint from native membership', () => {
  const store = new ZLinkRemoteActorPacketTargetStore({
    actorManager: () => ({
      getState() {
        return {
          nativeActorRef: {
            nodeRid: zlink.RoutingId.from('actor-node'),
            actorId: 'actor-no-ready',
            generation: 9n
          },
          spotId: 'user-spot',
          spotGeneration: 7n
        };
      }
    }),
    streamBindingRuntime: () => ({ find: () => undefined }),
    meshRouters: {
      defaultSpotRouterChannelId() {
        return 'game.route';
      },
      defaultRouterChannelId() {
        return 'game';
      }
    },
    nodeRidForMesh: () => zlink.RoutingId.from('actor-node')
  });
  assert.equal(store.targetForState('actor-no-ready'), undefined);
});

test('remote actor packet route failure is submitted once and stays Unavailable', async () => {
  const actorId = 'actor-incomplete-ready-fence';
  const routeFailure = framework.createInternalFrameworkException(
    framework.ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable,
    "Spot 'spot-incomplete-ready-fence' has no complete Ready authority fence."
  );
  let submitCalls = 0;
  const relay = new ZLinkActorPacketRelay({
    streamBindingRuntime: () => ({
      async captureBoundSessionResponseTarget() {
        return undefined;
      },
      async sessionRouteFence() {
        return undefined;
      },
      async find() {
        return undefined;
      }
    }),
    meshRouters: {},
    actorManager: () => ({
      getState() {
        return {
          remoteActorPacketTarget: {
            routerChannelId: 'actor.route',
            targetNodeRid: 'actor-node',
            spotId: 'spot-incomplete-ready-fence',
            spotKind: framework.ZLinkSpotKind.User
          }
        };
      }
    }),
    spotManager: () => undefined,
    spotNodeRuntime: () => ({
      meshNode: () => ({
        status: () => ({ routingId: 'session-owner' }),
        async sendToActor(target) {
          assert.equal(target.nodeRid, 'actor-node');
          submitCalls += 1;
          if (submitCalls === 1) throw routeFailure;
          return SubmitResult.Ok;
        }
      })
    }),
    detachedTaskRunner: { runDetached() {} },
    errorSink: () => ({ reportRuntimeTaskException() {} })
  });
  const actor = {
    actorId,
    ref: { nodeRid: 'actor-node', actorId, objectGeneration: 1n, meshName: 'actor.route' }
  };
  const payload = zlink.Message.from(Buffer.from('{"value":"ping"}'));

  try {
    const terminal = await relay
      .relayActorPacket(
        actor,
        {
          kind: streamProtocol.ZLinkStreamMessageKind.Send,
          codec: streamProtocol.ZLinkStreamCodec.Json,
          flags: streamProtocol.ZLinkStreamHeaderFlags.None,
          name: 'ActorPacket',
          metadata: new Map()
        },
        payload,
        actorRelayBinding(actor.ref, 'session-rid', 'session-owner', 1n)
      )
      .then(
        (value) => ({ value }),
        (error) => ({ error })
      );

    assert.equal(submitCalls, 1);
    assert.strictEqual(terminal.error, routeFailure);
    assert.equal(terminal.error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
    assert.equal(
      framework.internalFrameworkErrorKind(terminal.error),
      framework.ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable
    );
  } finally {
    payload.close();
  }
});

//  Spec 12 — a direct payload to an existing Ready Spot uses the Location
//  Store's CURRENT owner route. A cached packet target that still points at
//  the previous Entry membership must not be combined with the new room
//  spot id: that fabricated route has no complete Ready authority fence and
//  the next request fails the fence check instead of re-resolving.
test('runtime host joined Spot route invalidates a stale entry target instead of fabricating a room route', () => {
  const { host, relay: hostRelay , meshRuntime: hostMesh } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      routingId: 'session-node'
    }
  });
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-remote-room');
      return {
        spotId: 'room-spot',
        nativeActorRef: {
          nodeRid: 'relay-node',
          actorId,
          generation: 1n
        },
        remoteActorPacketTarget: {
          routerChannelId: 'room.route',
          targetNodeRid: 'room-owner-node',
          spotId: 'relay-entry',
          spotKind: framework.ZLinkSpotKind.Entry
        }
      };
    }
  });

  const target = hostRelay.actorPackets.actorPacketTargetForState('actor-remote-room');
  assert.equal(target, undefined);
});

test('runtime host actor packet target requires a Ready spot mesh snapshot when route mesh also exists', () => {
  const { host, relay: hostRelay , meshRuntime: hostMesh } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'spot.control' }],
      spotNodes: {
        'spot.service': {
          router: { bind: 'tcp://127.0.0.1:1', routingId: 'session-node' }
        }
      }
    })
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      routingId: 'session-node'
    }
  });
  const state = {
    spotId: 'room-spot',
    nativeActorRef: { nodeRid: 'play-node', actorId: 'actor-remote-room', generation: 1n }
  };
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-remote-room');
      return state;
    }
  });

  assert.equal(
    hostRelay.actorPackets.actorPacketTargetForState('actor-remote-room'),
    undefined
  );
  state.remoteActorPacketTarget = {
    routerChannelId: 'spot.service',
    targetNodeRid: 'play-node',
    spotId: 'room-spot',
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 3n,
    targetNodeGeneration: 5n,
    authorityOwnerGeneration: 7n,
    targetOwnerId: 'spot-owner',
    ownerLeaseGeneration: 11n,
    authorityStoreVersion: 'spot-ready'
  };
  const target = hostRelay.actorPackets.actorPacketTargetForState('actor-remote-room');
  assert.strictEqual(target, state.remoteActorPacketTarget);
  assert.equal(target.routerChannelId, 'spot.service');
  assert.equal(String(target.targetNodeRid), 'play-node');
  assert.equal(String(target.spotId), 'room-spot');
  assert.equal(target.spotKind, framework.ZLinkSpotKind.User);
});

test('Actor binding install does not overwrite the actor packet route target', () => {
  const state = new framework.ZLinkActorRuntimeState('actor-remote-room');
  const actorPacketTarget = {
    routerChannelId: 'room.route',
    targetNodeRid: 'room-owner-node',
    spotId: 'room-spot',
    spotKind: framework.ZLinkSpotKind.User
  };
  state.setRemoteActorPacketTarget(actorPacketTarget);

  assert.equal(
    state.installBoundSessionBinding({
      routerChannelId: 'room.route',
      targetNodeRid: 'session-node',
      spotId: 'session-entry',
      sessionNodeRid: 'session-node',
      sessionRid: 'session-rid',
      sessionOwnerNodeGeneration: 1n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 1n,
      bindingGeneration: 3n
    }),
    true
  );

  assert.equal(String(state.boundSession.targetNodeRid), 'session-node');
  assert.deepEqual(state.remoteActorPacketTarget, actorPacketTarget);
});
test('actor state keeps opaque session binding coordinates across a repeated install', () => {
  const state = new framework.ZLinkActorRuntimeState('actor-session-coordinates');
  const binding = {
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-entry',
    sessionNodeRid: zlink.RoutingId.from('session-node'),
    sessionRid: zlink.RoutingId.fromHex('00000001'),
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 2n
  };
  assert.equal(state.installBoundSessionBinding(binding), true);
  assert.equal(state.installBoundSessionBinding(binding), true);

  assert.equal(String(state.boundSession.sessionNodeRid), 'session-node');
  assert.equal(state.boundSession.sessionRid.toHex(), '00000001');
});
// Session–Actor binding §8.1: the relocation operation owns its seal; the Actor keeps one binding.
test('Actor binding stores the binding identity without a relocation fence', () => {
  const state = new framework.ZLinkActorRuntimeState('actor-session-fence-owner');
  assert.equal(
    state.installBoundSessionBinding({
      routerChannelId: 'room.route',
      targetNodeRid: zlink.RoutingId.from('session-node'),
      spotId: zlink.RoutingId.from('session-entry'),
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000001'),
      sessionOwnerNodeGeneration: 1n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 1n,
      bindingGeneration: 7n,
      previousAuthorityOwnerGeneration: 11n,
      previousOwnerLeaseGeneration: 13n,
      relocationSealId: 'seal-17',
      serviceWireRelocation: {
        relocation: { high: 21n, low: 22n },
        coordinator: {
          ownerId: 'owner-a',
          leaseGeneration: 23n,
          nodeRid: 'actor-node',
          nodeGeneration: 24n,
          expectedAuthorityStoreVersion: '25'
        },
        session: {
          sessionOwnerNodeRid: 'session-node',
          sessionOwnerNodeGeneration: 26n,
          sessionOwnerId: 'session-owner',
          sessionOwnerLeaseGeneration: 27n,
          sessionRid: '00000001',
          bindingGeneration: 7n
        }
      }
    }),
    true
  );

  assert.equal(state.boundSession.bindingGeneration, 7n);
  assert.equal(state.boundSession.sessionRid.toHex(), '00000001');
  assert.equal(state.boundSession.relocationSealId, undefined);
  assert.equal(state.boundSession.serviceWireRelocation, undefined);
  assert.equal(state.boundSession.previousAuthorityOwnerGeneration, undefined);
});
test('authority-confirmed successor binding replaces the one Actor binding with its own generation', () => {
  const state = new framework.ZLinkActorRuntimeState('actor-session-successor-install');
  const {
    ServiceStatefulRegistry,
    ServiceStaleGenerationError
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-registry');
  const registry = new ServiceStatefulRegistry('actor-node', 1n);
  const actor = registry.createActor('actor-session-successor-install');
  const install = (binding) => {
    try {
      registry.installSessionBinding({
        actor: actor.ref,
        sessionRid: binding.sessionRid.toHex(),
        sessionOwnerNodeRid: binding.sessionNodeRid.toHex(),
        sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
        sessionOwnerId: binding.sessionOwnerId,
        sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
        bindingGeneration: binding.bindingGeneration,
        membershipEpoch: actor.membershipEpoch
      });
    } catch (error) {
      assert.ok(error instanceof ServiceStaleGenerationError);
      return false;
    }
    return state.installBoundSessionBinding(binding);
  };
  const predecessor = {
    routerChannelId: 'room.route',
    targetNodeRid: zlink.RoutingId.from('session-node'),
    spotId: zlink.RoutingId.from('session-entry'),
    sessionNodeRid: zlink.RoutingId.from('session-node'),
    sessionRid: zlink.RoutingId.fromHex('00000001'),
    sessionOwnerNodeGeneration: 3n,
    sessionOwnerId: 'session-node',
    sessionOwnerLeaseGeneration: 3n,
    bindingGeneration: 100n,
    relocationSealId: 'seal-predecessor'
  };
  assert.equal(install(predecessor), true);
  assert.equal(state.boundSession.relocationSealId, undefined);

  assert.equal(
    install({
      routerChannelId: 'room.route',
      targetNodeRid: zlink.RoutingId.from('session-node'),
      spotId: zlink.RoutingId.from('session-entry'),
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000001'),
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: 4n,
      bindingGeneration: 1n
    }),
    true
  );

  assert.equal(state.boundSessionBindingGeneration, 1n);
  assert.equal(state.boundSession.bindingGeneration, 1n);
  assert.equal(state.boundSession.sessionRid.toHex(), '00000001');
  assert.equal(state.boundSession.sessionOwnerNodeGeneration, 4n);
  assert.equal(state.boundSession.relocationSealId, undefined);

  assert.equal(
    install({
      routerChannelId: 'room.route',
      targetNodeRid: zlink.RoutingId.from('session-node'),
      spotId: zlink.RoutingId.from('session-entry'),
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000001'),
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: 4n,
      bindingGeneration: 2n
    }),
    true
  );
  // A newer generation of the same Session replaces the binding.
  assert.equal(state.boundSessionBindingGeneration, 2n);
  assert.equal(state.boundSession.bindingGeneration, 2n);

  assert.equal(
    install({
      routerChannelId: 'room.route',
      targetNodeRid: zlink.RoutingId.from('session-node'),
      spotId: zlink.RoutingId.from('session-entry'),
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000002'),
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: 4n,
      bindingGeneration: 3n
    }),
    true
  );
  assert.equal(state.boundSessionBindingGeneration, 3n);
  assert.equal(state.boundSession.sessionRid.toHex(), '00000002');
  assert.equal(
    install({
      routerChannelId: 'room.route',
      targetNodeRid: zlink.RoutingId.from('session-node'),
      spotId: zlink.RoutingId.from('session-entry'),
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000001'),
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: 4n,
      bindingGeneration: 1n
    }),
    false
  );
  assert.equal(state.boundSessionBindingGeneration, 3n);
  assert.equal(state.boundSession.sessionRid.toHex(), '00000002');

  assert.equal(
    state.retireBoundSessionBinding({
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000001'),
      sessionOwnerNodeGeneration: 3n,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: 3n,
      bindingGeneration: 100n
    }),
    false
  );
  assert.equal(state.boundSession.bindingGeneration, 3n);
  assert.equal(
    state.retireBoundSessionBinding({
      sessionNodeRid: zlink.RoutingId.from('session-node'),
      sessionRid: zlink.RoutingId.fromHex('00000002'),
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: 4n,
      bindingGeneration: 3n
    }),
    true
  );
  assert.equal(state.boundSessionBindingGeneration, 0n);
  assert.equal(state.boundSession, undefined);
});

test('Actor binding owner turn uses the three-value Actor fence independently of local cleanup ownership', async (t) => {
  const meshName = 'binding-owner-turn';
  const actor = { nodeRid: 'actor-node', actorId: 'actor-owner-turn', generation: 7n };
  const state = new framework.ZLinkActorRuntimeState(actor.actorId);
  state.rememberMeshName(meshName);
  state.setNativeActorRef(actor);
  state.setLocationGeneration(9n);
  assert.equal(state.ownsLocation, false);
  let localRetireCalls = 0;
  const { host, meshRuntime, relay } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  const bindingExecutor = new ZLinkActorSerialExecutor(actor.actorId, undefined);
  t.after(() => bindingExecutor.close());
  host.setSpotManager(new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    executeEntryActor: (_meshName, _actorId, operation) => bindingExecutor.execute(operation)
  }));
  host.setActorManager({ getState: () => state });
  host.locationOwner.runtime = {
    currentOwnerToken: { ownerId: 'actor-owner', leaseGeneration: 10n }
  };
  Object.assign(meshRuntime, {
    meshNode: () => ({
      status: () => ({ routingId: actor.nodeRid, lifecycleGeneration: 5n }),
      peers: () => {
        throw new Error('bind approval must not re-read the peer projection');
      }
    })
  });
  relay.boundSessions.resolveRemoteBoundSessionTarget = () => ({
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-entry'
  });
  host.streamBindingRuntime = {
    async retireRemoteBinding() {
      localRetireCalls += 1;
      return true;
    }
  };

  const successes = [];
  const failures = [];
  const bindingRecord = (
    transition,
    ownerGeneration,
    bindingGeneration,
    objectGeneration = actor.generation,
    ownerLeaseGeneration = 10n,
    actorNodeGeneration = 5n,
    authorityOwnerGeneration = 9n
  ) => ({
    kind: framework.ReceiveKind.ActorBinding,
    kindData: {
      kind: 'actorBinding',
      transition,
      actor: { ...actor, generation: objectGeneration },
      actorNodeGeneration,
      authorityOwnerGeneration,
      ownerLeaseGeneration,
      bindingGeneration,
      sessionNodeRid: 'session-node',
      sessionRid: 'session-rid',
      sessionOwnerNodeGeneration: ownerGeneration,
      sessionOwnerId: 'session-node',
      sessionOwnerLeaseGeneration: ownerGeneration
    },
    parts: [],
    reply() {
      successes.push([transition, ownerGeneration, bindingGeneration]);
      return SubmitResult.Ok;
    },
    replyFailure(terminalResult, failureCode) {
      failures.push([terminalResult, failureCode]);
      return SubmitResult.Ok;
    }
  });

  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    // OwnerLeaseGeneration is preserved on the envelope, but is not a bind
    // approval fence. The Actor owner's current lease is deliberately 10.
    bindingRecord('active', 3n, 100n, actor.generation, 17n)
  );
  assert.equal(state.boundSessionBindingGeneration, 100n);
  assert.equal(state.boundSession.sessionOwnerNodeGeneration, 3n);
  assert.equal(
    host.locationOwner.currentRuntime.currentOwnerToken.leaseGeneration,
    10n
  );
  assert.deepEqual(failures, []);

  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('tombstone', 3n, 100n)
  );
  assert.equal(state.boundSessionBindingGeneration, 0n);
  assert.equal(state.boundSession, undefined);

  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('active', 4n, 1n)
  );
  assert.equal(state.boundSessionBindingGeneration, 1n);
  assert.equal(state.boundSession.sessionOwnerNodeGeneration, 4n);

  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('tombstone', 3n, 100n)
  );
  assert.equal(state.boundSessionBindingGeneration, 1n);
  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('tombstone', 4n, 1n)
  );
  assert.equal(state.boundSessionBindingGeneration, 0n);
  assert.equal(state.boundSession, undefined);
  assert.equal(localRetireCalls, 0);

  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('active', 4n, 2n, 8n)
  );
  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('active', 4n, 2n, actor.generation, 10n, 6n)
  );
  await host.dispatchMeshRecord(
    () => 'remote',
    meshName,
    { ownerKind: framework.ReadyOwnerKind.Actor },
    bindingRecord('active', 4n, 2n, actor.generation, 10n, 5n, 10n)
  );
  assert.deepEqual(failures[0], [RequestResult.InvalidState, 0]);
  assert.equal(failures.length, 3);
  assert.equal(successes.length, 5);
});

test('bound-session replacement accepts an authenticated notice despite a stale Actor route projection', async () => {
  let serviceIngress;
  const serviceRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        observePeerRoute: () => ({ generation: 1n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved() {
          return () => {};
        },
        setServiceIngress(handler) {
          serviceIngress = handler;
        }
      },
      'session-owner',
      7n
    )
  );
  const actor = serviceRuntime.restoreActorAuthority(
    'actor-replaced-projection',
    'actor',
    5n,
    11n,
    'session-owner',
    7n,
    1n
  );
  let replacements = 0;
  const result = await serviceRuntime.bindSession(
    'session-rid',
    actor.ref,
    1000,
    () => true,
    () => {
      replacements += 1;
    }
  ).promise;
  assert.equal(result.terminalResult, RequestResult.Ok);
  const binding = serviceRuntime.sessionBindings('session-rid')[0];
  serviceRuntime.rememberActorRoute({
    actor: actor.ref,
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerLeaseGeneration: 7n
  });
  const notice = (retiredBindingGeneration = binding.bindingGeneration) =>
    serviceStatefulWire.encodeBoundSessionReplacedHeader(
      {
        actor: actor.ref,
        targetNodeGeneration: 7n,
        authorityOwnerGeneration: 12n,
        ownerLeaseGeneration: 8n
      },
      {
        sessionOwnerNodeRid: 'session-owner',
        sessionOwnerNodeGeneration: 7n,
        sessionOwnerId: binding.sessionOwnerId,
        sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
        sessionRid: 'session-rid',
        retiredBindingGeneration
      }
    );

  assert.equal(
    await serviceIngress({
      ...decodeRouteMeshIngress([notice()], false),
      sourceRoutingId: 'session-owner',
      sourceNodeGeneration: 8n,
      parts: [notice()]
    }),
    'infrastructure'
  );
  assert.equal(
    await serviceIngress({
      ...decodeRouteMeshIngress([notice(binding.bindingGeneration + 1n)], false),
      sourceRoutingId: 'session-owner',
      sourceNodeGeneration: 7n,
      parts: [notice(binding.bindingGeneration + 1n)]
    }),
    'infrastructure'
  );
  assert.equal(replacements, 0);

  assert.equal(
    await serviceIngress({
      ...decodeRouteMeshIngress([notice()], false),
      sourceRoutingId: 'session-owner',
      sourceNodeGeneration: 7n,
      parts: [notice()]
    }),
    'infrastructure'
  );
  assert.equal(replacements, 1);
  serviceRuntime.close();
});

test('target Actor reentry clears the binding so the arriving relocation installs its own', () => {
  const state = new framework.ZLinkActorRuntimeState('actor-session-reentry');
  state.setRemoteActorPacketTarget({
    routerChannelId: 'room.route',
    targetNodeRid: 'actor-target',
    spotId: 'room'
  });
  state.installBoundSessionBinding({
    routerChannelId: 'room.route',
    targetNodeRid: 'session-node',
    spotId: 'session-entry',
    sessionNodeRid: 'session-node',
    sessionRid: 'session',
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 8n
  });

  state.prepareForRemoteReentry();

  assert.equal(state.remoteActorPacketTarget, undefined);
  assert.equal(state.boundSession, undefined);
  assert.equal(state.boundSessionBindingGeneration, 0n);
});
test('runtime host actor packet target lets local joined actors use native gateway', () => {
  const { host, relay: hostRelay , meshRuntime: hostMesh } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      routingId: 'local-node'
    }
  });
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-local-room');
      return {
        spotId: 'room-spot',
        nativeActorRef: {
          nodeRid: 'local-node',
          actorId,
          generation: 1n
        }
      };
    }
  });

  assert.equal(
    hostRelay.actorPackets.actorPacketTargetForState('actor-local-room'),
    undefined
  );
});

test('runtime host same-node Actor Join uses local admission and membership commit', async () => {
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  const actorRid = zlink.RoutingId.from('local-node');
  const roomRid = zlink.RoutingId.from('room-1');
  const actorRef = { nodeRid: actorRid, actorId: 'actor-local-room', generation: 4n };
  let location = { actor: actorRef, spotId: actorRid, spotGeneration: 1n, membershipEpoch: 2n };
  const events = [];
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: actorRid, lifecycleGeneration: 1n }),
      actorLookup: () => location,
      restoreActorAuthority(
        _id,
        type,
        generation,
        _owner,
        spotId,
        spotGeneration,
        membershipEpoch
      ) {
        assert.equal(type, 'player');
        assert.equal(generation, 4n);
        events.push('membership');
        location = { actor: actorRef, spotId, spotGeneration, membershipEpoch };
        return actorRef;
      }
    }
  });
  host.setSpotManager({
    async admitActorJoin(spotId, actor, request, commit, _signal, sourceLeave, contentType) {
      assert.equal(spotId.toHex(), roomRid.toHex());
      assert.equal(actor.context.actorId, 'actor-local-room');
      assert.equal(request.getString(), 'hello');
      assert.equal(contentType, 'application/json');
      events.push('admission');
      await commit({});
      events.push('joined');
      await sourceLeave();
      return { accepted: true, reply: zlink.Message.from('joined') };
    }
  });
  host.createLocationSpotRouteResolver = () => ({
    async resolve(spotId) {
      assert.equal(spotId, 'room-1');
      return {
        routerChannelId: 'game.route',
        targetNodeRid: actorRid,
        spotId: roomRid,
        spotKind: framework.ZLinkSpotKind.User,
        targetSpotGeneration: 9n
      };
    }
  });
  host.streamBindingRuntime.commitActorRoute = async () => {
    assert.fail('Same-node Join must preserve the existing binding route.');
  };
  const actor = { context: { actorId: 'actor-local-room', meshName: 'game' } };
  const state = new framework.ZLinkActorRuntimeState(actor.context.actorId);
  state.getOrStartCreation('player', false, async () => ({ status: 'created', actor }));
  state.bindActor(actor, actor.context);
  state.setNativeActorRef(actorRef);
  const request = zlink.Message.from('hello');
  const result = await host
    .createActorManagerOptions()
    .joinCoordinator.joinSpot(actor, state, 'room-1', request, undefined, undefined);
  assert.deepEqual(events, ['admission', 'membership', 'joined']);
  assert.equal(state.spotId.toHex(), roomRid.toHex());
  assert.equal(location.membershipEpoch, 3n);
  assert.equal(result.actor.nodeRid.toHex(), actorRid.toHex());
  assert.equal(result.actor.actorId, 'actor-local-room');
  assert.equal(result.actor.objectGeneration, 4n);
  assert.equal(result.reply.getString(), 'joined');
  request.close();
  result.reply.close();
});

test('session actor relay sends header and payload through managed stream SessionRelay route', async () => {
  const socket = new FakeStreamSocket();
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-a',
    generation: 1n
  });

  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"x":1}'))
      )
    );
  } finally {
    context.exitDispatch();
  }

  assert.equal(socket.boundActorSends.length, 1);
  assert.equal(socket.boundActorSends[0].sessionRid, 'backend-rid');
  assert.equal(socket.boundActorSends[0].actorId, 'actor-a');
  assert.equal(socket.boundActorSends[0].parts.length, 2);
  const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(
    socket.boundActorSends[0].parts[0].bytes
  );
  assert.equal(header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(header.name, 'Move');
  assert.equal(new TextDecoder().decode(socket.boundActorSends[0].parts[1].bytes), '{"x":1}');
});

test('session actor relay waits for an in-progress ownership refresh', async () => {
  const socket = new FakeStreamSocket();
  let bindCount = 0;
  let releaseRefresh;
  const refreshCanFinish = new Promise((resolve) => {
    releaseRefresh = resolve;
  });
  let refreshStarted;
  const refreshDidStart = new Promise((resolve) => {
    refreshStarted = resolve;
  });
  socket.bindActor = async function bindActor(sessionRid, actor, timeoutMs) {
    bindCount += 1;
    if (bindCount === 2) {
      refreshStarted();
      await refreshCanFinish;
    }
    this.boundActors.push({ sessionRid, actor, timeoutMs });
  };
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-a',
    generation: 1n
  });
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    const refreshing = runtime.refreshActor({
      nodeRid: 'node-b',
      actorId: 'actor-a',
      generation: 1n
    });
    await refreshDidStart;
    const sendsBeforeRelay = socket.boundActorSends.length;
    const relaying = actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"x":2}'))
      )
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(socket.boundActorSends.length, sendsBeforeRelay);

    releaseRefresh();
    await Promise.all([refreshing, relaying]);
    assert.equal(actor.ref.nodeRid, 'node-b');
    assert.equal(socket.boundActorSends.length, sendsBeforeRelay + 1);
    const relayed = socket.boundActorSends.at(-1);
    assert.equal(relayed.actorId, 'actor-a');
    assert.equal(new TextDecoder().decode(relayed.parts[1].bytes), '{"x":2}');
  } finally {
    context.exitDispatch();
  }
});

test('bound-session response keeps its stream route during an ownership refresh', async () => {
  const socket = new FakeStreamSocket();
  const written = [];
  let unbindCount = 0;
  socket.send = () => {
    throw new Error('bound-session response must use the async stream terminal');
  };
  socket.submit = async (_sessionRid, message) => {
    written.push(bytesOf(message));
  };
  socket.unbindActor = async () => {
    unbindCount += 1;
  };
  let bindCount = 0;
  let releaseRefresh;
  const refreshCanFinish = new Promise((resolve) => {
    releaseRefresh = resolve;
  });
  let refreshStarted;
  const refreshDidStart = new Promise((resolve) => {
    refreshStarted = resolve;
  });
  socket.bindActor = async function bindActor(sessionRid, actor, timeoutMs) {
    bindCount += 1;
    if (bindCount === 2) {
      refreshStarted();
      await refreshCanFinish;
    }
    this.boundActors.push({ sessionRid, actor, timeoutMs });
  };
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'backend-rid', 'public-session')
  );
  await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-a',
    generation: 1n
  });

  const refreshing = runtime.refreshActor({
    nodeRid: 'node-b',
    actorId: 'actor-a',
    generation: 1n
  });
  await refreshDidStart;

  assert.equal(
    await runtime.sendLocalBoundSessionResponse(
      'actor-a',
      'Match',
      7n,
      { accepted: true },
      new Map(),
      false
    ),
    true
  );
  assert.equal(written.length, 3);
  const bound = decodeServerFrame(written[0]);
  assert.equal(bound.header.name, '$zlink.actor.bound');
  assert.deepEqual([...bound.payload.slice(0, 4)], [1, 0, 1, 7]);
  assert.equal(decodeServerFrame(written[1]).header.name, '$zlink.actor.generation');
  const frame = decodeServerFrame(written[2]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.requestSeq, 7n);
  assert.equal(frame.header.actorSlot, 1);

  releaseRefresh();
  await refreshing;
  assert.equal((await context.actors.find('actor-a')).ref.nodeRid, 'node-b');
  assert.equal(unbindCount, 0);
});

test('local bound-session delivery and captured replies wait for the async stream terminal', async () => {
  const written = [];
  const submitReleases = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-async-bound', 'rid-async-bound'),
    writeRaw() {
      throw new Error('Framework bound-session delivery used the synchronous terminal.');
    },
    async submitRaw(message) {
      written.push(bytesOf(message));
      await new Promise((resolve) => submitReleases.push(resolve));
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-async-bound',
    generation: 1n
  });

  let sendSettled = false;
  const sending = runtime
    .sendLocalBoundSession(actor.actorId, { x: 45, y: 25 }, 'ZoneStateNotify', new Map())
    .then((result) => {
      sendSettled = true;
      return result;
    });
  await waitForCondition(() => submitReleases.length === 1, 'bound-session async send terminal');
  assert.equal(sendSettled, false);
  submitReleases.shift()();
  assert.equal(await sending, true);

  const responseTarget = await runtime.captureBoundSessionResponseTarget(actor);
  assert.ok(responseTarget);
  let responseSettled = false;
  const responding = responseTarget
    .sendResponse('MoveRequest', 41n, { accepted: true }, new Map())
    .then((result) => {
      responseSettled = true;
      return result;
    });
  await waitForCondition(() => submitReleases.length === 1, 'captured reply async send terminal');
  assert.equal(responseSettled, false);
  submitReleases.shift()();
  assert.equal(await responding, true);

  assert.deepEqual(
    written.map((frame) => decodeFrame(frame).header.kind),
    [connector.ZlinkStreamMessageKind.Send, connector.ZlinkStreamMessageKind.Response]
  );
});

test('runtime host relays a bound remote ActorRequest and completes the Session stream response', async () => {
  const actorRef = {
    nodeRid: 'play-node',
    actorId: 'actor-remote',
    generation: 7n,
    meshName: 'room.route',
    bindingGeneration: 1n
  };
  const routeRequests = [];
  const stream = recordingBoundActorStream(actorRef, 'session-remote-actor', 'session-node');
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: {
        session: {
          router: { bind: 'tcp://127.0.0.1:1', routingId: 'session-node' }
        }
      }
    })
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      routingId: 'session-node'
    }
  });
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-remote');
      return {
        remoteActorPacketTarget: {
          routerChannelId: 'room.route',
          targetNodeRid: 'play-node',
          spotId: 'play-node',
          spotKind: framework.ZLinkSpotKind.Entry
        }
      };
    }
  });
  host.createActorLocationResolver = () => ({
    readActorSessionBindingRoute: async () => ({
      meshName: 'room.route',
      actorRef: { ...actorRef, objectGeneration: 7n },
      actorType: 'Player',
      ownerNodeGeneration: 1n,
      ownerId: 'owner-a',
      ownerLeaseGeneration: 1n,
      authorityOwnerGeneration: 1n,
      authorityStoreVersion: '1'
    })
  });
  recordActorRequests(hostMesh, ({ meshName, target, parts, options }) => {
    routeRequests.push({ meshName, target, parts, options });
    return { matched: true };
  });

  const context = host.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind(actorRef);
  stream.writes.splice(0);
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 2n,
    name: 'MatchBingoReq',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify({ mode: 'classic' })))
      )
    );
  } finally {
    context.exitDispatch();
  }

  assert.equal(routeRequests.length, 1);
  const [{ meshName, target, parts, options }] = routeRequests;
  assert.equal(meshName, 'room.route');
  assert.deepEqual(target, { nodeRid: 'play-node', actorId: 'actor-remote', generation: 7n });
  assert.deepEqual(options.routeFence, {
    actor: target, targetNodeGeneration: 1n, authorityOwnerGeneration: 1n, ownerLeaseGeneration: 1n
  });
  assert.deepEqual(options.boundSession, { sessionRid: 'session-remote-actor', bindingGeneration: 1n });
  assert.equal(parts.length, 2);
  const request = streamProtocol.decodeStreamHeader(parts[0]);
  assert.equal(request.kind, streamProtocol.ZLinkStreamMessageKind.Request);
  assert.equal(request.name, 'MatchBingoReq');
  assert.equal(request.requestSeq, 2n);
  assert.deepEqual(JSON.parse(parts[1]), { mode: 'classic' });
  await waitForCondition(() => stream.writes.length === 1, 'bound ActorRequest response');
  assert.equal(stream.writes.length, 1);
  const frame = decodeFrame(stream.writes[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.name, '');
  assert.equal(frame.header.requestSeq, 2n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { matched: true });
});

test('M1 bound Actor request uses its stored Session route without a per-message Location resolve', async () => {
  const actorId = 'actor-stored-session-route';
  const actorRef = {
    nodeRid: 'source',
    actorId,
    generation: 5n,
    meshName: 'play.route',
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    ownerNodeGeneration: 2n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  };
  const stream = recordingBoundActorStream(actorRef, 'session-stored-route', 'session-owner');
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'play.route' }]
    })
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('session-owner') })
    }
  });
  host.setActorManager({
    getState(requestedActorId) {
      assert.equal(requestedActorId, actorId);
      return {
        remoteActorPacketTarget: {
          routerChannelId: 'play.route',
          targetNodeRid: 'source',
          spotId: 'source-room',
          spotKind: framework.ZLinkSpotKind.User
        }
      };
    }
  });
  let bindingInstalled = false;
  let locationResolveCount = 0;
  host.createActorLocationResolver = () => ({
    async readActorSessionBindingRoute() {
      locationResolveCount += 1;
      if (bindingInstalled) {
        throw new Error('per-message Location resolve is forbidden for a bound Actor request');
      }
      return {
        authorityOwnerGeneration: 11n, ownerLeaseGeneration: 13n, ownerNodeGeneration: 2n
      };
    }
  });
  const routed = [];
  recordActorRequests(hostMesh, ({ meshName, target, parts, options }) => {
    routed.push({
      meshName,
      target,
      packetName: streamProtocol.decodeStreamHeader(parts[0]).name,
      boundSession: options.boundSession
    });
    return { accepted: true };
  });

  const context = host.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind(actorRef);
  const resolvesAtBind = locationResolveCount;
  bindingInstalled = true;
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 1n,
    name: 'StoredRouteRequest',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(Buffer.from('{"request":1}'))
      )
    );
  } finally {
    context.exitDispatch();
  }

  assert.equal(locationResolveCount, resolvesAtBind);
  assert.deepEqual(routed, [
    {
      meshName: 'play.route',
      target: { nodeRid: 'source', actorId, generation: 5n },
      packetName: 'StoredRouteRequest',
      boundSession: { sessionRid: 'session-stored-route', bindingGeneration: 6n }
    }
  ]);
});

test('M1 late bound Actor reply keeps its original Session capability across a rebind', async () => {
  const actorId = 'actor-original-reply-capability';
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const originalStream = recordingStream('session-original', 'session-original-rid');
  const replacementStream = recordingStream('session-replacement', 'session-replacement-rid');
  const originalContext = runtime.createSessionContext(originalStream);
  const replacementContext = runtime.createSessionContext(replacementStream);
  const actorRef = {
    nodeRid: 'source',
    actorId,
    generation: 5n,
    meshName: 'play.route',
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n
  };
  const originalActor = await originalContext.actors.bind(actorRef);
  const replyCapability = await runtime.captureBoundSessionResponseTarget(originalActor);
  assert.ok(replyCapability);
  await replacementContext.actors.bind({ ...actorRef, bindingGeneration: 7n });
  assert.equal(await runtime.captureBoundSessionResponseTarget(originalActor), undefined);

  assert.equal(
    await replyCapability.sendResponse(
      'OriginalRequest',
      7n,
      { from: 'original-request' },
      new Map()
    ),
    true
  );

  assert.equal(originalStream.writes.length, 1);
  assert.equal(replacementStream.writes.length, 0);
  const response = decodeFrame(bytesOf(originalStream.writes[0]));
  assert.equal(response.header.requestSeq, 7n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(response.payload)), {
    from: 'original-request'
  });
});

test('service-wire relocation replaces a learned source packet route before the next bound-session request', async () => {
  const actorId = 'actor-relocated-request';
  const sourceRef = {
    nodeRid: 'source',
    actorId,
    generation: 5n,
    ownershipGeneration: 11n,
    ownerLeaseGeneration: 13n,
    ownerNodeGeneration: 2n,
    bindingGeneration: 6n,
    acceptedHighWater: 41n,
    meshName: 'play.route'
  };
  const stream = recordingBoundActorStream(sourceRef, 'session', 'session-owner');
  const { host: sessionHost, relay: sessionHostRelay , meshRuntime: sessionHostMesh } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'play.route' }]
    })
  });
  Object.assign(sessionHostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('session-owner') })
    }
  });
  sessionHost.createActorLocationResolver = () => ({
    // A Session owner must still use its command-44 ActorRef while the
    // durable location lookup is converging.
    readActorSessionBindingRoute: async () => ({
      authorityOwnerGeneration: 11n, ownerLeaseGeneration: 13n, ownerNodeGeneration: 2n
    }),
    resolveDirectActorRoute: async () => ({ kind: 'missing' })
  });

  const sourceState = new framework.ZLinkActorRuntimeState(actorId);
  sessionHost.setActorManager({ getState: () => sourceState });
  const targetRequestSequences = [];
  const targetSpotManager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    async dispatchEntryActorDelivery(delivery) {
      assert.equal(delivery.actorId, actorId);
      assert.equal(delivery.returnResponse, true);
      assert.equal(delivery.fallbackActorRef.nodeRid, 'target');
      assert.equal(delivery.fallbackActorRef.bindingGeneration, 6n);
      const header = streamProtocol.decodeStreamHeader(delivery.parts[0].data());
      assert.equal(header.name, 'PlaceMarkReq');
      assert.deepEqual(JSON.parse(delivery.parts[1].data()), { cell: 0 });
      targetRequestSequences.push(header.requestSeq);
      return { accepted: true };
    }
  });
  let relocated = false;
  let returnedToSource = false;
  const routedTargets = [];
  const routedAuthority = [];
  recordActorRequests(sessionHostMesh, async ({ meshName, target, parts, options }) => {
    assert.equal(meshName, 'play.route');
    assert.deepEqual(options.boundSession, { sessionRid: 'session', bindingGeneration: 6n });
    routedTargets.push(target.nodeRid);
    routedAuthority.push(options.routeFence);
    if (!relocated) {
      await sessionHostRelay.actorPackets.updateRemoteActorPacketTarget(
        actorId,
        actorPacketWire.encodeRemoteActorPacketTarget({
          routerChannelId: 'play.route',
          targetNodeRid: 'source',
          spotId: 'stale-source-spot',
          spotKind: framework.ZLinkSpotKind.User
        })
      );
      return { accepted: 'source' };
    }
    if (returnedToSource) {
      return { accepted: 'returned' };
    }
    assert.equal(target.nodeRid, 'target');
    const command = serviceStatefulWire.decodeStatefulHeader(parseServiceWireMessage(
      'ServiceRecord',
      serviceStatefulWire.encodeActorHeader(
        'actorRequest', options.routeFence, 2n, undefined,
        { ...options.boundSession, sequence: 2n }
      )
    ));
    assert.equal(command.kind, 'actorRequest');
    const replies = [];
    await targetSpotManager.dispatchMeshActor(
      'remote', meshName, { actor: command.target.actor, spotId: null },
      {
        kind: framework.ReceiveKind.ActorRequest,
        parts: parts.map(bindingMessage),
        sourceBindingGeneration: command.boundSession.bindingGeneration,
        messageFollowOrigin: { target: command.target },
        reply(replyParts) {
          replies.push(replyParts);
          return SubmitResult.Ok;
        }
      }
    );
    assert.equal(replies.length, 1);
    const reply = decodeServerFrame(replies[0][0]);
    assert.equal(reply.header.kind, streamProtocol.ZLinkStreamMessageKind.Response);
    assert.equal(reply.header.requestSeq, 2n);
    return JSON.parse(reply.payload);
  });

  const context = sessionHost.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind(sourceRef);
  stream.writes.splice(0);
  const relayRequest = async (requestSeq) => {
    context.enterDispatch({
      kind: connector.ZlinkStreamMessageKind.Request,
      codec: connector.ZlinkStreamCodec.Json,
      flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
      requestSeq,
      name: 'PlaceMarkReq',
      metadata: connector.ZlinkStreamMetadataMap.empty
    });
    try {
      await actor.relay(
        framework.ZLinkMessage.fromEncoded(
          framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify({ cell: 0 })))
        )
      );
    } finally {
      context.exitDispatch();
    }
  };

  await relayRequest(1n);
  assert.deepEqual(routedTargets, ['source']);
  assert.deepEqual(routedAuthority.map((fence) => fence.targetNodeGeneration), [2n]);
  await waitForCondition(() => stream.writes.length === 1, 'source ActorRequest response');
  assert.equal(
    sessionHostRelay.actorPackets.actorPacketTargetForState(actorId).spotId, 'stale-source-spot'
  );
  stream.writes.splice(0);

  const seal = serviceSessionRelocationSeal(actorId);
  await sessionHostRelay.boundSessions.receiveServiceWireSessionRelocationSeal(seal);
  const commit = {
    relocation: seal.relocation,
    coordinator: seal.coordinator,
    senderRole: 'target',
    actor: { ...seal.actor.actor, nodeRid: 'target' },
    session: seal.session,
    route: {
      action: 'commit',
      previousAuthorityOwnerGeneration: 11n,
      targetAuthorityOwnerGeneration: 12n,
      targetOwnerLeaseGeneration: 14n,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n
    }
  };
  await sessionHostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(
    commit
  );
  await sessionHostRelay.boundSessions.receiveServiceWireSessionRelocationRoute(
    commit
  );
  relocated = true;

  await relayRequest(2n);
  assert.deepEqual(routedTargets, ['source', 'target']);
  assert.deepEqual(routedAuthority.map((fence) => fence.targetNodeGeneration), [2n, 4n]);
  await waitForCondition(
    () => stream.writes.length === 1,
    'relocated remote bound-session request response'
  );
  assert.deepEqual(targetRequestSequences, [2n]);
  const response = decodeFrame(stream.writes[0]);
  assert.equal(response.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(response.header.requestSeq, 2n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(response.payload)), { accepted: true });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(stream.writes.length, 1, 'the original request correlation must complete once');

  await sessionHost.streamBindingRuntime.commitActorRoute({
    ...sourceRef,
    ownershipGeneration: 13n,
    ownerLeaseGeneration: 15n
  });
  returnedToSource = true;
  stream.writes.splice(0);

  await relayRequest(3n);
  assert.deepEqual(routedTargets, ['source', 'target', 'source']);
  assert.deepEqual(
    routedAuthority.map((fence) => fence.authorityOwnerGeneration),
    [11n, 12n, 13n],
    'returning to the source uses the new authority generation'
  );
  assert.deepEqual(targetRequestSequences, [2n]);
  await waitForCondition(() => stream.writes.length === 1, 'returned ActorRequest response');
  assert.equal(stream.writes.length, 1);
  const returnedResponse = decodeFrame(stream.writes[0]);
  assert.equal(returnedResponse.header.requestSeq, 3n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(returnedResponse.payload)), {
    accepted: 'returned'
  });
});

test('runtime host relays a bound remote ActorSend without waiting for a reply', async () => {
  const actorRef = {
    nodeRid: 'play-node', actorId: 'actor-remote-send', generation: 8n, meshName: 'room.route',
    bindingGeneration: 4n
  };
  const routeSends = [];
  const stream = recordingBoundActorStream(actorRef, 'session-remote-actor-send', 'session-node');
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration({
      routeChannels: [{ routerChannelId: 'room.route' }],
      spotNodes: {
        session: {
          router: { bind: 'tcp://127.0.0.1:1', routingId: 'session-node' }
        }
      }
    })
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('node-local') }),
      routingId: 'session-node'
    }
  });
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'actor-remote-send');
      return {
        remoteActorPacketTarget: {
          routerChannelId: 'room.route',
          targetNodeRid: 'play-node',
          spotId: 'room-1',
          spotKind: framework.ZLinkSpotKind.User
        }
      };
    }
  });
  hostMesh.meshNode = (meshName) => ({
    status: () => ({ routingId: 'session-node' }),
    async sendToActor(target, parts, options) {
      routeSends.push({ meshName, target, parts, options });
      return SubmitResult.Ok;
    },
    requestToActor() {
      assert.fail('ActorSend used the ActorRequest completion path');
    }
  });

  const context = host.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind(actorRef);
  stream.writes.splice(0);
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: 'LeaveGameMsg',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify({ roomId: 'room-1' })))
      )
    );
  } finally {
    context.exitDispatch();
  }

  assert.equal(routeSends.length, 1);
  const [{ meshName, target, parts, options }] = routeSends;
  assert.equal(meshName, 'room.route');
  assert.deepEqual(target, { nodeRid: 'play-node', actorId: 'actor-remote-send', generation: 8n });
  assert.deepEqual(options.boundSession, {
    sessionRid: 'session-remote-actor-send', bindingGeneration: 4n
  });
  assert.equal(parts.length, 2);
  const header = streamProtocol.decodeStreamHeader(parts[0]);
  assert.equal(header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(header.name, 'LeaveGameMsg');
  assert.deepEqual(JSON.parse(parts[1]), { roomId: 'room-1' });
  assert.equal(stream.writes.length, 0);
});

test('runtime host completes local bound actor request without native SessionRelay response dependency', async () => {
  const actorRef = { nodeRid: 'play-node', actorId: 'actor-local', generation: 3n };
  const stream = recordingStream('session-local-actor', 'session-node');
  const state = new framework.ZLinkActorRuntimeState(actorRef.actorId);
  const dispatches = [];
  let releaseDispatch;
  const dispatchCanComplete = new Promise((resolve) => {
    releaseDispatch = resolve;
  });
  let dispatchStarted;
  const dispatchDidStart = new Promise((resolve) => {
    dispatchStarted = resolve;
  });
  let dispatchCompleted;
  const dispatchDidComplete = new Promise((resolve) => {
    dispatchCompleted = resolve;
  });
  state.setNativeActorRef(actorRef);
  state.setJoinedSpot('play-node');
  const { host, meshRuntime: hostMesh } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  Object.assign(hostMesh, {
    primaryMeshNode: {
      status: () => ({ routingId: zlink.RoutingId.from('play-node') }),
      routingId: 'play-node'
    }
  });
  host.setActorManager({
    getState(actorId) {
      assert.equal(actorId, actorRef.actorId);
      return state;
    }
  });
  host.setSpotManager({
    hasActiveSpot(spotId) {
      return spotId === 'play-node';
    },
    get actorIngressMembership() {
      return {
        resolveOwner: () => ({ nativeActorRef: actorRef, meshName: 'play.route', spotId: state.spotId }),
        dispatchToOwner: (spotId, delivery) => this.dispatchRoutedActorPacket(
          delivery.origin, spotId, delivery.actorId, delivery.parts, delivery.returnResponse,
          delivery.remoteBoundSessionTarget, delivery.fallbackActorRef
        )
      };
    },
    async dispatchRoutedActorPacket(_origin, spotId, actorId, parts, returnResponse) {
      dispatches.push({
        spotId,
        actorId,
        returnResponse,
        header: protocolCodecs.ZlinkStreamHeaderCodec.decode(bytesOf(parts[0])),
        payload: JSON.parse(new TextDecoder().decode(bytesOf(parts[1])))
      });
      dispatchStarted();
      await dispatchCanComplete;
      dispatchCompleted();
      return { joined: true };
    }
  });

  host.spotNodeRuntime.dispatchEntryActorPacket = async (origin, actorId, parts, response, bound, ref, terminal) => {
    const result = await dispatchEntryIngress(host, origin, actorId, parts, response, bound, ref);
    await terminal?.(result);
    return result;
  };

  const context = host.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind(actorRef);
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 5n,
    name: 'JoinGameReq',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    const relaying = actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify({ roomId: 'room-a' })))
      )
    );
    await dispatchDidStart;
    await relaying;
    assert.equal(stream.writes.length, 0);
    releaseDispatch();
    await dispatchDidComplete;
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    context.exitDispatch();
  }

  assert.equal(dispatches.length, 1);
  assert.equal(dispatches[0].spotId, 'play-node');
  assert.equal(dispatches[0].actorId, 'actor-local');
  assert.equal(dispatches[0].returnResponse, true);
  assert.equal(dispatches[0].header.kind, connector.ZlinkStreamMessageKind.Request);
  assert.equal(dispatches[0].header.name, 'JoinGameReq');
  assert.equal(dispatches[0].header.requestSeq, 5n);
  assert.deepEqual(dispatches[0].payload, { roomId: 'room-a' });
  assert.equal(stream.writes.length, 1);
  const frame = decodeFrame(bytesOf(stream.writes[0]));
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.name, '');
  assert.equal(frame.header.requestSeq, 5n);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { joined: true });
});

test('bound session send and disconnect use current binding token and stale tokens cannot remove newer binding', async () => {
  const sent = [];
  const disconnected = [];
  const notified = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    async notifyDisconnected(actor) {
      notified.push(actor.actorId);
    },
    transport: {
      async send(actorId, message, options) {
        sent.push({
          actorId,
          frame: decodeFrame(message.bytes),
          token: options.bindingToken,
          packetName: options.packetName
        });
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async disconnect(actorId, options) {
        disconnected.push({ actorId, token: options.bindingToken });
      }
    }
  });

  const oldContext = runtime.createSessionContext(fakeStream('old-session', 'old-rid'));
  const oldActor = await oldContext.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-a',
    generation: 1
  });
  const oldToken = oldActor.bindingToken;

  const newContext = runtime.createSessionContext(fakeStream('new-session', 'new-rid'));
  await newContext.actors.bind({ nodeRid: 'node-a', actorId: 'actor-a', generation: 2 });

  await runtime.unbind('actor-a', oldContext, oldToken);

  await runtime.createBoundSession('actor-a').send({ hello: 'world' }).packetName('Hello').submit();
  assert.equal(sent.length, 1);
  assert.equal(sent[0].actorId, 'actor-a');
  assert.equal(sent[0].packetName, 'Hello');
  assert.equal(sent[0].frame.header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(sent[0].frame.header.codec, connector.ZlinkStreamCodec.Json);
  assert.equal(sent[0].frame.header.name, 'Hello');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(sent[0].frame.payload)), { hello: 'world' });
  assert.equal((await runtime.find('actor-a')).ref.generation, 2);

  await runtime.createBoundSession('actor-a').disconnect();
  assert.equal(disconnected.length, 1);
  assert.equal(
    (await runtime.find('actor-a')).ref.generation,
    2,
    'close terminal does not perform a second unbind'
  );
  await runtime.cleanup(newContext);
  assert.equal(await runtime.find('actor-a'), undefined);
  assert.deepEqual(notified, ['actor-a']);
  await runtime.cleanup(newContext);
  assert.deepEqual(notified, ['actor-a']);
});

test('session A to B rebind fences stale relay and late disconnect without touching other actors', async () => {
  const notified = [];
  const relayCalls = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    async relay(actor) {
      relayCalls.push(actor.actorId);
      return true;
    },
    async notifyDisconnected(actor) {
      notified.push(actor.actorId);
    }
  });
  const sessionA = runtime.createSessionContext(fakeStream('session-a', 'rid-a'));
  const sessionB = runtime.createSessionContext(fakeStream('session-b', 'rid-b'));
  const actorRef = {
    nodeRid: 'node-a',
    actorId: 'actor-x',
    objectGeneration: 7n,
    meshName: 'session-test'
  };
  const stale = await sessionA.actors.bind(actorRef);
  const actorA = await sessionA.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-a',
    objectGeneration: 1n,
    meshName: 'session-test'
  });
  const actorB = await sessionB.actors.bind({
    nodeRid: 'node-b',
    actorId: 'actor-b',
    objectGeneration: 1n,
    meshName: 'session-test'
  });
  const current = await sessionB.actors.bind(actorRef);
  sessionA.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: 'StaleRelay',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await assert.rejects(
      () =>
        stale.relay(
          framework.ZLinkMessage.fromEncoded(
            framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"stale":true}'))
          )
        ),
      { kind: framework.ZLinkFrameworkErrorKind.InvalidOperation }
    );
  } finally {
    sessionA.exitDispatch();
  }

  await assert.rejects(() => stale.notifyDisconnected(), {
    kind: framework.ZLinkFrameworkErrorKind.InvalidOperation
  });

  assert.deepEqual(relayCalls, []);
  assert.deepEqual(notified, []);
  assert.equal(await sessionA.actors.find(actorRef.actorId), undefined);
  assert.equal(await sessionA.actors.find(actorA.actorId), actorA);
  assert.equal(await sessionB.actors.find(actorB.actorId), actorB);
  assert.equal(await sessionB.actors.find(actorRef.actorId), current);
  assert.equal(await runtime.find(actorRef.actorId), current);
  assert.equal(current.ref.objectGeneration, 7n);
});

test('stored actor route relays once without actor ref lookup or hidden retry', async () => {
  let actorRefLookups = 0;
  let relayAttempts = 0;
  let acceptRelay = true;
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    actorRefResolver() {
      actorRefLookups += 1;
      throw new Error('Actor ref lookup is forbidden after bind.');
    },
    async relay() {
      relayAttempts += 1;
      return acceptRelay;
    }
  });
  const context = runtime.createSessionContext(fakeStream('session-route', 'route-rid'));
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-route',
    objectGeneration: 1n,
    meshName: 'session-test'
  });
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: 'StoredRoute',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await actor.relay(
      framework.ZLinkMessage.fromEncoded(
        framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"route":"current"}'))
      )
    );

    acceptRelay = false;
    await assert.rejects(
      () =>
        actor.relay(
          framework.ZLinkMessage.fromEncoded(
            framework.ZLinkEncodedPayload.from(new TextEncoder().encode('{"route":"stale"}'))
          )
        ),
      { kind: framework.ZLinkFrameworkErrorKind.InvalidOperation }
    );
  } finally {
    context.exitDispatch();
  }

  assert.equal(relayAttempts, 2);
  assert.equal(actorRefLookups, 0);
});

test('logical actor disconnect waits for one callback and keeps the physical connection and other binding', async () => {
  const notified = [];
  let releaseSelected;
  const selectedCanFinish = new Promise((resolve) => {
    releaseSelected = resolve;
  });
  let selectedStarted;
  const selectedDidStart = new Promise((resolve) => {
    selectedStarted = resolve;
  });
  let closeCalls = 0;
  const stream = {
    ...fakeStream('session-logical', 'logical-rid'),
    async close() {
      closeCalls += 1;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async notifyDisconnected(actor) {
      notified.push(actor.actorId);
      if (actor.actorId === 'actor-selected') {
        selectedStarted();
        await selectedCanFinish;
      }
    }
  });
  const context = runtime.createSessionContext(stream);
  const replacement = runtime.createSessionContext(
    fakeStream('session-logical-replacement', 'logical-replacement-rid')
  );
  const selected = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-selected',
    objectGeneration: 1n,
    meshName: 'session-test'
  });
  const other = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-other',
    objectGeneration: 1n,
    meshName: 'session-test'
  });

  let completed = false;
  const notification = selected.notifyDisconnected().then(() => {
    completed = true;
  });
  await selectedDidStart;
  assert.equal(completed, false);
  const rebound = await replacement.actors.bindOrGet(selected.ref);
  assert.equal(rebound.actorId, selected.actorId);
  assert.equal(await context.actors.find(selected.actorId), undefined);
  assert.equal(await replacement.actors.find(selected.actorId), rebound);
  assert.equal(await context.actors.find(other.actorId), other);
  assert.equal(closeCalls, 0);

  releaseSelected();
  await notification;

  assert.equal(completed, true);
  assert.deepEqual(notified, ['actor-selected']);
  assert.equal(await replacement.actors.find(selected.actorId), rebound);
  assert.equal(await context.actors.find(other.actorId), other);
  assert.equal(closeCalls, 0);
});

test('physical disconnect dedupes a racing logical notification and retains actor state inputs', async () => {
  const callbacks = [];
  const memberships = new Set(['actor-selected', 'actor-other']);
  let releaseSelected;
  const selectedCanFinish = new Promise((resolve) => {
    releaseSelected = resolve;
  });
  let selectedStarted;
  const selectedDidStart = new Promise((resolve) => {
    selectedStarted = resolve;
  });
  const runtime = new framework.ZLinkStreamBindingRuntime({
    actorBindTimeoutMs: 1000,
    async notifyDisconnected(actor) {
      callbacks.push(actor.actorId);
      if (actor.actorId === 'actor-selected') {
        selectedStarted();
        await selectedCanFinish;
      }
      if (actor.actorId === 'actor-other') {
        throw new Error('callback failure');
      }
    }
  });
  const context = runtime.createSessionContext(fakeStream('session-race', 'race-rid'));
  const selected = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-selected',
    generation: 11n
  });
  await context.actors.bind({
    nodeRid: 'node-b',
    actorId: 'actor-other',
    generation: 13n
  });

  const logical = selected.notifyDisconnected();
  await selectedDidStart;
  const physical = runtime.cleanup(context);
  releaseSelected();
  await Promise.allSettled([logical, physical]);

  assert.equal(callbacks.filter((actorId) => actorId === 'actor-selected').length, 1);
  assert.equal(callbacks.filter((actorId) => actorId === 'actor-other').length, 1);
  assert.equal(await runtime.find('actor-selected'), undefined);
  assert.equal(await runtime.find('actor-other'), undefined);
  assert.deepEqual([...memberships].sort(), ['actor-other', 'actor-selected']);
  assert.equal(selected.ref.generation, 11n);
});

test('physical disconnect releases the binding lane before its lifecycle callback completes', async () => {
  let releaseNotification;
  const notificationCanFinish = new Promise((resolve) => {
    releaseNotification = resolve;
  });
  let notificationStarted;
  const notificationDidStart = new Promise((resolve) => {
    notificationStarted = resolve;
  });
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async notifyDisconnected() {
      notificationStarted();
      await notificationCanFinish;
    }
  });
  const previous = runtime.createSessionContext(fakeStream('session-previous', 'previous-rid'));
  const replacement = runtime.createSessionContext(
    fakeStream('session-replacement', 'replacement-rid')
  );
  const actorRef = {
    nodeRid: 'node-a',
    actorId: 'actor-reconnect-during-disconnect',
    generation: 1n
  };
  await previous.actors.bind(actorRef);

  const cleanup = runtime.cleanup(previous);
  await notificationDidStart;
  const rebound = await replacement.actors.bindOrGet(actorRef);

  assert.equal(rebound.actorId, actorRef.actorId);
  assert.equal(await previous.actors.find(actorRef.actorId), undefined);
  assert.equal(await replacement.actors.find(actorRef.actorId), rebound);

  releaseNotification();
  await cleanup;
  assert.equal(await replacement.actors.find(actorRef.actorId), rebound);
});

test('physical disconnect notifies the Actor after its STREAM transport is closed', async () => {
  const socket = new FakeStreamSocket();
  let transportClosed = false;
  socket.submit = async function submit(...args) {
    if (transportClosed) throw new Error('STREAM transport is closed');
    this.sends.push(args);
  };
  const callbacks = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async notifyDisconnected(actor) {
      callbacks.push(actor.actorId);
    }
  });
  const stream = new framework.ZLinkManagedStream(socket, 'closed-session-rid');
  const context = runtime.createSessionContext(stream);
  await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-closed-disconnect',
    generation: 1n
  });

  transportClosed = true;
  stream.markTransportClosed();
  await runtime.cleanup(context);

  assert.deepEqual(callbacks, ['actor-closed-disconnect']);
  assert.deepEqual(
    socket.sends.map(([, message]) => decodeServerFrame(bytesOf(message)).header.name),
    ['$zlink.actor.bound', '$zlink.actor.generation']
  );
  assert.equal(await runtime.find('actor-closed-disconnect'), undefined);
});

test('stream binding runtime can remove actor binding during actor destroy cleanup', async () => {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(fakeStream('session-destroy', 'rid-destroy'));
  const actor = await context.actors.bind({
    nodeRid: 'node-a',
    actorId: 'actor-destroy',
    generation: 1
  });

  assert.equal(await runtime.find('actor-destroy'), actor);
  assert.equal(await context.actors.find('actor-destroy'), actor);

  await runtime.unbindActor('actor-destroy');

  assert.equal(await runtime.find('actor-destroy'), undefined);
  assert.equal(await context.actors.find('actor-destroy'), undefined);
  await assert.rejects(
    () =>
      runtime.sendBoundSession('actor-destroy', { after: 'destroy' }, 'AfterDestroy', new Map()),
    { kind: framework.ZLinkFrameworkErrorKind.InvalidOperation }
  );
});

test('runtime host completes relayed actor request on captured stream after actor binding cleanup', async () => {
  const stream = recordingStream('session-relay-cleanup', 'session-node');
  const { host: runtime, relay: runtimeRelay, meshRuntime } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      discovery: { registries: ['tcp://127.0.0.1:19000'] },
      routeChannels: ['spot.service']
    })
  });
  runtime.streamBindingRuntime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.streamBindingRuntime.createSessionContext(stream);
  const actor = await context.actors.bind({
    nodeRid: 'play-node',
    actorId: 'actor-cleanup',
    generation: 1n,
    meshName: 'spot.service'
  });
  recordActorRequests(meshRuntime, async ({ target }) => {
    await runtime.streamBindingRuntime.unbindActor(target.actorId);
    return { value: 'pong' };
  });

  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));
  await runtimeRelay.actorPackets.relayRemoteActorPacket(
    actor,
    {
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      requestSeq: 7n,
      name: 'ComplexActorReq',
      metadata: { values: new Map([['trace', 'cleanup']]) }
    },
    payload,
    actorRelayBinding(actor.ref, 'session-rid', 'session-node', 7n)
  );
  payload.close();

  await waitForCondition(() => stream.writes.length === 1, 'captured Session ActorRequest response');
  assert.equal(await runtime.streamBindingRuntime.find('actor-cleanup'), undefined);
  assert.equal(stream.writes.length, 1);
  const frame = decodeFrame(stream.writes[0].bytes);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.name, '');
  assert.equal(frame.header.requestSeq, 7n);
  assert.equal(frame.header.metadata.get('trace'), 'cleanup');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { value: 'pong' });
});

test('worker promise continuation resumes through the captured handler turn', async () => {
  const serial = new framework.ZLinkSpotSerialTurnExecutor();
  const worker = new framework.ZLinkWorkerRuntime();
  const events = [];

  await serial.execute(async () => {
    void new framework.DefaultZLinkWorkerCall(serial, (timeoutMs, signal) =>
      worker.scheduleIo(async () => true, timeoutMs, signal)
    )
      .submit()
      .then(async () => {
        events.push('cleanup');
      });
    await new Promise((resolve) => setImmediate(resolve));
    events.push('response');
  });
  await waitForCondition(() => events.includes('cleanup'), 'detached worker cleanup');

  assert.deepEqual(events, ['cleanup', 'response']);
});

test('runtime host awaits routed actor disconnect notification before session cleanup completes', async () => {
  let releaseSend;
  let sendStarted = false;
  const { relay: runtimeRelay, meshRuntime } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      discovery: { registries: ['tcp://127.0.0.1:19000'] },
      routeChannels: ['spot.service']
    })
  });
  const actorRef = {
    actorId: 'actor-disconnect-await', objectGeneration: 5n, meshName: 'spot.service',
    nodeRid: 'play-node'
  };
  recordActorRequests(meshRuntime, async ({ meshName, target, parts }) => {
    assert.equal(meshName, 'spot.service');
    assert.deepEqual(target, { actorId: actorRef.actorId, generation: 5n, nodeRid: 'play-node' });
    const header = streamProtocol.decodeStreamHeader(parts[0]);
    assert.equal(header.name, actorPacketWire.ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET);
    assert.equal(header.kind, streamProtocol.ZLinkStreamMessageKind.Request);
    sendStarted = true;
    await new Promise((resolve) => { releaseSend = resolve; });
    return framework.ZLinkMessage.fromEncoded(framework.ZLinkEncodedPayload.from(Buffer.alloc(0)));
  });

  let disconnectCompleted = false;
  const disconnecting = runtimeRelay.actorPackets
    .notifyRemoteActorDisconnected('actor-disconnect-await', {
      routerChannelId: 'spot.service',
      targetNodeRid: 'play-node',
      spotId: 'play-node',
      sessionNodeRid: 'node-a',
      sessionOwnerNodeGeneration: 2n,
      bindingGeneration: 7n
    }, undefined, actorRef)
    .then(() => {
      disconnectCompleted = true;
    });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(sendStarted, true);
  assert.equal(disconnectCompleted, false);
  releaseSend();
  await disconnecting;
  assert.equal(disconnectCompleted, true);
});

test('bound Session errors preserve Framework messages and hide ordinary exceptions', async () => {
  const { encodeRemoteBoundSessionErrorPayload } = require('../../packages/framework/dist/runtime/actors/bound-session-wire');
  const stream = recordingStream('handler-errors', 'session-node');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(stream);
  const actorId = 'actor-bound-error';
  const actor = await context.actors.bind({ nodeRid: 'node-a', actorId, generation: 1 });
  const relay = new ZLinkRemoteBoundSessionRelay({
    updateRemoteActorPacketTarget: async () => {},
    streamBindingRuntime: () => runtime
  });
  let requestSeq = 0n;
  const packetName = 'HandlerErrorPacket';
  framework.ZLinkPacket(packetName, {
    payload: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] }
  })(class HandlerErrorPacket {});
  for (const [rejected, handler] of [
    [false, () => { throw new Error('private handler detail'); }],
    [false, async () => {
      await Promise.resolve();
      throw new Error('private coroutine detail');
    }],
    [true, () => {
      throw new framework.ZLinkFrameworkException(framework.ZLinkFrameworkErrorKind.Rejected, 'Join denied');
    }]
  ]) {
    for (const remote of [false, true]) {
      requestSeq++;
      const metadata = new Map();
      if (remote) {
        const error = await Promise.resolve().then(handler).catch((failure) => failure);
        assert.ok(error instanceof Error);
        const payload = encodeRemoteBoundSessionErrorPayload({
          actorId, boundPacketName: packetName, requestSeq, error, metadata
        });
        assert.deepEqual(await relay.receiveRemoteBoundSessionError(payload), { ok: true });
      } else {
        let terminal;
        const local = new ZLinkActorPacketRelay({
          meshRouters: {},
          actorManager: () => ({ getState: () => ({ nativeActorRef: actor.ref }) }),
          streamBindingRuntime: () => ({
            captureBoundSessionResponseTarget: async () => undefined,
            sendLocalBoundSessionError: (...args) => runtime.sendLocalBoundSessionError(...args)
          }),
          spotNodeRuntime: () => ({
            resolveMeshNode: () => undefined,
            dispatchEntryActorPacket: () => Promise.resolve().then(handler)
          }),
          applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
          detachedTaskRunner: { runDetached(_name, work) { terminal = work(); } }
        });
        const payload = zlink.Message.from(Buffer.from('{}'));
        try {
          assert.equal(await local.relayActorPacket(actor, {
            kind: streamProtocol.ZLinkStreamMessageKind.Request,
            codec: streamProtocol.ZLinkStreamCodec.Json,
            flags: streamProtocol.ZLinkStreamHeaderFlags.HasRequestSeq,
            requestSeq, name: packetName, metadata
          }, payload), true);
          assert.ok(terminal);
          await terminal;
        } finally {
          payload.close();
        }
      }
      assert.equal(stream.writes.length, Number(requestSeq));
      const frame = decodeFrame(stream.writes.at(-1).bytes);
      assert.equal(frame.header.requestSeq, requestSeq);
      assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Error);
      assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)),
        rejected
          ? { code: 'rejected', message: 'Join denied' }
          : { code: 'internal_failure', message: 'The request failed.' });
      if (!rejected) {
        const response = JSON.parse(new TextDecoder().decode(frame.payload));
        assert.equal(response.code, 'internal_failure');
        assert.equal(response.message.includes('private'), false);
      }
    }
  }
  for (const wireError of [{ code: 'future_error', message: 'server detail' }, { code: 'rejected' }]) {
    requestSeq++;
    const payload = encodeRemoteBoundSessionErrorPayload({
      actorId, boundPacketName: packetName, requestSeq, error: new Error(), metadata: new Map()
    });
    payload.error = wireError;
    assert.deepEqual(await relay.receiveRemoteBoundSessionError(payload), { ok: true });
    const frame = decodeFrame(stream.writes.at(-1).bytes);
    assert.equal(frame.header.requestSeq, requestSeq);
    assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
      code: 'internal_failure',
      message: 'The request failed.'
    });
    for (const key of ['actorId', 'requestSeq']) {
      const malformed = { ...payload };
      delete malformed[key];
      await assert.rejects(relay.receiveRemoteBoundSessionError(malformed), /payload is invalid/);
    }
  }
});

test('local bound session error response preserves request sequence and error payload', async () => {
  const stream = recordingStream('session-error-response', 'rid-error-response');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext(stream);
  await context.actors.bind({ nodeRid: 'node-a', actorId: 'actor-error', generation: 1 });
  const requestSeq = 17n;
  framework.ZLinkPacket('ErrorContractPacket', {
    payload: {
      type: 'object',
      properties: { requestField: { type: 'string' } },
      required: ['requestField']
    }
  })(class ErrorContractPacket {});

  assert.equal(
    await runtime.sendLocalBoundSessionError(
      'actor-error',
      'ErrorContractPacket',
      requestSeq,
      new Error('remote actor failed'),
      new Map()
    ),
    true
  );

  const frame = decodeFrame(stream.writes[0].bytes);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Error);
  assert.equal(frame.header.codec, connector.ZlinkStreamCodec.Json);
  assert.equal(frame.header.requestSeq, requestSeq);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {
    code: 'internal_failure',
    message: 'The request failed.'
  });

  const rejection = new framework.ZLinkFrameworkException(
    framework.ZLinkFrameworkErrorKind.Rejected,
    'Join denied'
  );
  await runtime.sendLocalBoundSessionError(
    'actor-error', 'ErrorContractPacket', requestSeq, rejection, new Map()
  );
  const rejected = decodeFrame(stream.writes[1].bytes);
  assert.equal(rejected.header.requestSeq, requestSeq);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(rejected.payload)), {
    code: 'rejected',
    message: 'Join denied'
  });
});

test('stream session and bound session require packetName for structural payloads', async () => {
  const written = [];
  const sent = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    transport: {
      async send(actorId, message, options) {
        sent.push({ actorId, frame: decodeFrame(message.bytes), packetName: options.packetName });
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async disconnect() {}
    }
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-structural-payload', 'rid-structural-payload'),
    write(message) {
      written.push(message.bytes);
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });
  await context.actors.bind({ nodeRid: 'node-a', actorId: 'actor-structural', generation: 1 });

  await assert.rejects(
    () => context.client.send({ ok: true }).submit(),
    /Stream packetName is required when the payload type cannot provide one/
  );
  await assert.rejects(
    () => runtime.createBoundSession('actor-structural').send({ ok: true }).submit(),
    /Stream packetName is required when the payload type cannot provide one/
  );
  await context.client.send({ ok: true }).packetName('Ready').submit();
  await runtime
    .createBoundSession('actor-structural')
    .send({ ok: true })
    .packetName('ActorReady')
    .submit();

  assert.equal(written.length, 1);
  assert.equal(decodeFrame(written[0]).header.name, 'Ready');
  await waitForCondition(() => sent.length === 1, 'structural bound session send');
  assert.equal(sent.length, 1);
  assert.equal(sent[0].packetName, 'ActorReady');
  assert.equal(sent[0].frame.header.name, 'ActorReady');
});

test('stream session actors bindOrGet preserves a handle only within the same object generation', async () => {
  const runtime = new framework.ZLinkStreamBindingRuntime({
    transport: {
      async send() {},
      async disconnect() {}
    }
  });
  const context = runtime.createSessionContext(fakeStream('session-bind-or-get', 'session-rid'));
  const firstRef = { nodeRid: 'node-a', actorId: 'actor-1', generation: 1n };
  const same = await context.actors.bindOrGet(firstRef);
  const again = await context.actors.bindOrGet({
    nodeRid: 'node-a',
    actorId: 'actor-1',
    generation: 1n
  });
  const moved = await context.actors.bindOrGet({
    nodeRid: 'node-b',
    actorId: 'actor-1',
    generation: 2n
  });

  assert.equal(again, same);
  assert.notEqual(moved, same);
  assert.deepEqual(moved.ref, { nodeRid: 'node-b', actorId: 'actor-1', generation: 2n });
  assert.deepEqual(same.ref, firstRef);
});

test('stream session actor changed-ref bind failure preserves the previous native and logical binding', async () => {
  const operations = [];
  let nativeRef;
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor(_sessionRid, actor) {
      operations.push(`bind:${actor.nodeRid}:${actor.generation}`);
      if (actor.generation === 2n) throw new Error('replacement bind failed');
      nativeRef = actor;
    },
    async unbindActor(_sessionRid, actorId) {
      operations.push(`unbind:${actorId}`);
      nativeRef = undefined;
    },
    sendBoundActor() {
      return true;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-rid')
  );
  const firstRef = { nodeRid: 'node-a', actorId: 'actor-rollback', generation: 1n };
  const first = await context.actors.bindOrGet(firstRef);

  await assert.rejects(
    () =>
      context.actors.bindOrGet({ nodeRid: 'node-b', actorId: firstRef.actorId, generation: 2n }),
    (error) => {
      assert.match(error.message, /bound session ref is stale/);
      assert.match(error.cause.message, /replacement bind failed/);
      return true;
    }
  );

  assert.equal(await context.actors.find(firstRef.actorId), first);
  assert.equal(await runtime.find(firstRef.actorId), first);
  assert.deepEqual(first.ref, firstRef);
  assert.equal(nativeRef.actorId, firstRef.actorId);
  assert.equal(nativeRef.generation, 1n);
  assert.deepEqual(operations, ['bind:node-a:1', 'bind:node-b:2']);
});

test('stream session cross-context bind failure preserves the previous session transaction', async () => {
  const operations = [];
  let boundSessionRid;
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor(sessionRid) {
      operations.push(`bind:${sessionRid}`);
      if (sessionRid === 'session-new') throw new Error('new session bind failed');
      boundSessionRid = sessionRid;
    },
    async unbindActor(sessionRid) {
      operations.push(`unbind:${sessionRid}`);
      boundSessionRid = undefined;
    },
    sendBoundActor() {
      return true;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const previous = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-old')
  );
  const replacement = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-new')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-cross-session', generation: 1n };
  const actor = await previous.actors.bindOrGet(actorRef);

  await assert.rejects(() => replacement.actors.bindOrGet(actorRef), /new session bind failed/);

  assert.equal(boundSessionRid, 'session-old');
  assert.equal(await previous.actors.find(actorRef.actorId), actor);
  assert.equal(await replacement.actors.find(actorRef.actorId), undefined);
  assert.equal(await runtime.find(actorRef.actorId), actor);
  assert.deepEqual(operations, ['bind:session-old', 'bind:session-new']);
});

test('stream session actor reconnect atomically replaces the native session binding', async () => {
  const operations = [];
  let boundSessionRid;
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor(sessionRid) {
      operations.push(`bind:${sessionRid}`);
      boundSessionRid = sessionRid;
    },
    async unbindActor(sessionRid) {
      operations.push(`unbind:${sessionRid}`);
      assert.equal(boundSessionRid, sessionRid);
      boundSessionRid = undefined;
    },
    sendBoundActor() {
      return true;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const first = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-old')
  );
  const second = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-new')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-reconnect', generation: 1n };

  await first.actors.bindOrGet(actorRef);
  await second.actors.bindOrGet(actorRef);

  assert.deepEqual(operations, ['bind:session-old', 'bind:session-new']);
  assert.equal(await first.actors.find(actorRef.actorId), undefined);
  assert.equal((await second.actors.find(actorRef.actorId))?.actorId, actorRef.actorId);
});

test('remote binding tombstone removes only the exact native and logical session route', async () => {
  const operations = [];
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor(sessionRid) {
      operations.push(`bind:${sessionRid}`);
    },
    async unbindActor(sessionRid) {
      operations.push(`unbind:${sessionRid}`);
    },
    sendBoundActor() {
      return true;
    }
  };
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const context = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-current')
  );
  await context.actors.bindOrGet({
    actorId: 'actor-exact-tombstone',
    objectGeneration: 3n,
    meshName: 'mesh-a',
    nodeRid: 'actor-node',
    bindingGeneration: 7n
  });
  const boundRef = (await runtime.find('actor-exact-tombstone')).ref;

  assert.equal(await runtime.retireRemoteBinding(boundRef, 'other-session', 7n), false);
  assert.equal(await runtime.retireRemoteBinding(boundRef, 'session-current', 6n), false);
  assert.equal(await runtime.hasBoundSession('actor-exact-tombstone'), true);
  assert.equal(await runtime.retireRemoteBinding(boundRef, 'session-current', 7n), true);
  assert.equal(await runtime.hasBoundSession('actor-exact-tombstone'), false);
  assert.deepEqual(operations, ['bind:session-current']);
});

test('stream session replacement confirmation failure keeps the new binding current', async () => {
  const operations = [];
  let boundSessionRid;
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor(sessionRid) {
      operations.push(`bind:${sessionRid}`);
      boundSessionRid = sessionRid;
    },
    async unbindActor(sessionRid) {
      operations.push(`unbind:${sessionRid}`);
      assert.equal(boundSessionRid, sessionRid);
      boundSessionRid = undefined;
    },
    sendBoundActor() {
      return true;
    }
  };
  let confirmationCount = 0;
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async confirmRemoteActorSessionBinding() {
      confirmationCount += 1;
      if (confirmationCount === 2) throw new Error('replacement confirmation failed');
    }
  });
  const previous = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-old')
  );
  const replacement = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-new')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-confirm-rollback', generation: 1n };
  const actor = await previous.actors.bindOrGet(actorRef);

  const rebound = await replacement.actors.bindOrGet(actorRef);
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(boundSessionRid, 'session-new');
  assert.equal(await previous.actors.find(actorRef.actorId), undefined);
  assert.equal(await replacement.actors.find(actorRef.actorId), rebound);
  assert.equal(await runtime.find(actorRef.actorId), rebound);
  assert.deepEqual(operations, ['bind:session-old', 'bind:session-new']);
});

for (const [status, kind] of [
  [ZLinkSubmitStatus.RouteNotConnected, framework.ZLinkFrameworkErrorKind.Unavailable],
  [ZLinkSubmitStatus.TargetNotFound, framework.ZLinkFrameworkErrorKind.NotFound],
  [ZLinkSubmitStatus.Shutdown, framework.ZLinkFrameworkErrorKind.ShuttingDown],
  [ZLinkSubmitStatus.Backpressured, framework.ZLinkFrameworkErrorKind.Unavailable]
]) {
  test(`stream session replacement reports post-publication confirmation failure (${status})`, async () => {
    let acknowledgedRequests = 0;
    let oneWaySends = 0;
    const failures = [];
    const runtime = new framework.ZLinkStreamBindingRuntime({
      async confirmRemoteActorSessionBinding(_actor, _signal, options) {
        if (options.waitForAcknowledgement) {
          acknowledgedRequests += 1;
          return;
        }
        oneWaySends += 1;
        requireOneWayCompletion({ status }, 'remote session binding confirmation');
      },
      errorSink: () => ({
        reportRuntimeTaskException(task, error) {
          failures.push({ task, error });
        }
      })
    });
    const socket = new FakeStreamSocket();
    const previous = runtime.createSessionContext(
      new framework.ZLinkManagedStream(socket, 'session-old')
    );
    const replacement = runtime.createSessionContext(
      new framework.ZLinkManagedStream(socket, 'session-new')
    );
    const actorRef = {
      nodeRid: 'actor-node',
      actorId: 'actor-bind-submit-failure',
      objectGeneration: 3n,
      meshName: 'actor.route'
    };
    await previous.actors.bindOrGet(actorRef);

    const rebound = await replacement.actors.bindOrGet(actorRef);

    assert.equal(rebound.actorId, actorRef.actorId);
    assert.equal(await previous.actors.find(actorRef.actorId), undefined);
    assert.equal(await replacement.actors.find(actorRef.actorId), rebound);
    assert.equal(acknowledgedRequests, 1);
    assert.equal(oneWaySends, 1);
    assert.equal(failures.length, 1, 'replacement submit failure must reach the runtime error sink');
    const [{ task, error }] = failures;
    assert.equal(task, 'remote session binding confirmation');
    assert.ok(error instanceof framework.ZLinkFrameworkException);
    assert.equal(error.kind, kind);
  });
}

test('stream session replacement waits for the one-way remote binding submission', async () => {
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor() {},
    async unbindActor() {},
    sendBoundActor() {
      return true;
    }
  };
  let confirmationCount = 0;
  let releaseReplacement;
  const replacementSubmitted = new Promise((resolve) => {
    releaseReplacement = resolve;
  });
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async confirmRemoteActorSessionBinding(_actor, _signal, options) {
      confirmationCount += 1;
      if (confirmationCount === 1) {
        assert.equal(options.waitForAcknowledgement, true);
        return;
      }
      assert.equal(options.waitForAcknowledgement, false);
      await replacementSubmitted;
    }
  });
  const previous = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-old')
  );
  const replacement = runtime.createSessionContext(
    new framework.ZLinkManagedStream(socket, 'session-new')
  );
  const actorRef = { nodeRid: 'node-a', actorId: 'actor-submit-order', generation: 1n };
  await previous.actors.bindOrGet(actorRef);
  let completed = false;

  const rebound = replacement.actors.bindOrGet(actorRef).then(() => {
    completed = true;
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(completed, false);
  releaseReplacement();
  await rebound;
  assert.equal(completed, true);
  assert.equal(await previous.actors.find(actorRef.actorId), undefined);
  assert.equal((await replacement.actors.find(actorRef.actorId))?.actorId, actorRef.actorId);
});

test('stream session binding confirmation carries the accepted native binding generation', async () => {
  const socket = {
    send() {
      return true;
    },
    async submit() {},
    disconnectPeer() {},
    recv() {
      return undefined;
    },
    async bindActor() {},
    async unbindActor() {},
    sendBoundActor() {
      return true;
    }
  };
  const confirmedGenerations = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    async confirmRemoteActorSessionBinding(actor) {
      confirmedGenerations.push(actor.bindingGeneration);
    }
  });
  const previousStream = new framework.ZLinkManagedStream(socket, 'session-old');
  const replacementStream = new framework.ZLinkManagedStream(socket, 'session-new');
  previousStream.actorBindingGeneration = () => 7n;
  replacementStream.actorBindingGeneration = () => 8n;
  const previous = runtime.createSessionContext(previousStream);
  const replacement = runtime.createSessionContext(replacementStream);
  const actorRef = {
    nodeRid: 'node-a',
    actorId: 'actor-confirm-generation',
    generation: 1n,
    bindingGeneration: 6n
  };

  await previous.actors.bindOrGet(actorRef);
  await replacement.actors.bindOrGet(actorRef);

  assert.deepEqual(confirmedGenerations, [7n, 8n]);
});

test('bound session without binding is a retriable framework error', async () => {
  const runtime = new framework.ZLinkStreamBindingRuntime({
    transport: {
      async send() {},
      async disconnect() {}
    }
  });

  await assert.rejects(() => runtime.createBoundSession('missing').send({}).submit());
});

test('session client send writes dotnet-compatible JSON stream frame through injected message factory', async () => {
  const written = [];
  const closed = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: {
      createTextMessage(payload) {
        return {
          payload,
          close() {
            closed.push(payload);
          }
        };
      },
      createBinaryMessage(payload) {
        return {
          bytes: payload,
          close() {
            closed.push(payload);
          }
        };
      }
    }
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-4', 'rid-4'),
    write(message) {
      written.push(message.bytes);
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  await context.client.send({ ok: true }).packetName('Ready').metadata('trace', 'send-1').submit();

  assert.equal(written.length, 1);
  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(frame.header.codec, connector.ZlinkStreamCodec.Json);
  assert.equal(frame.header.name, 'Ready');
  assert.equal(frame.header.metadata.get('trace'), 'send-1');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { ok: true });
  assert.equal(closed.length, 1);
});

test('session client send compress writes dotnet LZ4-pickled stream payload', async () => {
  const written = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-compress-send', 'rid-compress-send'),
    write(message) {
      written.push(message.bytes);
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  await context.client.send({ ok: true }).packetName('Ready').compress().submit();

  const frame = decodeFrame(written[0]);
  assert.equal(
    (frame.header.flags & connector.ZlinkStreamHeaderFlags.PayloadCompressed) !== 0,
    true
  );
  assert.deepEqual(JSON.parse(new TextDecoder().decode(unpickleLz4(frame.payload))), { ok: true });
});

test('actor reply compression writes a compressed local bound-session response frame', async () => {
  const written = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-actor-reply-compress', 'rid-actor-reply-compress'),
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });
  await context.actors.bind({ nodeRid: 'node-a', actorId: 'actor-reply-compress', generation: 1n });

  assert.equal(
    await runtime.sendLocalBoundSessionResponse(
      'actor-reply-compress',
      'Move',
      42n,
      { accepted: true },
      new Map([['reply-trace-id', 'reply:actor-reply-compress']]),
      true
    ),
    true
  );

  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.requestSeq, 42n);
  assert.equal(frame.header.metadata.get('reply-trace-id'), 'reply:actor-reply-compress');
  assert.equal(
    (frame.header.flags & connector.ZlinkStreamHeaderFlags.PayloadCompressed) !== 0,
    true
  );
  assert.deepEqual(JSON.parse(new TextDecoder().decode(unpickleLz4(frame.payload))), {
    accepted: true
  });
});

test('session client send compress uses configured stream compression codec', async () => {
  const written = [];
  const compression = prefixCompressionCodec('fw');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    streamCompression: { codec: compression }
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-custom-compress-send', 'rid-custom-compress-send'),
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  await context.client.send({ ok: true }).packetName('Ready').compress().submit();

  const frame = decodeFrame(written[0]);
  assert.equal(
    (frame.header.flags & connector.ZlinkStreamHeaderFlags.PayloadCompressed) !== 0,
    true
  );
  assert.equal(new TextDecoder().decode(frame.payload), 'fw:{"ok":true}');
});

test('session client send compress fails when stream compression is disabled', async () => {
  const written = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    streamCompression: { disabled: true }
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-disabled-compress-send', 'rid-disabled-compress-send'),
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  await assert.rejects(
    () => context.client.send({ ok: true }).packetName('Ready').compress().submit(),
    /compression codec/i
  );
  assert.deepEqual(written, []);
});

test('session client reply writes response frame only while dispatching request packet', async () => {
  const written = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-6', 'rid-6'),
    write(message) {
      written.push(message.bytes);
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  await assert.rejects(
    () => context.client.reply({ ok: true }).submit(),
    /Reply is only available/
  );

  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 42n,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty,
    correlationId: 'reply-corr-42'
  });
  try {
    await context.client.reply({ accepted: true }).submit();
    await assert.rejects(
      () => context.client.reply({ accepted: false }).submit(),
      /already has a reply submission/
    );
  } finally {
    context.exitDispatch();
  }

  assert.equal(written.length, 1);
  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.requestSeq, 42n);
  assert.equal(frame.header.name, '');
  assert.equal(frame.header.correlationId, 'reply-corr-42');
  assert.equal(frame.header.metadata.get('trace'), undefined);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), { accepted: true });
});

test('session reply token remains consumed after failed admission', async () => {
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-reply-timeout', 'rid-reply-timeout'),
    async submitRaw() {
      return { status: ZLinkSubmitStatus.RouteNotConnected };
    }
  });
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 45n,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await assert.rejects(
      () => context.client.reply({ accepted: true }).submit(),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
    );
    await assert.rejects(
      () => context.client.reply({ accepted: false }).submit(),
      /already has a reply submission/
    );
  } finally {
    context.exitDispatch();
  }
});

test('stream reply has no cancellation input and consumes its token once', async () => {
  let attempts = 0;
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-reply-abort', 'rid-reply-abort'),
    async submitRaw() {
      attempts += 1;
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });
  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 46n,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  const controller = new AbortController();
  controller.abort();
  try {
    assert.equal(context.client.reply({ accepted: true }).submit.length, 0);
    await context.client.reply({ accepted: true }).submit();
    await assert.rejects(
      () => context.client.reply({ accepted: false }).submit(),
      /already has a reply submission/
    );
    assert.equal(attempts, 1);
  } finally {
    context.exitDispatch();
  }
});

test('stream send keeps validation and duplicate submission checks', async () => {
  let attempts = 0;
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-send-validation', 'rid-send-validation'),
    async submitRaw() {
      attempts += 1;
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });
  const controller = new AbortController();
  controller.abort();

  await assert.rejects(
    () => context.client.send({ invalid: true }).submit(),
    /packetName|required/i
  );

  const call = context.client.send({ value: 'first' }).packetName('SessionNotice');
  assert.equal(await call.submit(), undefined);
  await assert.rejects(
    () => call.submit(),
    (error) => {
      assert.equal(error instanceof framework.ZLinkFrameworkException, true);
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
      return true;
    }
  );
  assert.equal(attempts, 1);
});

test('session send exposes no timeout modifier and forwards the optional channel', async () => {
  const channels = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-send', 'rid-send'),
    async submitRaw(message) {
      assert.ok(message);
      channels.push(undefined);
      return { status: ZLinkSubmitStatus.Submitted };
    },
    async submitUnreliableFrame(frame, channel) {
      assert.equal(frame.header.name, 'Notice');
      channels.push(channel);
      return { status: ZLinkSubmitStatus.Submitted };
    }
  });
  const call = context.client.send({ value: 'notice' }).packetName('Notice');
  assert.equal(call.timeout, undefined);
  assert.equal(call.submit.length, 0);
  await call.submit();
  await context.client.send({ value: 'notice' }).packetName('Notice').unreliable(0).submit();
  assert.deepEqual(channels, [undefined, 0]);
});

test('session send rejects unreliable compression before either submission path', async () => {
  for (const route of ['byte-stream', 'datagram']) {
    let reliableSubmissions = 0;
    let unreliableSubmissions = 0;
    const runtime = new framework.ZLinkStreamBindingRuntime({
      messageFactory: binaryMessageFactory()
    });
    const context = runtime.createSessionContext({
      ...fakeStream(`session-invalid-${route}`, `rid-invalid-${route}`),
      async submitRaw() {
        reliableSubmissions += 1;
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async submitUnreliableFrame() {
        unreliableSubmissions += 1;
        return { status: ZLinkSubmitStatus.Submitted };
      }
    });
    await assert.rejects(
      () => context.client.send({ value: 1 }).packetName('Notice').unreliable(3).compress().submit(),
      { name: 'TypeError' }
    );
    assert.equal(reliableSubmissions, 0, route);
    assert.equal(unreliableSubmissions, 0, route);
  }
});

test('session client reply uses configured stream payload codec', async () => {
  const written = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    streamPayloadCodec: {
      encode(payload) {
        return {
          codec: connector.ZlinkStreamCodec.Protobuf,
          payload: new TextEncoder().encode(`proto:${payload.accepted}`)
        };
      }
    }
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-protobuf-reply', 'rid-protobuf-reply'),
    write(message) {
      written.push(message.bytes);
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Protobuf,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 44n,
    name: 'AuthenticateReq',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await context.client.reply({ accepted: true }).submit();
  } finally {
    context.exitDispatch();
  }

  assert.equal(written.length, 1);
  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.codec, connector.ZlinkStreamCodec.Protobuf);
  assert.equal(frame.header.requestSeq, 44n);
  assert.equal(frame.header.name, '');
  assert.equal(new TextDecoder().decode(frame.payload), 'proto:true');
});

test('session client reply compress writes dotnet LZ4-pickled response payload', async () => {
  const written = [];
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory()
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-compress-reply', 'rid-compress-reply'),
    write(message) {
      written.push(message.bytes);
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 43n,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await context.client.reply({ accepted: true }).compress().submit();
  } finally {
    context.exitDispatch();
  }

  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.requestSeq, 43n);
  assert.equal(
    (frame.header.flags & connector.ZlinkStreamHeaderFlags.PayloadCompressed) !== 0,
    true
  );
  assert.deepEqual(JSON.parse(new TextDecoder().decode(unpickleLz4(frame.payload))), {
    accepted: true
  });
});

test('session client reply compress uses configured stream compression codec', async () => {
  const written = [];
  const compression = prefixCompressionCodec('reply');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    messageFactory: binaryMessageFactory(),
    streamCompression: { codec: compression }
  });
  const context = runtime.createSessionContext({
    ...fakeStream('session-custom-compress-reply', 'rid-custom-compress-reply'),
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  context.enterDispatch({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 43n,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  });
  try {
    await context.client.reply({ accepted: true }).compress().submit();
  } finally {
    context.exitDispatch();
  }

  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Response);
  assert.equal(frame.header.requestSeq, 43n);
  assert.equal(
    (frame.header.flags & connector.ZlinkStreamHeaderFlags.PayloadCompressed) !== 0,
    true
  );
  assert.equal(new TextDecoder().decode(frame.payload), 'reply:{"accepted":true}');
});

test('session context payloadForHeader uses configured stream compression codec and the node MaxMessageSize', () => {
  const compression = prefixCompressionCodec('in');
  const runtime = new framework.ZLinkStreamBindingRuntime({
    streamCompression: { codec: compression }
  });
  const context = runtime.createSessionContext(
    fakeStream('session-custom-inbound', 'rid-custom-inbound')
  );
  const header = {
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.PayloadCompressed,
    name: 'Move',
    metadata: connector.ZlinkStreamMetadataMap.empty
  };

  const payload = context.payloadForHeader(header, bindingMessage('in:{"ok":true}'));
  assert.deepEqual(JSON.parse(new TextDecoder().decode(bytesOf(payload))), { ok: true });

  const oversizedRuntime = new framework.ZLinkStreamBindingRuntime({
    streamCompression: {
      codec: {
        compress(value) {
          return value;
        },
        decompress() {
          return new Uint8Array(64 * 1024 + 1);
        }
      }
    }
  });
  const oversizedContext = oversizedRuntime.createSessionContext(
    fakeStream('session-custom-too-large', 'rid-custom-too-large')
  );
  assert.throws(
    () => oversizedContext.payloadForHeader(header, bindingMessage('compressed'), 64 * 1024),
    /EMSGSIZE/
  );
  // At the limit, and with no MaxMessageSize (0), the result is delivered.
  assert.equal(
    bytesOf(oversizedContext.payloadForHeader(header, bindingMessage('compressed'), 64 * 1024 + 1)).length,
    64 * 1024 + 1
  );
  assert.equal(
    bytesOf(oversizedContext.payloadForHeader(header, bindingMessage('compressed'))).length,
    64 * 1024 + 1
  );
});

test('session context payloadForHeader fails compressed frames when stream compression is disabled', () => {
  const runtime = new framework.ZLinkStreamBindingRuntime({
    streamCompression: { disabled: true }
  });
  const context = runtime.createSessionContext(
    fakeStream('session-disabled-inbound', 'rid-disabled-inbound')
  );

  assert.throws(
    () =>
      context.payloadForHeader(
        {
          kind: connector.ZlinkStreamMessageKind.Send,
          codec: connector.ZlinkStreamCodec.Json,
          flags: connector.ZlinkStreamHeaderFlags.PayloadCompressed,
          name: 'Move',
          metadata: connector.ZlinkStreamMetadataMap.empty
        },
        bindingMessage('compressed')
      ),
    /compression codec/i
  );
});

test('session client send uses default binding message factory when one is not supplied', async () => {
  class ReadyPacket {}
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const written = [];
  const context = runtime.createSessionContext({
    ...fakeStream('session-5', 'rid-5'),
    write(message) {
      written.push(message.data());
      return true;
    },
    writeRaw(message) {
      written.push(bytesOf(message));
      return true;
    }
  });

  await context.client.send(new ReadyPacket()).submit();

  const frame = decodeFrame(written[0]);
  assert.equal(frame.header.kind, connector.ZlinkStreamMessageKind.Send);
  assert.equal(frame.header.name, 'ReadyPacket');
  assert.deepEqual(JSON.parse(new TextDecoder().decode(frame.payload)), {});
});

test('stream node runtime does not reuse a disconnected session for the same routing id', async () => {
  const socket = new FakeStreamSocket();
  const contexts = [];
  const dispatched = [];
  const disconnected = [];
  const runtime = createStreamRuntime({
    socket,
    sessionFactory(context) {
      contexts.push(context);
      return {
        context,
        async onDispatch(dispatch) {
          dispatched.push({ context, packetName: dispatch.packetName });
        },
        async onDisconnected() {
          disconnected.push(context);
        }
      };
    }
  });
  runtime.start();

  runtime.markConnected('rid-reused', 'tcp://local', 'tcp://old');
  socket.emitFrame('rid-reused', streamHeader('FirstPacket'), bindingMessage('{}'));
  await waitForCondition(() => dispatched.length === 1, 'first stream dispatch');
  assert.equal(contexts.length, 1);

  runtime.markDisconnected('rid-reused', new Error('old session disconnected'));
  socket.emitFrame('rid-reused', streamHeader('LatePacket'), bindingMessage('{}'));
  await waitForCondition(() => socket.received.length === 0, 'late packet before replacement Ready');
  assert.equal(contexts.length, 1);
  assert.equal(dispatched.length, 1);

  await waitForCondition(() => disconnected.length === 1, 'old stream disconnect');
  for (let i = 0; i < 4096; ++i) runtime.markDisconnected(`closed-${i}`, new Error());
  runtime.markConnected('rid-reused', 'tcp://local', 'tcp://new');
  socket.emitFrame('rid-reused', streamHeader('SecondPacket'), bindingMessage('{}'));
  await waitForCondition(() => contexts.length === 2, 'second ingress created a new session');
  await waitForCondition(() => dispatched.length === 2, 'second stream dispatch');

  assert.equal(contexts.length, 2);
  assert.equal(dispatched[0].context, contexts[0]);
  assert.equal(dispatched[1].context, contexts[1]);
  assert.notEqual(contexts[0], contexts[1]);
  await waitForCondition(() => disconnected.length === 1, 'old stream disconnect');
  await runtime.dispose();
});

test('stream session runtime does not invent correlation ids from request sequences', async () => {
  const socket = new FakeStreamSocket();
  const flowEvents = [];
  const dispatchErrors = [];
  const runtime = createStreamRuntime({
    socket,
    dispatchErrors: {
      flow: {
        accepts: () => true,
        flowCreationEnabled: () => false,
        trace(event) {
          flowEvents.push(event);
        }
      },
      report(error) {
        dispatchErrors.push(error);
      }
    },
    sessionFactory(context) {
      return {
        context,
        async onDispatch(dispatch) {
          if (dispatch.packetName === 'FailRequest') {
            throw new Error('expected dispatch failure');
          }
        }
      };
    }
  });
  runtime.start();

  runtime.markConnected('rid-correlation', 'tcp://local', 'tcp://remote');
  socket.emitFrame('rid-correlation', streamRequestHeader('OkRequest', 41n), bindingMessage('{}'));
  await waitForCondition(() => flowEvents.length === 3, 'successful request flow events');

  socket.emitFrame(
    'rid-correlation',
    streamRequestHeader('FailRequest', 42n),
    bindingMessage('{}')
  );
  await waitForCondition(() => dispatchErrors.length === 1, 'failed request flow events');

  assert.equal(flowEvents.length, 7);

  assert.deepEqual(
    [...flowEvents, ...dispatchErrors].map((event) => event.correlationId),
    [undefined, undefined, undefined, undefined, undefined, undefined, undefined, undefined]
  );
  await runtime.dispose();
});

function fakeStream(sessionId, routingId) {
  return {
    sessionId,
    routingId,
    localAddr: undefined,
    remoteAddr: undefined,
    write() {
      return true;
    },
    writeRaw() {
      return true;
    },
    async submitRaw(message) {
      return {
        status: this.writeRaw(message)
          ? ZLinkSubmitStatus.Submitted
          : ZLinkSubmitStatus.Backpressured
      };
    },
    async close() {}
  };
}

function createStreamRuntime(options) {
  return new framework.ZLinkStreamSessionNodeRuntime({
    readablePoller: readyPoller(),
    createPacket: () => new FakeStreamPacket(),
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    ...options
  });
}

function readyPoller() {
  return {
    wait() {
      return true;
    },
    waitForReadable() {
      return new Promise((resolve) => setImmediate(() => resolve(true)));
    },
    wake() {},
    markDrained() {},
    dispose() {}
  };
}

function actorBindingReply(command) {
  return [serviceStatefulWire.encodeStatefulReply(command.correlation, RequestResult.Ok, 0, {
    kind: 'streamBind',
    bindingGeneration: command.binding.generation,
    authorityOwnerGeneration: command.actor.authorityOwnerGeneration
  })];
}

function actorCommand38Fixture(t, request = actorBindingReply) {
  const actor = {
    nodeRid: 'actor-node', actorId: 'actor-bind-command', objectGeneration: 3n, meshName: 'actor.route'
  };
  const requests = [];
  let submitted;
  let selectedMesh;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime({
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    setServiceIngress() {},
    async requestService(targetNodeRid, parts) {
      const command = serviceStatefulWire.decodeStatefulHeader(
        parseServiceWireMessage('ServiceRecord', parts[0])
      );
      requests.push({ meshName: selectedMesh, targetNodeRid, command, parts });
      return await request(command);
    }
  }, 'session-node', 4n));
  t.after(() => runtime.close());
  const service = {
    status: () => ({ state: 2 }),
    bindActor(sessionRid, value, timeoutMs, onReplaced, authorityFence) {
      submitted = runtime.bindSession(sessionRid, value, timeoutMs, () => true, onReplaced, authorityFence);
      return submitted.id;
    },
    bindings: (sessionRid) => runtime.sessionBindings(sessionRid)
  };
  const completions = {
    async submit(start) {
      assert.deepEqual(start(), submitted.id);
      const result = await submitted.promise;
      return {
        terminalResult: result.terminalResult,
        failureCode: result.failureCode,
        failureMessage: result.failureMessage,
        parts: []
      };
    }
  };
  const stream = new framework.ZLinkManagedStream(
    new FakeStreamSocket(), 'session-rid', undefined, undefined, undefined, undefined,
    (meshName) => {
      selectedMesh = meshName;
      return { service, completions };
    }
  );
  return {
    actor, requests, stream,
    bind: () => stream.bindActor(actor, 1000, undefined, undefined, {
      ownerNodeGeneration: 5n, authorityOwnerGeneration: 9n, ownerLeaseGeneration: 10n
    })
  };
}

function actorRelayBinding(actor, sessionRid, sessionOwnerNodeRid, bindingGeneration) {
  return {
    actor: {
      actorId: actor.actorId,
      nodeRid: actor.nodeRid,
      generation: actor.objectGeneration ?? actor.generation
    },
    sessionRid,
    sessionOwnerNodeRid,
    sessionOwnerNodeGeneration: 4n,
    sessionOwnerId: 'session-owner-id',
    sessionOwnerLeaseGeneration: 8n,
    bindingGeneration,
    membershipEpoch: 1n
  };
}

function recordingBoundActorStream(actor, sessionRid, sessionOwnerNodeRid) {
  const socket = new FakeStreamSocket();
  const writes = [];
  socket.submit = async (_rid, message) => {
    writes.push(Buffer.from(bytesOf(message)));
  };
  const binding = actorRelayBinding(actor, sessionRid, sessionOwnerNodeRid, actor.bindingGeneration);
  const service = {
    status: () => ({ state: 2 }),
    bindActor: () => Promise.resolve(),
    bindings: () => [binding],
    captureSubmission: () => (submit) => submit()
  };
  const completions = {
    async submit(submit) {
      await submit();
      return { terminalResult: RequestResult.Ok, failureCode: 0, parts: [] };
    }
  };
  const stream = new framework.ZLinkManagedStream(socket, sessionRid, undefined, service, completions);
  return Object.assign(stream, { writes });
}

function recordActorRequests(mesh, request) {
  const completions = {
    submit(makeRequest) {
      return new Promise((resolve) => makeRequest(resolve));
    }
  };
  mesh.meshCompletionTable = () => completions;
  mesh.meshNode = (meshName) => ({
    status: () => mesh.primaryMeshNode?.status() ?? { routingId: 'session-node' },
    requestToActor(target, parts, options, complete) {
      options.onAdmitted?.();
      void Promise.resolve().then(() => request({ meshName, target, parts, options })).then(
        (response) => complete({
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          parts: encodeActorReply(
            parts[0], streamProtocol.ZLinkStreamMessageKind.Response, response, undefined, false
          ).map(bindingMessage)
        }),
        (error) => complete({
          terminalResult: RequestResult.InternalError,
          failureCode: 0,
          parts: [],
          cause: error
        })
      );
    }
  });
}

function recordingStream(sessionId, routingId) {
  const writes = [];
  return {
    sessionId,
    routingId,
    localAddr: undefined,
    remoteAddr: undefined,
    writes,
    write(message) {
      writes.push(message);
      return true;
    },
    writeRaw(message) {
      writes.push(message);
      return true;
    },
    async submitRaw(message) {
      return {
        status: this.writeRaw(message)
          ? ZLinkSubmitStatus.Submitted
          : ZLinkSubmitStatus.Backpressured
      };
    },
    async close() {}
  };
}

function binaryMessageFactory() {
  return {
    createTextMessage(payload) {
      return {
        payload,
        close() {}
      };
    },
    createBinaryMessage(payload) {
      return {
        bytes: payload,
        close() {}
      };
    }
  };
}

function boundPushFrame(message, packetName, metadata = {}) {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const frame = runtime.createJsonFrameMessage(
    streamProtocol.ZLinkStreamMessageKind.Send,
    packetName,
    new Map(Object.entries(metadata)),
    false,
    undefined,
    message
  );
  try {
    return Buffer.from(frame.data());
  } finally {
    frame.close();
  }
}

function decodeFrame(bytes) {
  const frame = protocolCodecs.ZlinkStreamFrameCodec.decode(bytes);
  return {
    header: protocolCodecs.ZlinkStreamHeaderCodec.decode(frame.header),
    payload: frame.payload
  };
}

function decodeServerFrame(bytes) {
  const frame = streamProtocol.decodeStreamFrame(bytes);
  return {
    header: streamProtocol.decodeStreamHeader(frame.header),
    payload: frame.payload
  };
}

function bytesOf(message) {
  if (message.toBytes !== undefined) {
    return message.toBytes();
  }
  if (message.data !== undefined) {
    return message.data();
  }
  if (message.bytes !== undefined) {
    return message.bytes;
  }
  throw new Error('Test message does not expose bytes.');
}

function bindingMessage(payload) {
  const bytes = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
  return {
    data() {
      return bytes;
    },
    toBytes() {
      return bytes;
    },
    close() {}
  };
}

function streamHeader(packetName) {
  return bindingMessage(
    streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Send,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      name: packetName,
      metadata: new Map()
    })
  );
}

function streamRequestHeader(packetName, requestSeq) {
  return bindingMessage(
    streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      requestSeq,
      name: packetName,
      metadata: new Map()
    })
  );
}

function prefixCompressionCodec(prefix) {
  return {
    compress(payload) {
      const body = new TextDecoder().decode(payload);
      return new TextEncoder().encode(`${prefix}:${body}`);
    },
    decompress(payload) {
      const body = new TextDecoder().decode(payload);
      const marker = `${prefix}:`;
      if (!body.startsWith(marker)) {
        throw new Error('Unexpected compression marker.');
      }
      return new TextEncoder().encode(body.slice(marker.length));
    }
  };
}

function unpickleLz4(payload) {
  if (payload.length === 0) {
    return new Uint8Array();
  }
  assert.equal(payload[0], 0);
  return payload.slice(1);
}

async function waitForCondition(predicate, label, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail(`Timed out waiting for ${label}`);
}

function toTestMessagePart(part) {
  const payload = Buffer.from(typeof part?.data === 'function' ? part.data() : part);
  part?.close?.();
  return {
    data() {
      return payload;
    },
    close() {}
  };
}

async function testActorRouteAggregate(
  initialRef,
  terminalRelocationCapacity,
  sessionIdentity = 'session'
) {
  const registry = new ZLinkActorSessionBindingRegistry(terminalRelocationCapacity);
  const context = {
    routingId: sessionIdentity,
    bindLocal() {},
    unbindLocal() {}
  };
  const bindingToken = 'test-binding';
  let actor = { actorId: initialRef.actorId, ref: initialRef };
  await registry.bind(context, actor, bindingToken, {
    authorityOwnerGeneration: initialRef.ownershipGeneration,
    ownerLeaseGeneration: initialRef.ownerLeaseGeneration,
    ...(initialRef.ownerNodeGeneration === undefined
      ? {}
      : { ownerNodeGeneration: initialRef.ownerNodeGeneration })
  });

  const owner = {
    prepareSessionRelocationSeal: (...args) => registry.prepareSessionRelocationSeal(...args),
    clearSessionRelocationResults: () => registry.clearSessionRelocationResults(),
    acceptSessionRelocationRoute: (value, apply) =>
      registry.acceptSessionRelocationRoute(value, apply),
    relocationSnapshot: (actorId, sealId) => registry.relocationSnapshot(actorId, sealId),
    applyRelocation: (...args) => registry.applyRelocation(...args),
    observeRelocationTerminal: (...args) => registry.observeRelocationTerminal(...args),
    clearRelocation: (...args) => registry.clearRelocation(...args),
    async committedRoute(actorId) {
      const route = await registry.route(actorId);
      return route === undefined
        ? undefined
        : { actor: route.actor.ref, authorityFence: route.authorityFence };
    }
  };
  const port = {
    abortActorRouteSeal: (actorId, sealId) => registry.abortSeal(actorId, sealId),
    validateActorRouteSeal: (actorId, sealId) => registry.validateSeal(actorId, sealId)
  };

  return {
    attach(runtime) {
      registerActorSessionBindingRuntimeOwner(runtime, owner);
    },
    owner,
    port,
    sealRelocation: (...args) => registry.sealRelocation(...args),
    async publish(actorRef, releaseSeal) {
      const previous = await registry.route(actorRef.actorId);
      assert.ok(previous);
      const replacement = { actorId: actorRef.actorId, ref: actorRef };
      const authority = {
        authorityOwnerGeneration: actorRef.ownershipGeneration,
        ownerLeaseGeneration: actorRef.ownerLeaseGeneration,
        ...(actorRef.ownerNodeGeneration === undefined
          ? {}
          : { ownerNodeGeneration: actorRef.ownerNodeGeneration })
      };
      if (releaseSeal === undefined) {
        await registry.bind(context, replacement, bindingToken, authority);
      } else {
        await registry.replaceAndReleaseSeal(
          previous,
          context,
          replacement,
          bindingToken,
          releaseSeal.sealId,
          authority
        );
      }
      actor = replacement;
    },
    currentActor: () => actor
  };
}

function testServiceNodeDescriptor(nodeRoutingId, lifecycleGeneration) {
  return {
    meshName: 'play.route',
    nodeRoutingId,
    lifecycleGeneration,
    descriptorRevision: 1n,
    advertisedEndpoint: `inproc://${nodeRoutingId}`,
    channels: [{ name: 'play.route', weight: 100 }],
    state: 'serving',
    securityIdentity: 'test',
    applicationVersion: 1n,
    protocolCapabilities: ['framework-service-v15'],
    objectRole: 'server',
    placementWeight: 100,
    activeCapacityLimit: 100,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

function serviceSessionRelocationSeal(actorId, options = {}) {
  const sourceNodeRid = options.sourceNodeRid ?? 'source';
  return {
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    relocation: options.relocation ?? { high: 7n, low: 9n },
    coordinator: {
      ownerId: options.coordinatorOwnerId ?? 'coordinator',
      leaseGeneration: options.coordinatorLeaseGeneration ?? 3n,
      nodeRid: options.coordinatorNodeRid ?? sourceNodeRid,
      nodeGeneration: options.coordinatorNodeGeneration ?? 2n,
      expectedAuthorityStoreVersion: options.expectedAuthorityStoreVersion ?? 'store-v17'
    },
    senderRole: 'source',
    actor: {
      actor: {
        actorId,
        generation: options.actorGeneration ?? 5n,
        nodeRid: sourceNodeRid
      },
      targetNodeGeneration: options.sourceNodeGeneration ?? 2n,
      authorityOwnerGeneration: options.authorityOwnerGeneration ?? 11n,
      ownerLeaseGeneration: options.ownerLeaseGeneration ?? 13n
    },
    session: {
      sessionOwnerNodeRid: options.sessionOwnerNodeRid ?? 'session-owner',
      sessionOwnerNodeGeneration: options.sessionOwnerNodeGeneration ?? 4n,
      sessionOwnerId: options.sessionOwnerId ?? 'session-owner-id',
      sessionOwnerLeaseGeneration: options.sessionOwnerLeaseGeneration ?? 8n,
      sessionRid: options.sessionRid ?? 'session',
      bindingGeneration: options.bindingGeneration ?? 6n
    }
  };
}

function serviceSessionRelocationRoute(seal, options = {}) {
  const action = options.action ?? 'commit';
  return {
    relocation: seal.relocation,
    coordinator: seal.coordinator,
    senderRole: action === 'commit' ? 'target' : 'source',
    actor:
      action === 'commit'
        ? {
            ...seal.actor.actor,
            nodeRid: options.targetNodeRid ?? 'target'
          }
        : seal.actor.actor,
    session: seal.session,
    route:
      action === 'commit'
        ? {
            action,
            previousAuthorityOwnerGeneration:
              options.previousAuthorityOwnerGeneration ?? seal.actor.authorityOwnerGeneration,
            targetAuthorityOwnerGeneration:
              options.targetAuthorityOwnerGeneration ?? seal.actor.authorityOwnerGeneration + 1n,
            targetOwnerLeaseGeneration: options.targetOwnerLeaseGeneration ?? 14n,
            targetNodeRid: options.targetNodeRid ?? 'target',
            targetNodeGeneration: options.targetNodeGeneration ?? 4n
          }
        : {
            action,
            currentAuthorityOwnerGeneration:
              options.currentAuthorityOwnerGeneration ?? seal.actor.authorityOwnerGeneration
          }
  };
}

function serviceSessionSealKey(seal) {
  return serviceStatefulWire.serviceSessionRelocationIdentityKey(seal);
}

function serviceRelayDispatchHeader(packetName) {
  return {
    kind: connector.ZlinkStreamMessageKind.Send,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    name: packetName,
    metadata: connector.ZlinkStreamMetadataMap.empty
  };
}

function serviceRelayMessage(json) {
  return framework.ZLinkMessage.fromEncoded(
    framework.ZLinkEncodedPayload.from(new TextEncoder().encode(json))
  );
}

class FakeStreamSocket {
  constructor() {
    this.boundActors = [];
    this.unboundActors = [];
    this.boundActorSends = [];
    this.sends = [];
    this.disconnects = [];
    this.bindError = undefined;
    this.received = [];
    this.sendTimeoutMs = -1;
    this.sendHighWaterMark = 4096;
    this.maxMessageSize = 16 * 1024 * 1024;
  }

  send(...args) {
    this.sends.push(args);
    return true;
  }

  async submit(...args) {
    this.sends.push(args);
  }

  disconnectPeer(routingId) {
    this.disconnects.push(routingId);
  }

  onSendReady(handler) {
    this.sendReadyHandler = handler;
  }

  async bindActor(sessionRid, actor, timeoutMs) {
    if (this.bindError !== undefined) {
      throw this.bindError;
    }
    this.boundActors.push({ sessionRid, actor, timeoutMs });
  }

  async unbindActor(_sessionRid, actorId) {
    this.unboundActors.push(actorId);
  }

  sendBoundActor(sessionRid, actorId, parts, flags) {
    this.boundActorSends.push({ sessionRid, actorId, parts, flags });
    return true;
  }

  recvPacket(packet) {
    const received = this.received.shift();
    if (received === undefined) return false;
    packet.fill(received);
    return true;
  }

  emitFrame(routingId, header, payload) {
    this.received.push({
      routingId,
      header: zlink.Message.from(bytesOf(header)),
      body: zlink.Message.from(bytesOf(payload))
    });
  }

  async dispose() {}
}

class FakeStreamPacket {
  constructor() {
    this.current = undefined;
  }

  get routingId() {
    return this.current?.routingId ?? null;
  }
  get header() {
    return this.current?.header ?? null;
  }
  get body() {
    return this.current?.body ?? null;
  }

  fill(received) {
    this.close();
    this.current = received;
  }

  close() {
    const current = this.current;
    this.current = undefined;
    current?.header?.close();
    current?.body?.close();
  }
}

class FakeSpotNode {
  constructor(routingId) {
    this.routingId = routingId;
    this.remoteSessionBinds = [];
  }

  bindRemoteActorSession(actor, sourceNodeRid, sourceSessionRid) {
    this.remoteSessionBinds.push({ actor, sourceNodeRid, sourceSessionRid });
  }

  status() {
    return { routingId: zlink.RoutingId.from(this.routingId) };
  }
}

test('bound push distinguishes an absent binding from an unresolved router target', async () => {
  const { host, meshRuntime } = createMeshHost({
    registration: framework.createFrameworkRegistration()
  });
  const actor = { actorId: 'actor-unresolved-session', nodeRid: 'actor-node', generation: 1n };
  let binding;
  meshRuntime.primaryMeshNode = { actorSessionBinding: () => binding };
  const options = host.createActorManagerOptions();
  const state = new framework.ZLinkActorRuntimeState(
    actor.actorId, undefined, undefined, options.projectBoundSession
  );
  state.setNativeActorRef(actor);
  host.setActorManager({ getState: () => state });

  const bound = actorBoundSession(options, state);
  const push = () => bound.send({}).packetName('Push').submit();
  await assert.rejects(push(), { kind: framework.ZLinkFrameworkErrorKind.InvalidOperation });
  binding = {
    actor,
    sessionOwnerNodeRid: 'session-owner',
    sessionRid: 'session',
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: 1n
  };
  await assert.rejects(push(), { kind: framework.ZLinkFrameworkErrorKind.Unavailable });
});
