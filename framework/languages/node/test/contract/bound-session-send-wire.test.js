'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const delivery = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
const { currentOrCreateFlow, runWithFlow } = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const observation = require('./fixtures/message-flow-observation.cjs')(delivery);
test.after(() => observation.close());

const net = require('node:net');
const { EventEmitter, on, once } = require('node:events');
const zlink = require('@zlink-systems/zlink');
const { encodeStreamWireFrame } = require('@zlink-systems/stream-wire');
const { RequestResult } = zlink;
const framework = require('../../packages/framework/dist/internal');
const { ZLinkNodeBackendAdapterFactory } = require('../../packages/framework/dist/runtime/backend');
const { goldenPath } = require('../../scripts/wire-paths');
const { rawMeshFixture, serviceNodeDescriptor } = require('./fixtures/raw-mesh-binding');
const { ApplicationJobQueue, resolveApplicationJobQueueConfiguration } =
  require('../../packages/framework/dist/runtime/host/application-job-queue');
const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');
const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { decodeApplicationPayloadView, encodeMultipartApplicationPayload } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const { RawServiceMeshRuntime } = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const { ZLinkNodeRawBindingPort } = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const { wrapSocket } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const { meshActorSessionNodeAdapter } = require('../../packages/framework/dist/runtime/backend/mesh-actor-session-node-adapter');
const { ZLinkNativeFallbackBoundSession } = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const statefulWire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const { ZLinkDispatchErrorReporter } = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const { ZLinkMeshCompletionTable } = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
const { registerServiceSessionBindingIngressPort } = require('../../packages/framework/dist/runtime/foundation/service-session-binding-ingress-port');
const { actorSessionBindingRuntimeOwner } = require('../../packages/framework/dist/runtime/streams/actor-session-binding-runtime-owner');
const { ZLinkStreamSessionRuntime } = require('../../packages/framework/dist/runtime/streams/stream-session-runtime');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { SubmitResult, ZLinkBackendResultError } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { ZLinkSubmitStatus } = require('../../packages/framework/dist/runtime/messaging/submission-result');
const { DefaultZLinkSessionActor } = require('../../packages/framework/dist/runtime/streams/session-context');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const { ZLinkRemoteActorPacketTargetStore } = require('../../packages/framework/dist/runtime/host/remote-actor-packet-target-store');
const { resolveActorIngress } = require('../../packages/framework/dist/runtime/spots/spot-actor-ingress-admission');

const generatedWire = require('../../packages/framework/dist/runtime/protocol/service_wire_codec.generated');


const golden = require(goldenPath('bound-session-send-v1.json'));
const actor = { actorId: 'actor-a', generation: 1n, nodeRid: 'dst' };
const expectedBindingGeneration = 5n;
const payloadFrame = encodeMultipartApplicationPayload([Buffer.from('push')], 'Push', 'application/octet-stream');

function receiver(t) {
  const descriptor = serviceNodeDescriptor('session-owner');
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const { runtime, records } = rawMeshFixture({ descriptor, applicationJobQueue: queue });
  t.mock.method(runtime.topology, 'claimIngress', () => ({
    descriptor: serviceNodeDescriptor(actor.nodeRid, { lifecycleGeneration: 2n })
  }));
  t.mock.method(runtime, 'observePeerRoute', () => ({ generation: 1n, ready: true }));
  const stateful = withTestSessionOwners(new ServiceStatefulRuntime(runtime, descriptor.nodeRoutingId, 1n));
  t.after(() => { stateful.close(); runtime.close(); });
  return {
    stateful,
    runtime,
    queue,
    async receive(parts) {
      records.push({ sourceRid: actor.nodeRid, sourceRoute: Buffer.from(actor.nodeRid),
        routeGeneration: 1n, parts, close() {} });
      return await runtime.pumpOne();
    }
  };
}

for (const vector of golden.canonical) {
  test(`record 36 mesh ingress reaches the binding decision: ${vector.name}`, async t => {
    const session = receiver(t);
    const arrivals = [];
    let arrived;
    const arrival = new Promise(resolve => { arrived = resolve; });
    t.mock.method(session.stateful, 'deliverBoundSession', (_ingress, record) => {
      arrivals.push(record);
      arrived();
      return 'application';
    });
    assert.equal(await session.receive([Buffer.from(vector.hex, 'hex'), payloadFrame]), 'application');
    await arrival;
    assert.deepEqual(arrivals, [{
      kind: 'boundSessionSend',
      actor: {
        actor,
        targetNodeGeneration: BigInt(vector.decoded.actor.targetNodeGeneration),
        authorityOwnerGeneration: BigInt(vector.decoded.actor.expectedAuthorityOwnerGeneration),
        ownerLeaseGeneration: BigInt(vector.decoded.actor.expectedOwnerLeaseGeneration)
      },
      expectedBindingGeneration,
      payload: decodeApplicationPayloadView(payloadFrame).payload,
      ...(vector.decoded.channel === undefined ? {} : { channel: Number(vector.decoded.channel) })
    }]);
  });
}

for (const vector of golden.malformed) {
  test(`record 36 mesh ingress rejects malformed head: ${vector.name}`, async t => {
    const session = receiver(t);
    const bindingDecision = t.mock.method(session.stateful, 'deliverBoundSession', () => 'application');
    assert.equal(await session.receive([Buffer.from(vector.hex, 'hex'), payloadFrame]), 'protocolError');
    assert.equal(bindingDecision.mock.callCount(), 0);
  });
}

function sender(t, runtime, routeFence, bindings = new framework.ZLinkStreamBindingRuntime()) {
  const nodeRid = runtime.topology.localDescriptor().nodeRoutingId;
  const stateful = new ServiceStatefulRuntime(runtime, nodeRid, 2n);
  stateful.setSessionOwnerDescriptors({ local: () => ({ ownerId: nodeRid, leaseGeneration: 7n }) });
  const entry = stateful.entrySpot().ref;
  const local = stateful.restoreActorAuthority(
    actor.actorId, 'Actor', actor.generation, 3n, entry.spotId, entry.generation, 1n
  );
  stateful.restoreActorSessionBinding(local.ref, 'session-owner', 'session', expectedBindingGeneration);
  if (routeFence !== undefined) stateful.rememberActorRoute(routeFence);
  const backend = new ZLinkNodeRawMeshBackend('mesh', nodeRid, {}, undefined, undefined, undefined,
    undefined, { stateful });
  const node = meshActorSessionNodeAdapter(backend);
  t.after(() => stateful.close());
  return new ZLinkNativeFallbackBoundSession({
    runtime: bindings,
    targetProvider: () => ({
      actorRef: { ...actor, objectGeneration: actor.generation, bindingGeneration: expectedBindingGeneration },
      remoteTarget: { sessionNodeRid: 'session-owner', targetNodeRid: 'session-owner' }
    }),
    nativeActorNodeProvider: () => node,
    localActorProvider: () => routeFence === undefined,
    actorId: actor.actorId,
    reportError(error) { throw error; }
  });
}

for (const vector of golden.canonical) {
  test(`Actor bound push emits the golden head: ${vector.name}`, async t => {
    const sent = [];
    const { runtime } = rawMeshFixture({
      descriptor: serviceNodeDescriptor('relay', { lifecycleGeneration: 2n })
    });
    t.after(() => runtime.close());
    t.mock.method(runtime, 'sendApplication', async (target, parts) => {
      sent.push({ target, parts });
      return true;
    });
    // The golden lease is the routed Actor's lease, distinct from this node's lease
    // and from the local native Actor fence's lifecycle-based fallback.
    const session = sender(t, runtime, {
      actor,
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 3n,
      ownerLeaseGeneration: 4n
    });
    const call = session.send({ value: 'push' }).packetName('Push');
    if (vector.decoded.channel !== undefined) call.unreliable(Number(vector.decoded.channel));
    await call.submit();
    assert.equal(sent.length, 1);
    assert.equal(sent[0].target, 'session-owner');
    assert.equal(sent[0].parts.length, 2);
    assert.equal(Buffer.from(sent[0].parts[0]).toString('hex'), vector.hex);
  });
}

test('record 36 without a connection to the Session owner completes with Unavailable like the reliable path', async t => {
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  const submitSend = t.mock.fn(() => ({ result: SubmitResult.Ok }));
  const { runtime } = rawMeshFixture({
    descriptor: serviceNodeDescriptor(actor.nodeRid, { lifecycleGeneration: 2n })
  }, { submitSend });
  t.after(() => runtime.close());
  t.mock.method(runtime, 'isPeerRouteReady', () => false);
  const session = sender(t, runtime);
  await assert.rejects(
    session.send({ value: 'push' }).packetName('Push').unreliable(0).submit(),
    { kind: ZLinkFrameworkErrorKind.Unavailable }
  );
  await assert.rejects(
    session.send({ value: 'push' }).packetName('Push').submit(),
    { kind: ZLinkFrameworkErrorKind.Unavailable }
  );
  assert.equal(submitSend.mock.callCount(), 0);
});

test('record 36 without an Actor route fence rejects like the reliable path with InvalidOperation and sends nothing', async t => {
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  const submitSend = t.mock.fn(() => ({ result: SubmitResult.Ok }));
  const { runtime } = rawMeshFixture({
    descriptor: serviceNodeDescriptor('relay', { lifecycleGeneration: 2n })
  }, { submitSend });
  t.after(() => runtime.close());
  t.mock.method(runtime, 'isPeerRouteReady', () => true);
  const session = sender(t, runtime);
  await assert.rejects(
    session.send({ value: 'push' }).packetName('Push').unreliable(0).submit(),
    { kind: ZLinkFrameworkErrorKind.InvalidOperation }
  );
  await assert.rejects(
    session.send({ value: 'push' }).packetName('Push').submit(),
    { kind: ZLinkFrameworkErrorKind.InvalidOperation }
  );
  assert.equal(submitSend.mock.callCount(), 0);
});

test('record 36 losing an accepted route before Core admission completes with Unavailable', async t => {
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  const deferred = require('./helpers/deferred.cjs');
  const admission = deferred();
  const submitSend = t.mock.fn(() => ({
    result: SubmitResult.Backpressured,
    admitted: admission.promise.then(() => {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotFound, undefined, { phase: 'completion' });
    })
  }));
  const { runtime } = rawMeshFixture({
    descriptor: serviceNodeDescriptor(actor.nodeRid, { lifecycleGeneration: 2n })
  }, { submitSend });
  t.after(() => runtime.close());
  let routeReady = true;
  t.mock.method(runtime, 'isPeerRouteReady', () => routeReady);
  const submission = sender(t, runtime).send({ value: 'push' }).packetName('Push').unreliable(0).submit();
  assert.equal(submitSend.mock.callCount(), 1);
  const completion = assert.rejects(submission, { kind: ZLinkFrameworkErrorKind.Unavailable });
  routeReady = false;
  admission.resolve();
  await completion;
});

test('record 36 passes the generated frame array directly to mesh transport', async t => {
  const { runtime } = rawMeshFixture({
    descriptor: serviceNodeDescriptor(actor.nodeRid, { lifecycleGeneration: 2n })
  });
  t.after(() => runtime.close());
  const encoder = t.mock.method(generatedWire, 'encodeBoundSessionSendCommand');
  const transmit = t.mock.method(runtime, 'sendApplication', () => true);

  await sender(t, runtime).send({ value: 'push' }).packetName('Push').unreliable(0).submit();

  assert.equal(encoder.mock.callCount(), 1);
  assert.equal(transmit.mock.callCount(), 1);
  assert.equal(transmit.mock.calls[0].arguments[1], encoder.mock.calls[0].result,
    'the send allocates zero frame-map callbacks, replacement arrays or Buffer views');
});

test('record 36 rejects compressed unreliable STREAM before binding FIFO admission', async t => {
  const compressed = streamProtocol.encodeStreamFrame({
    kind: streamProtocol.ZLinkStreamMessageKind.Send,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.PayloadCompressed,
    name: 'Push',
    metadata: new Map()
  }, Buffer.from('compressed'));
  const unreliableRecord = [
    Buffer.from(golden.canonical.find(vector => vector.decoded.channel !== undefined).hex, 'hex'),
    encodeMultipartApplicationPayload([compressed], 'Push', 'application/octet-stream')
  ];
  const session = receiver(t);
  const protocolError = t.mock.method(session.runtime, 'reportProtocolError');
  let streamSubmissions = 0;
  await boundReceiver(t, {
    send() {
      return { message: () => ({ submit: () => {
        streamSubmissions++;
        return { admitted: Promise.resolve() };
      } }) };
    },
    async submit() { streamSubmissions++; }
  }, session);
  streamSubmissions = 0;

  assert.equal(await session.receive(unreliableRecord), 'protocolError');
  assert.equal(protocolError.mock.callCount(), 1);
  assert.equal(streamSubmissions, 0);
  assert.equal(session.queue.snapshot().queuedApplicationJobs, 0n);

  const trustedRecord = [
    Buffer.from(golden.canonical[0].hex, 'hex'),
    encodeMultipartApplicationPayload([compressed], 'Push', 'application/octet-stream')
  ];
  assert.equal(await session.receive(trustedRecord), 'application');
  assert.equal(streamSubmissions, 1);
});

test('record 36 rejects a reliable push with more than one STREAM frame', async t => {
  const session = receiver(t);
  const write = t.mock.fn(() => Promise.resolve());
  await boundReceiver(t, {
    send() { return { message() { return this; }, submit: () => ({ admitted: write() }) }; },
    async submit() {}
  }, session);
  const head = Buffer.from(golden.canonical[0].hex, 'hex');
  const frame = streamProtocol.encodeStreamFrame({
    kind: streamProtocol.ZLinkStreamMessageKind.Send, codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: 0, name: 'Push', metadata: new Map()
  }, Buffer.from('{}'));
  const parts = encodeMultipartApplicationPayload([frame, frame], 'Push', 'application/octet-stream');
  assert.equal(await session.receive([head, parts]), 'protocolError');
  assert.equal(write.mock.callCount(), 0);
});

for (const exit of ['runtime close', 'STREAM close', 'unbind', 'binding replacement', 'peer disconnect']) {
  const name = exit === 'peer disconnect'
    ? 'a queued unreliable bound push reports Unavailable after the TCP peer disconnects'
    : `a queued unreliable bound push settles on ${exit} while the active write is pending`;
  test(name, { timeout: 5000 }, async t => {
    const session = receiver(t);
    const write = t.mock.fn(() => true);
    const peer = exit === 'peer disconnect' ? tcpBoundPushPeer(t, write) : undefined;
    if (peer !== undefined) session.bindingRuntime = peer.bindingRuntime;
    const { context, bindingRuntime, service } = await boundReceiver(t, peer?.socket ?? {
      async submit() {},
      sendUnreliable: write
    }, session, undefined, peer?.createSession);
    if (peer === undefined) context.stream.updateAddresses('udp://127.0.0.1:1', 'peer');
    const binding = context.stream.actorBinding(actor.actorId);
    const capture = session.stateful.captureSessionSubmission(binding);
    let release;
    const blocked = new Promise(resolve => { release = resolve; });
    const activeEntered = Promise.withResolvers();
    const active = capture(() => {
      activeEntered.resolve();
      return blocked;
    });
    await activeEntered.promise;
    let enqueued;
    const queued = new Promise(resolve => { enqueued = resolve; });
    const enqueue = session.stateful.enqueueSessionDelivery.bind(session.stateful);
    t.mock.method(session.stateful, 'enqueueSessionDelivery', (delivery, submit) => {
      const result = enqueue(delivery, submit);
      enqueued();
      return result;
    });
    const { DefaultZLinkBoundSessionSendCall } = require('../../packages/framework/dist/runtime/streams/session-calls');
    const call = new DefaultZLinkBoundSessionSendCall(bindingRuntime, actor.actorId, {});
    let settlements = 0;
    const terminal = call.packetName('Push').unreliable(0).submit().then(
      () => { settlements++; return 'submitted'; },
      error => { settlements++; return error.kind; }
    );
    let timer;
    try {
      await queued;
      assert.equal(settlements, 0);
      if (exit === 'runtime close') session.stateful.close();
      else if (exit === 'STREAM close') service.close();
      else if (exit === 'unbind') {
        const result = await session.stateful.unbindSession('session', actor, binding.bindingGeneration, 1000).promise;
        assert.equal(result.terminalResult, RequestResult.Ok);
      } else if (peer !== undefined) {
        await peer.disconnect();
        assert.equal(context.stream.shutdownTransportClosed, true);
        release();
      } else {
        const result = await session.stateful.bindSession(
          'replacement', actor, 1000, async () => SubmitResult.Ok
        ).promise;
        assert.equal(result.terminalResult, RequestResult.Ok);
        assert.equal(session.stateful.captureSessionSubmission(binding), undefined);
      }
      const outcome = await Promise.race([terminal, new Promise(resolve => {
        timer = setTimeout(() => resolve('timed out waiting for queued completion'), 250);
      })]);
      const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
      const closing = exit === 'runtime close' || exit === 'STREAM close';
      assert.equal(outcome, closing
        ? ZLinkFrameworkErrorKind.ShuttingDown
        : ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(settlements, 1);
      assert.equal(write.mock.callCount(), 0);
    } finally {
      clearTimeout(timer);
      release();
      await active;
      await terminal;
    }
    assert.equal(settlements, 1);
    assert.equal(write.mock.callCount(), 0);
  });
}

test('a reliable STREAM submit that reaches Core does not fall back after NotFound', async t => {
  const session = receiver(t);
  const write = t.mock.fn(async () => {});
  const { bindingRuntime } = await boundReceiver(t, { submit: write }, session);
  write.mock.resetCalls();
  write.mock.mockImplementation(async () => {
    throw new ZLinkBackendResultError('submit', SubmitResult.NotFound, undefined, { phase: 'submit' });
  });
  const nativeSubmit = t.mock.fn(async () => ({ status: ZLinkSubmitStatus.Submitted }));
  const bound = new ZLinkNativeFallbackBoundSession({
    runtime: bindingRuntime,
    targetProvider: () => ({ actorRef: {
      ...actor, objectGeneration: actor.generation, bindingGeneration: expectedBindingGeneration
    } }),
    nativeActorNodeProvider: () => ({ sendActorBoundSession: nativeSubmit }),
    actorId: actor.actorId
  });
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  await assert.rejects(bound.send({}).packetName('Push').submit(), {
    kind: ZLinkFrameworkErrorKind.NotFound
  });
  assert.equal(write.mock.callCount(), 1);
  assert.equal(nativeSubmit.mock.callCount(), 0);
});

test('a reliable native binding without a native node reports Unavailable without relaying', async t => {
  const runtime = new framework.ZLinkStreamBindingRuntime();
  const relay = t.mock.method(runtime, 'sendBoundSession', async () => ({
    status: ZLinkSubmitStatus.Submitted
  }));
  const bound = new ZLinkNativeFallbackBoundSession({
    runtime,
    targetProvider: () => ({
      actorRef: { ...actor, objectGeneration: actor.generation, bindingGeneration: expectedBindingGeneration }
    }),
    nativeActorNodeProvider: () => undefined,
    actorId: actor.actorId
  });

  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  await assert.rejects(bound.send({}).packetName('Push').submit(), {
    kind: ZLinkFrameworkErrorKind.Unavailable
  });
  assert.equal(relay.mock.callCount(), 0);
});

test('same-node native binding without a Session delivery reports Unavailable', async t => {
  const descriptor = serviceNodeDescriptor(actor.nodeRid, { lifecycleGeneration: 2n });
  const { runtime } = rawMeshFixture({ descriptor });
  const stateful = new ServiceStatefulRuntime(runtime, actor.nodeRid, 2n);
  t.after(() => { stateful.close(); runtime.close(); });
  const spot = stateful.entrySpot().ref;
  const local = stateful.restoreActorAuthority(
    actor.actorId, 'Actor', actor.generation, 3n, spot.spotId, spot.generation, 1n
  );
  stateful.restoreActorSessionBinding(local.ref, actor.nodeRid, 'unpublished', expectedBindingGeneration);
  const mesh = new ZLinkNodeRawMeshBackend(
    'mesh', actor.nodeRid, {}, undefined, undefined, undefined, undefined, { stateful }
  );
  const node = meshActorSessionNodeAdapter(mesh);
  const nativeSubmit = t.mock.method(node, 'sendActorBoundSession');
  const bound = new ZLinkNativeFallbackBoundSession({
    runtime: new framework.ZLinkStreamBindingRuntime(),
    targetProvider: () => ({
      actorRef: { ...actor, objectGeneration: actor.generation, bindingGeneration: expectedBindingGeneration },
      remoteTarget: { sessionNodeRid: actor.nodeRid, targetNodeRid: actor.nodeRid }
    }),
    nativeActorNodeProvider: () => node,
    localActorProvider: () => true,
    actorId: actor.actorId
  });
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  const send = () => bound.send({}).packetName('Push');
  await assert.rejects(send().submit(), { kind: ZLinkFrameworkErrorKind.Unavailable });
  await assert.rejects(send().unreliable(0).submit(), { kind: ZLinkFrameworkErrorKind.Unavailable });
  assert.equal(nativeSubmit.mock.callCount(), 1);
});

function tcpBoundPushPeer(t, write) {
  const factory = new ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const adapter = factory.createStreamAdapter();
  const socket = adapter.createStreamSocket(context);
  const monitor = factory.createMonitoringAdapter().openSocketMonitor(socket);
  t.mock.method(socket, 'sendUnreliable', write);
  socket.bind('tcp://127.0.0.1:*');

  const connected = Promise.withResolvers();
  const retired = Promise.withResolvers();
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    notifyDisconnected: () => retired.resolve()
  });
  let client;
  let runtime;
  t.after(async () => {
    client?.destroy();
    await runtime?.dispose();
    await monitor.dispose();
    await socket.dispose();
    await context.dispose();
  });

  return {
    socket,
    bindingRuntime,
    async createSession(service, completions) {
      runtime = new framework.ZLinkStreamSessionNodeRuntime({
        socket,
        monitor,
        readablePoller: adapter.createReadablePoller(socket),
        createPacket: () => adapter.createStreamPacket(),
        applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
        nativeSessionService: service,
        meshCompletions: completions,
        bindingRuntime,
        sessionFactory: (sessionContext) => ({
          context: sessionContext,
          onConnected: () => connected.resolve(sessionContext)
        })
      });
      runtime.start();
      const port = Number(socket.lastEndpoint.split(':').pop());
      client = net.createConnection({ host: '127.0.0.1', port });
      client.resume();
      await once(client, 'connect');
      return await connected.promise;
    },
    async disconnect() {
      client.end();
      await retired.promise;
    }
  };
}

async function boundReceiver(t, socket, session = receiver(t), sessionRid = 'session', createSession) {
  t.mock.method(session.runtime, 'requestService', async (_target, [request]) => {
    const bind = statefulWire.decodeStatefulHeader(request);
    const tail = bind.binding.state === 'tombstone' ? undefined : {
      kind: 'streamBind',
      bindingGeneration: expectedBindingGeneration,
      authorityOwnerGeneration: 3n
    };
    return [statefulWire.encodeStatefulReply(bind.correlation, RequestResult.Ok, 0, tail)];
  });
  session.stateful.rememberActorRoute({
    actor, targetNodeGeneration: 2n, authorityOwnerGeneration: 3n, ownerLeaseGeneration: 4n
  });
  const mesh = new ZLinkNodeRawMeshBackend('mesh', 'session-owner', {}, undefined, undefined,
    undefined, undefined, { stateful: session.stateful });
  const completions = new ZLinkMeshCompletionTable();
  mesh.setCompletionHandler((terminal, materialize) => completions.complete(terminal, materialize));
  const service = mesh.createStreamSessionService(socket);
  service.start();
  t.after(() => { service.close(); completions.dispose(); });
  const bindingRuntime = session.bindingRuntime ?? new framework.ZLinkStreamBindingRuntime();
  const context = createSession === undefined
    ? bindingRuntime.createSessionContext(
      new framework.ZLinkManagedStream(socket, sessionRid, undefined, service, completions)
    )
    : await createSession(service, completions);
  const { stream } = context;
  const actorRef = { ...actor, meshName: 'mesh', objectGeneration: actor.generation };
  registerServiceSessionBindingIngressPort(service, actorSessionBindingRuntimeOwner(bindingRuntime));
  await stream.bindActor(actorRef, 1000);
  const sessionActor = new DefaultZLinkSessionActor(bindingRuntime, {
    ...actorRef,
    bindingGeneration: expectedBindingGeneration,
    ownershipGeneration: 3n,
    ownerLeaseGeneration: 4n
  }, 'token');
  await bindingRuntime.routes.bind(context, sessionActor, 'token', undefined, stream.actorBindingRoutingId);
  return { context, bindingRuntime, service };
}

for (const vector of golden.canonical.slice(0, 2)) {
  test(`record 36 rejects a malformed inner STREAM frame: ${vector.name}`, async t => {
    const session = receiver(t);
    const protocolError = t.mock.method(session.runtime, 'reportProtocolError');
    await boundReceiver(t, {
      send() { return { message: () => assert.fail('Malformed frame reached reliable transport') }; },
      async submit() {}
    }, session);

    // The application envelope and multipart are valid. Only the STREAM prefix is truncated.
    assert.equal(await session.receive([Buffer.from(vector.hex, 'hex'), payloadFrame]), 'protocolError');
    assert.equal(protocolError.mock.callCount(), 1);
    assert.equal(session.queue.snapshot().queuedApplicationJobs, 0n);
  });
}

function record36Push() {
  const frame = streamProtocol.encodeStreamFrame({
    kind: streamProtocol.ZLinkStreamMessageKind.Send,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: 0,
    name: 'Push',
    metadata: new Map()
  }, Buffer.from('{"push":true}'));
  return [
    Buffer.from(golden.canonical[0].hex, 'hex'),
    encodeMultipartApplicationPayload([frame], 'Push', 'application/octet-stream')
  ];
}

async function orderedReceiver(t, admit = () => Promise.resolve()) {
  const session = receiver(t);
  const headers = [];
  const { context, bindingRuntime } = await boundReceiver(t, {
    send() {
      return {
        message(frame) {
          headers.push(streamProtocol.decodeStreamHeader(streamProtocol.decodeStreamFrame(frame).header));
          return { submit: () => ({ admitted: admit(frame) }) };
        }
      };
    },
    async submit(_rid, frame) {
      headers.push(streamProtocol.decodeStreamHeader(streamProtocol.decodeStreamFrame(frame.data()).header));
    }
  }, session);
  const slot = (await bindingRuntime.routes.route(actor.actorId)).actorSlot;
  headers.length = 0;
  return {
    headers,
    slot,
    push: () => session.receive(record36Push()),
    unbind: () => bindingRuntime.routes.unbind(actor.actorId, context, 'token'),
    route: () => bindingRuntime.routes.route(actor.actorId)
  };
}

test('record 36 submits a slotted push before concurrent unbound', { timeout: 5000 }, async t => {
  let unbind;
  const session = await orderedReceiver(t, () => {
    unbind = session.unbind();
    return Promise.resolve();
  });
  assert.equal(await session.push(), 'application');
  await unbind;
  assert.deepEqual(session.headers.map(header => header.name), ['Push', '$zlink.actor.unbound']);
  assert.equal(session.headers[0].actorSlot, session.slot);
});

test('record 36 rejects the old slot if unbind wins admission', { timeout: 5000 }, async t => {
  const session = await orderedReceiver(t);
  const unbind = session.unbind();
  assert.equal(await session.push(), 'dropped');
  await unbind;
  assert.deepEqual(session.headers.map(header => header.name), ['$zlink.actor.unbound']);
});

test('record 36 releases the binding lane and retains the frame during transport admission', { timeout: 5000 }, async t => {
  let started;
  let complete;
  const entered = new Promise(resolve => { started = resolve; });
  const completion = new Promise(resolve => { complete = resolve; });
  const session = await orderedReceiver(t, frame => { started(frame); return completion; });
  let settled = false;
  const push = session.push().finally(() => { settled = true; });
  try {
    const frame = await Promise.race([entered, push.then(() => assert.fail('push skipped transport'))]);
    await session.unbind();
    assert.equal(await session.route(), undefined);
    assert.equal(settled, false);
    assert.equal(session.headers[0].actorSlot, session.slot);
    assert.equal(session.headers[1].name, '$zlink.actor.unbound');
    assert.equal(Buffer.from(streamProtocol.decodeStreamFrame(frame).payload).toString(), '{"push":true}');
  } finally {
    complete();
    assert.equal(await push, 'application');
  }
});

function startMesh(t, nodeRid, lifecycleGeneration, queue, onProtocolError) {
  const runtime = new RawServiceMeshRuntime({
    descriptor: serviceNodeDescriptor(nodeRid, {
      lifecycleGeneration,
      advertisedEndpoint: 'tcp://127.0.0.1:0'
    }),
    bindingPort: new ZLinkNodeRawBindingPort(),
    applicationJobQueue: queue,
    onProtocolError
  });
  runtime.start();
  t.after(() => runtime.close());
  return runtime;
}

function attachPump(runtime, onError) {
  let pending = Promise.resolve();
  function ready(receive, route, connect) {
    pending = pending.then(async () => {
      let more = await runtime.pumpBatch(receive, route, connect);
      while (more) more = await runtime.pumpBatch();
    });
    void pending.catch(onError);
  }
  runtime.setReadableHandler(ready);
  return ready;
}
async function connectMeshPair(t, sessionNode, actorNode, onError) {
  attachPump(sessionNode, onError);
  const wakeActor = attachPump(actorNode, onError);
  const descriptor = sessionNode.topology.localDescriptor();
  const peerDeadline = BigInt(Date.now() + 1000);
  const ready = Promise.all([
    actorNode.waitForPeerRoute('session-owner', 1n, peerDeadline, t.signal),
    sessionNode.waitForPeerRoute(actor.nodeRid, 2n, peerDeadline, t.signal)
  ]);
  actorNode.connectPeer(descriptor.advertisedEndpoint, descriptor);
  wakeActor(false, false, true);
  await ready;
}

async function openTcpSession(t) {
  const context = zlink.createContext();
  const nativeSocket = zlink.createStreamSocket(context);
  nativeSocket.options.recvMode = zlink.StreamRecvMode.Packet;
  nativeSocket.options.linger = 0;
  nativeSocket.bind('tcp://127.0.0.1:*');
  const port = Number(nativeSocket.options.lastEndpoint.split(':').pop());
  const client = net.createConnection({ host: '127.0.0.1', port });
  const packet = new zlink.StreamPacket();
  t.after(() => { client.destroy(); packet.close(); nativeSocket.close(); context.close(); });
  await once(client, 'connect');
  // A first STREAM packet identifies the TCP peer's server-assigned RID.
  const packetReady = new Promise((resolve, reject) => {
    nativeSocket.setReadableHandler(() => {
      try {
        if (nativeSocket.recvPacket(packet, zlink.RecvFlags.DontWait)) {
          nativeSocket.setReadableHandler(() => {});
          resolve();
        }
      } catch (error) {
        reject(error);
      }
    });
  });
  client.write(Buffer.from([0, 1, 0, 0, 0, 1, 0, 0]));
  await packetReady;
  const sessionRid = packet.routingId;
  assert.ok(sessionRid);
  return { nativeSocket, client, sessionRid };
}

test('remote bound pushes retain their channel and kind 6 on TCP after ConnectionReady', { timeout: 5000 }, async t => {
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const sessionNode = startMesh(t, 'session-owner', 1n, queue);
  const actorNode = startMesh(t, actor.nodeRid, 2n,
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()));
  const arrivals = new EventEmitter();
  const records = on(arrivals, 'record', { signal: t.signal });
  t.after(() => records.return());
  const ingress = sessionNode.setServiceIngress.bind(sessionNode);
  t.mock.method(sessionNode, 'setServiceIngress', (handler, accepts) => ingress(async record => {
    const result = await handler(record);
    if (record.command === statefulWire.M6bServiceWireCommand.boundSessionSend) {
      arrivals.emit('record', result);
    }
    return result;
  }, accepts));
  const stateful = withTestSessionOwners(new ServiceStatefulRuntime(sessionNode, 'session-owner', 1n));
  t.after(() => stateful.close());
  await connectMeshPair(t, sessionNode, actorNode, error => arrivals.emit('error', error));
  const { nativeSocket, sessionRid } = await openTcpSession(t);
  const socket = wrapSocket(nativeSocket);
  // The raw mesh service owns the native disconnect, while the managed stream owns encoding.
  Object.assign(socket, {
    send: nativeSocket.send.bind(nativeSocket),
    disconnectRid: nativeSocket.disconnectRid.bind(nativeSocket)
  });
  const disconnect = t.mock.method(socket, 'disconnectRid');
  // The CI Core release does not yet ship the byte-stream unreliable queue.
  const writeUnreliable = t.mock.method(socket, 'sendUnreliable', () => true);
  const { context, bindingRuntime } = await boundReceiver(
    t, socket, { runtime: sessionNode, stateful }, sessionRid
  );
  const source = sender(t, actorNode);
  const send = () => source.send({ value: 'push' }).packetName('Push').unreliable(0).submit();

  await send();
  assert.deepEqual((await records.next()).value, ['dropped']);
  assert.equal(disconnect.mock.callCount(), 0);
  assert.equal(writeUnreliable.mock.callCount(), 0);

  context.stream.updateAddresses(nativeSocket.options.lastEndpoint, undefined);
  await send();
  assert.deepEqual((await records.next()).value, ['application']);
  assert.equal(writeUnreliable.mock.callCount(), 1);
  const [, channel, generation, headerLength, body] = writeUnreliable.mock.calls[0].arguments;
  const route = await bindingRuntime.routes.route(actor.actorId);
  assert.equal(channel, 0);
  assert.equal(generation, context.udpBindingGenerationForSlot(route.actorSlot));
  const decoded = streamProtocol.decodeStreamHeader(body.subarray(0, headerLength));
  assert.equal(decoded.kind, streamProtocol.ZLinkStreamMessageKind.Unreliable);
  assert.equal(decoded.channel, channel);
  assert.equal(decoded.actorSlot, route.actorSlot);
  assert.equal(decoded.bindingGeneration, generation);
  assert.deepEqual(JSON.parse(Buffer.from(body.subarray(headerLength)).toString()), { value: 'push' });

  const forced = new AbortController();
  context.stream.shutdownSignal = forced.signal;
  forced.abort();
  await send();
  assert.deepEqual((await records.next()).value, ['dropped']);
  assert.equal(writeUnreliable.mock.callCount(), 1);
  assert.equal(disconnect.mock.callCount(), 0);
});

test('two Node mesh nodes submit reliable STREAM frames and UDP bound pushes', { timeout: 5000 }, async t => {
  await observation.reset();
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const protocolErrors = [];
  const sessionNode = startMesh(t, 'session-owner', 1n, queue, event => protocolErrors.push(event));
  const actorNode = startMesh(t, actor.nodeRid, 2n,
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()));
  const ingress = new EventEmitter();
  const arrivals = on(ingress, 'record', { signal: t.signal });
  t.after(() => arrivals.return());
  const setServiceIngress = sessionNode.setServiceIngress.bind(sessionNode);
  t.mock.method(sessionNode, 'setServiceIngress', handler => setServiceIngress(record => {
    const result = handler(record);
    if (record.command === statefulWire.M6bServiceWireCommand.boundSessionSend) {
      // Observe after the mesh has reported protocol errors and released the record.
      void Promise.resolve(result).then(
        finished => setImmediate(() => ingress.emit('record', finished)),
        error => ingress.emit('error', error)
      );
    }
    return result;
  }));
  const stateful = withTestSessionOwners(new ServiceStatefulRuntime(sessionNode, 'session-owner', 1n));
  t.after(() => stateful.close());

  async function receivePush() {
    return (await arrivals.next()).value[0];
  }

  await connectMeshPair(t, sessionNode, actorNode, error => ingress.emit('error', error));

  const { nativeSocket, client, sessionRid } = await openTcpSession(t);
  const mesh = new ZLinkNodeRawMeshBackend('mesh', 'session-owner', {}, undefined, undefined,
    undefined, undefined, { stateful: stateful });
  const fence = {
    actor,
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  stateful.rememberActorRoute(fence);
  let bindingGeneration = expectedBindingGeneration;
  t.mock.method(sessionNode, 'requestService', async (_target, parts) => {
    const bind = statefulWire.decodeStatefulHeader(parts[0]);
    assert.equal(bind.kind, 'boundSessionBind');
    return [statefulWire.encodeStatefulReply(bind.correlation, RequestResult.Ok, 0, {
      kind: 'streamBind',
      bindingGeneration,
      authorityOwnerGeneration: 3n
    })];
  });

  const submissions = [];
  const completions = new ZLinkMeshCompletionTable();
  mesh.setCompletionHandler((terminal, materialize) => completions.complete(terminal, materialize));
  const service = mesh.createStreamSessionService(nativeSocket);
  service.start();
  t.after(() => { service.close(); completions.dispose(); });
  const socket = wrapSocket(nativeSocket);
  // Keep real TCP for mesh ingress and reliable data. Observe the unreliable
  // datagram at the STREAM socket boundary, with the slot controls in order.
  const controls = [];
  t.mock.method(socket, 'submit', async (_rid, message) => {
    const { header, payload } = streamProtocol.decodeStreamFrame(message.data());
    controls.push({ name: streamProtocol.decodeStreamHeader(header).name, payload });
  });
  t.mock.method(socket, 'sendUnreliable', (rid, channel, generation, headerLength, body) => {
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
    if (channel === 10) throw new ZLinkBackendResultError('submit', SubmitResult.Backpressured);
    if (channel === 11) throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
    submissions.push({
      rid, channel, generation, headerLength, body: Buffer.from(body),
      part: encodeStreamWireFrame(body.subarray(0, headerLength), body.subarray(headerLength))
    });
    return true;
  });
  const stream = new framework.ZLinkManagedStream(socket, sessionRid, undefined, service, completions);
  stream.updateAddresses('udp://127.0.0.1:1', 'peer');
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime();
  const sessionContext = bindingRuntime.createSessionContext(stream);
  const actorRef = { ...actor, meshName: 'mesh', objectGeneration: actor.generation };
  registerServiceSessionBindingIngressPort(service, actorSessionBindingRuntimeOwner(bindingRuntime));
  await stream.bindActor(actorRef, 1000);
  await bindingRuntime.routes.bind(sessionContext, { actorId: actor.actorId, ref: actorRef }, 'first',
    undefined, sessionRid);

  const transportFrames = [];
  let received = Buffer.alloc(0);
  client.on('data', chunk => {
    received = Buffer.concat([received, chunk]);
    if (received.length < 6) return;
    const length = 6 + received.readUInt16BE(0) + received.readUInt32BE(2);
    if (received.length >= length) transportFrames.push(received);
  });
  const clientFrame = once(client, 'data');
  // The default Errors configuration emits refusals and submission failures.
  stateful.setDispatchErrorReporter(new ZLinkDispatchErrorReporter(), 'mesh');
  const events = () => observation.telemetryRecords.map(record => record.attributes)
    .filter(attributes => attributes.actor_id === actor.actorId);
  const rawSend = t.mock.method(actorNode, 'sendApplication');
  const source = sender(t, actorNode);
  await source.send({ value: 'push' }).packetName('Push').metadata('seq', '1').submit();
  assert.equal(rawSend.mock.callCount(), 1);
  const [, parts] = rawSend.mock.calls[0].arguments;
  assert.equal(statefulWire.decodeStatefulHeader(...parts).actor.ownerLeaseGeneration, 2n);
  assert.equal(await receivePush(), 'application');

  let enterQueue;
  const queued = new Promise(resolve => { enterQueue = resolve; });
  let startDelivery;
  const waiting = new Promise(resolve => { startDelivery = resolve; });
  const enqueue = stateful.enqueueSessionDelivery.bind(stateful);
  const blocked = t.mock.method(stateful, 'enqueueSessionDelivery', (delivery, submit) =>
    enqueue(delivery, async () => { enterQueue(); await waiting; return submit(); }));
  const flow = currentOrCreateFlow('Application');
  await runWithFlow(flow, () =>
    source.send({ value: 'push' }).packetName('Push').metadata('seq', '3').unreliable(9).submit()
  );
  const pending = receivePush();
  let following;
  try {
    await Promise.race([queued, pending]);
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
    following = service.captureSubmission(stream.actorBinding(actor.actorId))(async () => submissions.length);
  } finally {
    startDelivery();
  }
  assert.equal(await pending, 'application');
  blocked.mock.restore();
  const remote = submissions[0];
  const announced = Buffer.from(controls.find(control => control.name === '$zlink.actor.generation').payload);
  const generation = announced.readUInt16BE(3);
  await t.test('a: record 36 uses the announced UDP slot generation', () => {
    assert.notEqual(generation, 0);
    assert.equal(remote.generation, generation);
  });
  await t.test('c: remote submission completes inside its FIFO turn before the following job', async () => {
    assert.equal(await following, 1);
    assert.equal(remote.generation, generation);
  });
  const local = await runWithFlow(flow, () => bindingRuntime.submitLocalBoundSession(
    actor.actorId, { value: 'push' }, 'Push', new Map([['seq', '3']]), undefined, 9
  ));
  await t.test('d: local push and record 36 pass identical arguments to the socket', () => {
    assert.equal(local.status, ZLinkSubmitStatus.Submitted);
    assert.deepEqual(submissions[1], remote);
  });
  await source.send({ value: 'push' }).packetName('Push').unreliable(10).submit();
  assert.equal(await receivePush(), 'dropped');
  assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
  await clientFrame;
  // STREAM TCP may split the frame across data events.
  while (transportFrames.length === 0) await once(client, 'data');
  assert.equal(transportFrames.length, 1);

  for (const vector of golden.canonical) {
    const head = Buffer.from(vector.hex, 'hex');
    head.writeBigUInt64BE(expectedBindingGeneration + 1n, 49);
    assert.equal(await actorNode.sendApplication('session-owner', [head, payloadFrame]), true);
    assert.equal(await receivePush(), 'dropped');
  }
  await observation.observed();
  const beforeMalformed = events().length;
  const malformed = Buffer.from(payloadFrame);
  malformed.writeUInt32BE(5, malformed.length - 8); // The inner part has only four bytes.
  assert.equal(await actorNode.sendApplication('session-owner', [
    Buffer.from(golden.canonical[0].hex, 'hex'), malformed
  ]), true);
  assert.equal(await receivePush(), 'protocolError');
  assert.equal(protocolErrors.length, 1);
  await observation.observed();
  const drops = events();
  assert.equal(drops.length - beforeMalformed + protocolErrors.length, 1, 'malformed ingress is reported once');
  assert.equal(await actorNode.sendApplication('session-owner', [
    Buffer.from(golden.canonical[1].hex, 'hex'),
    encodeMultipartApplicationPayload([submissions[0].part, Buffer.from('extra')], 'Push', 'application/octet-stream')
  ]), true);
  assert.equal(await receivePush(), 'protocolError');
  await observation.observed();
  assert.equal(events().length, beforeMalformed);
  assert.equal(protocolErrors.length, 2);
  const rejectionFields = drops.map(drop => ({
    outcome: drop.outcome,
    action: drop.action,
    reason: drop.reason,
    session: drop.stream_session_id,
    packetName: drop.packet_name
  }));
  assert.deepEqual(submissions.map(value => value.channel), [9, 9]);
  for (const [part, seq] of [[transportFrames[0], '1'], [remote.part, '3']]) {
    const decoded = streamProtocol.decodeStreamFrame(part);
    const header = streamProtocol.decodeStreamHeader(decoded.header);
    assert.equal(header.actorSlot, 1);
    assert.deepEqual(Object.fromEntries(header.metadata), { seq });
    assert.equal(header.kind, streamProtocol.ZLinkStreamMessageKind.Send);
    assert.deepEqual(JSON.parse(Buffer.from(decoded.payload).toString('utf8')), { value: 'push' });
  }

  await t.test('b: rebind drops the old record and uses the new slot for current UDP pushes', async () => {
    await bindingRuntime.routes.unbind(actor.actorId, sessionContext, 'first');
    bindingGeneration++;
    await stream.bindActor(actorRef, 1000);
    await bindingRuntime.routes.bind(sessionContext, { actorId: actor.actorId, ref: actorRef }, 'second',
      undefined, sessionRid);
    const generationControl = controls.filter(control => control.name === '$zlink.actor.generation').at(-1);
    const next = Buffer.from(generationControl.payload);
    const oldRecord = rawSend.mock.calls[1].arguments[1];
    assert.equal(await actorNode.sendApplication('session-owner', oldRecord), true);
    assert.equal(await receivePush(), 'dropped');
    assert.equal(submissions.length, 2);
    const currentHead = Buffer.from(oldRecord[0]);
    currentHead.writeBigUInt64BE(bindingGeneration, 49);
    assert.equal(await actorNode.sendApplication('session-owner', [currentHead, oldRecord[1]]), true);
    assert.equal(await receivePush(), 'application');
    const current = submissions[2];
    const header = streamProtocol.decodeStreamHeader(current.body.subarray(0, current.headerLength));
    assert.notEqual(next.readUInt16BE(1), announced.readUInt16BE(1));
    assert.equal(header.actorSlot, next.readUInt16BE(1));

    const handled = [];
    const receiver = new ZLinkStreamSessionRuntime({
      socket: {},
      bindingRuntime: new framework.ZLinkStreamBindingRuntime(),
      sessionFactory: context => ({
        context,
        async onDispatch(_dispatch, payload) { handled.push(payload.decode()); }
      })
    }, 'udp-receiver');
    receiver.enqueueConnected('udp://local', 'udp://peer');
    const receivingSession = await receiver.session;
    receivingSession.context.bindLocal({ actorId: actor.actorId }, 'first',
      announced.readUInt16BE(1), generation);
    receivingSession.context.unbindLocal(actor.actorId, 'first');
    receivingSession.context.bindLocal({ actorId: actor.actorId }, 'second',
      next.readUInt16BE(1), next.readUInt16BE(3));
    for (const [index, packet] of [remote, current].entries()) {
      const decoded = streamProtocol.decodeStreamFrame(packet.part);
      await new Promise(resolve => receiver.enqueuePacket(
        ZLinkBufferMessage.from(decoded.payload),
        streamProtocol.decodeStreamHeader(decoded.header),
        { close: resolve },
        undefined, undefined, undefined,
        { channel: packet.channel, sequence: index + 1, bindingGeneration: packet.generation }
      ));
      assert.deepEqual(handled, index === 0 ? [] : [{ value: 'push' }]);
    }
    await receiver.dispose();
  });
  assert.deepEqual(rejectionFields, ['backpressure', 'stale_target', 'stale_target', 'stale_target'].map(reason => ({
    outcome: 'dropped',
    action: 'drop',
    reason,
    session: reason === 'backpressure' ? sessionRid.toHex().toLowerCase() : undefined,
    packetName: undefined
  })));
  await t.test('unreliable peer failure uses the STREAM disconnect lifecycle', async () => {
    const disconnect = t.mock.method(nativeSocket, 'disconnectRid');
    const [oldHead, payload] = rawSend.mock.calls[1].arguments[1];
    const head = Buffer.from(oldHead);
    head.writeBigUInt64BE(bindingGeneration, 49);
    head[head.length - 1] = 11;
    // Drain the preceding rebind's stale-record drop before measuring this push.
    await observation.observed();
    const firstDrop = events().length;
    assert.equal(await actorNode.sendApplication('session-owner', [head, payload]), true);
    assert.equal(await receivePush(), 'dropped');
    await observation.observed();
    assert.equal(disconnect.mock.callCount(), 1);
    assert.equal(disconnect.mock.calls[0].arguments[0].toHex(), sessionRid.toHex());
    assert.equal(events().length - firstDrop, 1);
    assert.equal(events().at(-1).reason, 'stale_target');
    assert.equal(events().at(-1).stream_session_id, sessionRid.toHex().toLowerCase());
    assert.equal(events().at(-1).packet_name, undefined);
  });
});


test('two live mesh nodes deliver record 36 inside command 42 seal before command 44 publishes the route', { timeout: 5000 }, async t => {
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const sessionNode = startMesh(t, 'session-owner', 1n, queue);
  const actorNode = startMesh(t, actor.nodeRid, 2n,
    new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()));
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });
  const { streamBindingRuntime: bindingRuntime } = host;
  const relay = host.boundSessionRelay.boundSessions;
  t.after(() => relay.clearServiceWireSessionRelocations());
  const arrivals = new EventEmitter();
  const records = on(arrivals, 'record', { signal: t.signal });
  t.after(() => records.return());
  const owner = { ownerId: 'owner-of-session-owner', leaseGeneration: 101n };
  const command = statefulWire.M6bServiceWireCommand;
  const controls = new ZLinkHostServiceRelocationRuntime({
    meshNode: () => ({
      status: () => ({ routingId: 'session-owner', lifecycleGeneration: 1n }),
      peers: () => [{ routingId: actor.nodeRid, lifecycleGeneration: 2n }],
      isPeerRouteReady: () => true,
      async sendInfrastructureControl(target, frame) {
        return await sessionNode.sendService(String(target), [frame])
          ? SubmitResult.Ok : SubmitResult.NotConnected;
      }
    }),
    currentOwner: () => owner,
    boundSessionRelocation: {
      receiveSeal: (...args) => relay.receiveServiceWireSessionRelocationSeal(...args),
      receiveRoute: value => relay.receiveServiceWireSessionRelocationRoute(value)
    }
  });
  const setServiceIngress = sessionNode.setServiceIngress.bind(sessionNode);
  t.mock.method(sessionNode, 'setServiceIngress', (handler, accepts) => {
    setServiceIngress(async record => {
      const isControl = record.command === command.sessionRelocationSeal ||
        record.command === command.sessionRelocationRoute;
      const result = isControl
        ? await controls.tryHandleControl('mesh', {
          sourceNodeRid: record.sourceRoutingId,
          parts: record.parts.map(part => ({ data: () => part }))
        }) && 'infrastructure'
        : await handler(record);
      arrivals.emit('record', record.command, result);
      return result;
    }, value => accepts(value) || value === command.sessionRelocationSeal || value === command.sessionRelocationRoute);
  });
  const stateful = withTestSessionOwners(new ServiceStatefulRuntime(sessionNode, 'session-owner', 1n));
  t.after(() => stateful.close());
  await connectMeshPair(t, sessionNode, actorNode, error => arrivals.emit('error', error));
  const frames = [];
  const bound = await boundReceiver(t, {
    send() {
      return { message: frame => ({ submit: () => {
        frames.push(frame);
        return { admitted: Promise.resolve() };
      } }) };
    },
    async submit() {}
  }, { runtime: sessionNode, stateful, bindingRuntime });
  const boundActor = await bound.bindingRuntime.find(actor.actorId);
  const route = {
    action: 'commit', previousAuthorityOwnerGeneration: 3n, targetAuthorityOwnerGeneration: 4n,
    targetOwnerLeaseGeneration: 5n, targetNodeRid: actor.nodeRid, targetNodeGeneration: 2n
  };
  const seal = {
    targetNodeRid: actor.nodeRid,
    targetNodeGeneration: 2n,
    senderRole: 'source',
    relocation: { high: 7n, low: 9n },
    coordinator: {
      ownerId: 'actor-owner', leaseGeneration: 4n, nodeRid: actor.nodeRid, nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'snapshot-v1'
    },
    actor: { actor, targetNodeGeneration: 2n, authorityOwnerGeneration: 3n, ownerLeaseGeneration: 4n },
    session: {
      sessionOwnerNodeRid: 'session-owner', sessionOwnerNodeGeneration: 1n,
      sessionOwnerId: owner.ownerId, sessionOwnerLeaseGeneration: owner.leaseGeneration,
      sessionRid: 'session', bindingGeneration: expectedBindingGeneration
    }
  };
  const targets = new ZLinkRemoteActorPacketTargetStore({
    actorManager: () => undefined,
    streamBindingRuntime: () => bindingRuntime,
    primaryNodeRid: () => 'session-owner',
    spotRouterChannelIdForMesh: () => 'mesh'
  });
  targets.rememberActorTarget(boundActor, {
    routerChannelId: 'mesh', targetNodeRid: actor.nodeRid,
    spotId: 'old-spot', spotKind: framework.ZLinkSpotKind.User
  });
  assert.equal(targets.cachedTargetForActor(boundActor).spotId, 'old-spot');

  assert.equal(await actorNode.sendService('session-owner', [statefulWire.encodeSessionRelocationSeal(seal)]), true);
  assert.deepEqual((await records.next()).value, [42, 'infrastructure']);
  assert.equal(frames.length, 0);
  const staleWrites = [];
  const staleBindings = new framework.ZLinkStreamBindingRuntime();
  const staleStream = new framework.ZLinkManagedStream({
    async submit(_rid, message) {
      const frame = streamProtocol.decodeStreamFrame(message.data());
      const header = streamProtocol.decodeStreamHeader(frame.header);
      if (header.kind === streamProtocol.ZLinkStreamMessageKind.Send) staleWrites.push(header.name);
    }
  }, 'stale-session');
  const staleContext = staleBindings.createSessionContext(staleStream);
  await staleBindings.routes.bind(staleContext, {
    actorId: actor.actorId,
    ref: { ...actor, meshName: 'mesh', objectGeneration: actor.generation }
  }, 'stale');
  await sender(t, actorNode, undefined, staleBindings)
    .send({ marker: 'joined' }).packetName('JoinNotice').submit();
  assert.deepEqual(staleWrites, []);
  assert.deepEqual((await records.next()).value, [36, 'application']);
  assert.equal(frames.length, 1);
  const push = streamProtocol.decodeStreamFrame(frames[0]);
  assert.equal(streamProtocol.decodeStreamHeader(push.header).actorSlot, 1);
  assert.deepEqual(JSON.parse(Buffer.from(push.payload).toString()), { marker: 'joined' });
  assert.equal(targets.cachedTargetForActor(boundActor).spotId, 'old-spot');

  assert.equal(await actorNode.sendService('session-owner', [statefulWire.encodeSessionRelocationRoute({
    relocation: seal.relocation, coordinator: seal.coordinator,
    senderRole: 'target', actor, session: seal.session, route
  })]), true);
  assert.deepEqual((await records.next()).value, [44, 'infrastructure']);
  assert.equal(await bindingRuntime.find(actor.actorId), boundActor);
  assert.equal(boundActor.ref.ownershipGeneration, 4n);
  assert.equal(boundActor.ref.bindingGeneration, expectedBindingGeneration);
  assert.equal(frames.length, 1);

  // The committed tenure invalidates the old Spot hint. The new Actor owner's
  // Entry dispatch follows its current membership for the next client packet.
  const entry = targets.cachedTargetForActor(boundActor);
  assert.equal(String(entry.targetNodeRid), actor.nodeRid);
  assert.equal(entry.spotKind, framework.ZLinkSpotKind.Entry);
  const packetTargets = [];
  const delivery = { origin: 'remote', actorId: actor.actorId, parts: [], returnResponse: false };
  const admission = resolveActorIngress(delivery, false, {
    resolveActor: () => assert.fail('packet used the Entry membership'),
    membership: {
      resolveOwner: () => ({ nativeActorRef: boundActor.ref, meshName: 'mesh', spotId: 'zone-sw' }),
      async dispatchToOwner(spotId, packet) {
        assert.equal(packet, delivery);
        packetTargets.push(spotId);
      }
    }
  });
  assert.equal(admission.kind, 'follow');
  await admission.terminal;
  assert.deepEqual(packetTargets, ['zone-sw']);
});
