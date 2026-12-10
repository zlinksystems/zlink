'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const delivery = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
const observation = require('./fixtures/message-flow-observation.cjs')(delivery);
test.after(() => observation.close());

const net = require('node:net');
const { EventEmitter, on, once } = require('node:events');
const zlink = require('@zlink-systems/zlink');
const { RequestResult } = zlink;
const framework = require('../../packages/framework/dist/internal');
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
const { ZLinkSubmitStatus } = require('../../packages/framework/dist/runtime/messaging/submission-result');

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

function sender(t, runtime, routeFence) {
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
    runtime: new framework.ZLinkStreamBindingRuntime(),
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

test('two Node mesh nodes submit reliable and unreliable pushes to a TCP Session owner', { timeout: 5000 }, async t => {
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

  function attachPump(runtime) {
    let pending = Promise.resolve();
    function ready(receive, route, connect) {
      pending = pending.then(async () => {
        let more = await runtime.pumpBatch(receive, route, connect);
        while (more) more = await runtime.pumpBatch();
      });
      void pending.catch(error => ingress.emit('error', error));
    }
    runtime.setReadableHandler(ready);
    return ready;
  }
  attachPump(sessionNode);
  const wakeActor = attachPump(actorNode);
  const descriptor = sessionNode.topology.localDescriptor();
  const peerDeadline = BigInt(Date.now() + 1000);
  const ready = Promise.all([
    actorNode.waitForPeerRoute('session-owner', 1n, peerDeadline, t.signal),
    sessionNode.waitForPeerRoute(actor.nodeRid, 2n, peerDeadline, t.signal)
  ]);
  actorNode.connectPeer(descriptor.advertisedEndpoint, descriptor);
  wakeActor(false, false, true);
  await ready;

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
  const mesh = new ZLinkNodeRawMeshBackend('mesh', 'session-owner', {}, undefined, undefined,
    undefined, undefined, { stateful: stateful });
  const fence = {
    actor,
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  stateful.rememberActorRoute(fence);
  t.mock.method(sessionNode, 'requestService', async (_target, parts) => {
    const bind = statefulWire.decodeStatefulHeader(parts[0]);
    assert.equal(bind.kind, 'boundSessionBind');
    return [statefulWire.encodeStatefulReply(bind.correlation, RequestResult.Ok, 0, {
      kind: 'streamBind',
      bindingGeneration: expectedBindingGeneration,
      authorityOwnerGeneration: 3n
    })];
  });

  const submissions = [];
  const completions = new ZLinkMeshCompletionTable();
  mesh.setCompletionHandler((terminal, materialize) => completions.complete(terminal, materialize));
  const service = mesh.createStreamSessionService(nativeSocket);
  service.start();
  t.after(() => { service.close(); completions.dispose(); });
  const stream = new framework.ZLinkManagedStream(wrapSocket(nativeSocket), sessionRid, 'stream');
  t.mock.method(stream, 'submitRaw', async (part, channel) => {
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
    if (channel === 10) return { status: ZLinkSubmitStatus.Backpressured };
    submissions.push({ part: Buffer.from(part.data()), channel });
    return { status: ZLinkSubmitStatus.Submitted };
  });
  registerServiceSessionBindingIngressPort(service, {
    async actorSlot() { return 1; },
    async unreliableTarget() { return { actorSlot: 1, context: { stream } }; }
  });
  const bound = await completions.submit(() => service.bindActor(sessionRid, actor, 1000));
  assert.equal(bound.terminalResult, RequestResult.Ok);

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
  await source.send({ value: 'push' }).packetName('Push').metadata('seq', '3').unreliable(9).submit();
  const pending = receivePush();
  try {
    await Promise.race([queued, pending]);
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
  } finally {
    startDelivery();
  }
  assert.equal(await pending, 'application');
  blocked.mock.restore();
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
  assert.deepEqual(drops.map(drop => ({
    outcome: drop.outcome,
    action: drop.action,
    reason: drop.reason,
    session: drop.stream_session_id,
    packetName: drop.packet_name
  })), ['backpressure', 'stale_target', 'stale_target', 'stale_target'].map(reason => ({
    outcome: 'dropped',
    action: 'drop',
    reason,
    session: reason === 'backpressure' ? sessionRid.toHex().toLowerCase() : undefined,
    packetName: undefined
  })));
  assert.deepEqual(submissions.map(value => value.channel), [9]);
  for (const [part, seq] of [[transportFrames[0], '1'], [submissions[0].part, '3']]) {
    const decoded = streamProtocol.decodeStreamFrame(part);
    const header = streamProtocol.decodeStreamHeader(decoded.header);
    assert.equal(header.actorSlot, 1);
    assert.deepEqual(Object.fromEntries(header.metadata), { seq });
    assert.equal(header.kind, streamProtocol.ZLinkStreamMessageKind.Send);
    assert.deepEqual(JSON.parse(Buffer.from(decoded.payload).toString('utf8')), { value: 'push' });
  }
});
