'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const net = require('node:net');
const { once } = require('node:events');
const zlink = require('@zlink-systems/zlink');
const { RequestResult } = zlink;
const framework = require('../../packages/framework/dist/internal');
const { goldenPath } = require('../../scripts/wire-paths');
const { rawMeshFixture, serviceNodeDescriptor } = require('./fixtures/raw-mesh-binding');
const { ApplicationJobQueue, resolveApplicationJobQueueConfiguration } =
  require('../../packages/framework/dist/runtime/host/application-job-queue');
const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');
const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { encodeMultipartApplicationPayload } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const { wrapSocket } = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');
const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const { meshActorSessionNodeAdapter } = require('../../packages/framework/dist/runtime/backend/mesh-actor-session-node-adapter');
const { ZLinkNativeFallbackBoundSession } = require('../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const statefulWire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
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
    t.mock.method(session.stateful, 'deliverBoundSession', (_ingress, record, frame) => {
      arrivals.push({ record, frame });
      arrived();
      return 'application';
    });
    assert.equal(await session.receive([Buffer.from(vector.hex, 'hex'), payloadFrame]), 'application');
    await arrival;
    assert.deepEqual(arrivals, [{
      record: {
        kind: 'boundSessionSend',
        actor: {
          actor,
          targetNodeGeneration: BigInt(vector.decoded.actor.targetNodeGeneration),
          authorityOwnerGeneration: BigInt(vector.decoded.actor.expectedAuthorityOwnerGeneration),
          ownerLeaseGeneration: BigInt(vector.decoded.actor.expectedOwnerLeaseGeneration)
        },
        expectedBindingGeneration,
        ...(vector.decoded.channel === undefined ? {} : { channel: Number(vector.decoded.channel) })
      },
      frame: payloadFrame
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

function sender(t, sendApplication) {
  const { runtime } = rawMeshFixture({
    descriptor: serviceNodeDescriptor(actor.nodeRid, { lifecycleGeneration: 2n })
  });
  t.mock.method(runtime, 'sendApplication', sendApplication);
  const stateful = new ServiceStatefulRuntime(runtime, actor.nodeRid, 2n);
  stateful.setSessionOwnerDescriptors({ local: () => ({ ownerId: actor.nodeRid, leaseGeneration: 4n }) });
  const entry = stateful.entrySpot().ref;
  stateful.restoreActorAuthority(actor.actorId, 'Actor', actor.generation, 3n, entry.spotId, entry.generation, 1n);
  stateful.restoreActorSessionBinding(actor, 'session-owner', 'session', expectedBindingGeneration);
  const backend = new ZLinkNodeRawMeshBackend('mesh', actor.nodeRid, {}, undefined, undefined, undefined,
    undefined, { stateful });
  const node = meshActorSessionNodeAdapter(backend);
  t.after(() => { stateful.close(); runtime.close(); });
  return new ZLinkNativeFallbackBoundSession({
    runtime: new framework.ZLinkStreamBindingRuntime(),
    routedTransport: { async submitInfrastructure() { return { status: ZLinkSubmitStatus.Submitted }; } },
    targetProvider: () => ({
      actorRef: { ...actor, objectGeneration: actor.generation, bindingGeneration: expectedBindingGeneration },
      remoteTarget: { sessionNodeRid: 'session-owner', targetNodeRid: 'session-owner' }
    }),
    nativeActorNodeProvider: () => node,
    localActorProvider: () => true,
    remoteActorPacketTargetProvider: () => undefined,
    actorId: actor.actorId,
    reportError(error) { throw error; }
  });
}

for (const vector of golden.canonical) {
  test(`Actor bound push emits the golden head: ${vector.name}`, async t => {
    const sent = [];
    const session = sender(t, async (target, parts) => { sent.push({ target, parts }); return true; });
    const call = session.send({ value: 'push' }).packetName('Push');
    if (vector.decoded.channel !== undefined) call.unreliable(Number(vector.decoded.channel));
    await call.submit();
    assert.equal(sent.length, 1);
    assert.equal(sent[0].target, 'session-owner');
    assert.equal(sent[0].parts.length, 2);
    assert.equal(Buffer.from(sent[0].parts[0]).toString('hex'), vector.hex);
  });
}

test('two Node mesh endpoints submit reliable and unreliable pushes through the Session owner', { timeout: 5000 }, async t => {
  const session = receiver(t);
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
  client.write(Buffer.from([0, 1, 0, 0, 0, 1, 0, 0]));
  const deadline = performance.now() + 1000;
  while (!nativeSocket.recvPacket(packet, zlink.RecvFlags.DontWait)) {
    assert(performance.now() < deadline, 'TCP peer must publish its STREAM routing ID');
    await new Promise(resolve => setImmediate(resolve));
  }
  const sessionRid = packet.routingId;
  assert.ok(sessionRid);
  const mesh = new ZLinkNodeRawMeshBackend('mesh', 'session-owner', {}, undefined, undefined,
    undefined, undefined, { stateful: session.stateful });
  const fence = {
    actor,
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  session.stateful.rememberActorRoute(fence);
  t.mock.method(session.runtime, 'observePeerRoute', () => ({ generation: 2n, ready: true }));
  t.mock.method(session.runtime, 'requestService', async (_target, parts) => {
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
    assert.equal(session.queue.snapshot().queuedApplicationJobs, 0n);
    if (channel === 10) return { status: ZLinkSubmitStatus.Backpressured };
    submissions.push({ part: Buffer.from(part.data()), channel });
    return { status: ZLinkSubmitStatus.Submitted };
  });
  registerServiceSessionBindingIngressPort(service, {
    async actorSlot() { return 1; },
    async unreliableTarget() { return { actorSlot: 1, submit: stream.submitRaw.bind(stream) }; }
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
  const ingressResults = [];
  const source = sender(t, async (_target, parts) => {
    ingressResults.push(await session.receive(parts));
    return true;
  });
  await source.send({ value: 'push' }).packetName('Push').submit();

  let enterQueue;
  const queued = new Promise(resolve => { enterQueue = resolve; });
  let startDelivery;
  const waiting = new Promise(resolve => { startDelivery = resolve; });
  const enqueue = session.stateful.enqueueSessionDelivery.bind(session.stateful);
  const blocked = t.mock.method(session.stateful, 'enqueueSessionDelivery', (delivery, submit) =>
    enqueue(delivery, async () => { enterQueue(); await waiting; return submit(); }));
  const pending = source.send({ value: 'push' }).packetName('Push').unreliable(9).submit();
  // On the base, the JSON submit settles without entering mesh ingress.
  await Promise.race([queued, pending]);
  try {
    assert.equal(session.queue.snapshot().queuedApplicationJobs, 1n);
  } finally {
    startDelivery();
  }
  await pending;
  blocked.mock.restore();
  await source.send({ value: 'push' }).packetName('Push').unreliable(10).submit();
  assert.deepEqual(ingressResults, ['application', 'application', 'dropped']);
  assert.equal(session.queue.snapshot().queuedApplicationJobs, 0n);
  await clientFrame;
  // STREAM TCP may split the frame across data events.
  while (transportFrames.length === 0) await once(client, 'data');
  assert.equal(transportFrames.length, 1);

  for (const vector of golden.canonical) {
    const head = Buffer.from(vector.hex, 'hex');
    head.writeBigUInt64BE(expectedBindingGeneration + 1n, 49);
    assert.equal(await session.receive([head, payloadFrame]), 'dropped');
  }
  assert.deepEqual(submissions.map(value => value.channel), [9]);
  for (const part of [transportFrames[0], submissions[0].part]) {
    const decoded = streamProtocol.decodeStreamFrame(part);
    const header = streamProtocol.decodeStreamHeader(decoded.header);
    assert.equal(header.actorSlot, 1);
    assert.equal(header.kind, streamProtocol.ZLinkStreamMessageKind.Send);
    assert.deepEqual(JSON.parse(Buffer.from(decoded.payload).toString('utf8')), { value: 'push' });
  }
});
