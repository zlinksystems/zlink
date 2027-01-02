const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');
const relocationControlIngress = require('./helpers/relocation-control-ingress');
const {
  decodeServiceWireFields
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const { observeDiagnosticSubmissions } = require('./helpers/diagnostic-submissions.cjs');
const { replyFixture } = require('./helpers/relocation-reply');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const routingIds = require('../../packages/framework/dist/runtime/routing-id');
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { Message } = require('@zlink-systems/zlink');
const { createRelayMeshHost } = require('./fixtures/relay-host');
const {
  ZLinkManagedStream
} = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  ZLinkMeshCompletionTable
} = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
const {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkInternalErrorKind,
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/internal');
const {
  wireReplyFailureException
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const multipart = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} = require('../../packages/framework/dist/runtime/backend/runtime-values');

const readMaintenanceAck = (bytes) =>
  wire.projectMaintenanceReplyRelayAck(decodeServiceWireFields([bytes]).value);

function gate() {
  let enter;
  let release;
  const entered = new Promise((resolve) => { enter = resolve; });
  const blocked = new Promise((resolve) => { release = resolve; });
  return { entered, enter, blocked, release };
}

async function withDeadline(promise, label) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${label} timed out`)), 3000);
      })
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function waitUntil(predicate, label) {
  for (let attempt = 0; attempt < 100; attempt++) {
    if (predicate()) return;
    await new Promise((resolve) => setImmediate(resolve));
  }
  throw new Error(`${label} did not complete`);
}

function deliver(runtime, sourceNodeRid, frames, sourceNodeGeneration, boundSessionReservation) {
  const record = relocationControlIngress({
    sourceNodeRid,
    sourceNodeGeneration,
    parts: (Array.isArray(frames) ? frames : [frames]).map((frame) => ({
      data: () => Buffer.from(frame),
      close() {}
    }))
  });
  if (boundSessionReservation !== undefined && record.serviceIngress !== undefined) {
    record.serviceIngress.boundSessionReservation = boundSessionReservation;
  }
  return runtime.tryHandleControl('mesh', record);
}

async function fixture(
  targetRid = 'C',
  expired = false,
  sourceRid = 'A',
  flowEnabled = false,
  streamClient,
  streamSubmission
) {
  let boundSession;
  let submission;
  const requester = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      isPeerRouteReady: () => true,
      peerLifecycleGeneration: (rid) => (rid === 'B' ? 8n : undefined),
      observePeerRoute: () => ({ generation: 8n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved: () => () => {},
      requestService(_rid, parts, _timeout, admitted) {
        if (streamClient !== undefined) {
          const record = wire.decodeStatefulHeader(decodeServiceWireFields(parts).value);
          if (record.kind === 'boundSessionBind') {
            return Promise.resolve([
              wire.encodeStatefulReply(
                record.correlation,
                RequestResult.Ok,
                0,
                record.binding.state === 'active'
                  ? {
                      kind: 'streamBind',
                      bindingGeneration: record.binding.generation,
                      authorityOwnerGeneration: record.actor.authorityOwnerGeneration
                    }
                  : undefined
              )
            ]);
          }
        }
        admitted?.();
        return new Promise((reply, fail) => {
          submission = { parts, reply, fail };
        });
      }
    },
    String(sourceRid),
    7n
  );
  const header = protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 55n,
    name: 'Probe',
    metadata: new Map(),
    correlationId: 'original-A'
  });
  function startRequest() {
    const actor = { nodeRid: 'B', actorId: 'actor', generation: 1n };
    const pending = requester.requestToActor(
      actor,
      { packetName: 'Probe', contentType: 'application/json', payload: Buffer.from('{}') },
      1000,
      undefined,
      boundSession,
      undefined,
      undefined,
      {
        actor,
        targetNodeGeneration: 8n,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 3n
      }
    );
    const { parts, reply } = submission;
    return {
      pending,
      operation: wire.decodeStatefulHeader(decodeServiceWireFields(parts).value).operation,
      replyDirectly: () =>
        reply([
          wire.encodeStatefulReply(
            pending.id,
            RequestResult.Ok,
            0,
            boundSession === undefined ? undefined : { kind: 'boundSessionReplied' }
          )
        ])
    };
  }
  const stream = streamClient === undefined
    ? undefined
    : await openStream(requester, header, streamClient, streamSubmission);
  if (stream !== undefined) boundSession = stream.boundSession;
  const { pending, operation, replyDirectly } = stream ?? startRequest();
  const source = {
    ownerId: 'owner-A',
    leaseGeneration: 9n,
    nodeRid: sourceRid,
    nodeGeneration: 7n
  };
  const requesterOwner = { ownerId: source.ownerId, leaseGeneration: source.leaseGeneration };
  const coordinator = {
    ownerId: `owner-${targetRid}`,
    leaseGeneration: 4n,
    nodeRid: targetRid,
    nodeGeneration: 11n,
    expectedAuthorityStoreVersion: 'committed'
  };
  const descriptors = [source, coordinator].map((value) => ({
    ...value,
    rid: value.nodeRid,
    lifecycleGeneration: value.nodeGeneration,
    state: 1
  }));
  let liveDescriptors = async () => descriptors;
  let receiverLiveDescriptors = async () => descriptors;
  const leaseReads = [];
  const store = {
    async readOwnerLease(ownerId) {
      leaseReads.push(ownerId);
      assert.equal(ownerId, 'owner-A', 'the previous owner B must not decide terminal delivery');
      return expired
        ? { kind: 'missing' }
        : {
            kind: 'found',
            token: { ownerId, leaseGeneration: 9n },
            storeNow: new Date(0),
            leaseExpiresAt: new Date(10_000)
          };
    },
    readAuthority() {
      throw new Error('requester has no relocation authority registration');
    }
  };
  const node = {
    status: () => ({ routingId: sourceRid, lifecycleGeneration: 7n }),
    peers: () => descriptors.map((descriptor) => ({
      routingId: descriptor.rid,
      lifecycleGeneration: descriptor.lifecycleGeneration
    })),
    sendInfrastructureControl: (rid, bytes) => sendAck(rid, bytes),
    waitForSessionBindingEgress: (request) => requester.waitForSessionBindingEgress(request),
    acceptRelocatedActorTerminal: (...args) => requester.acceptRelocatedActorTerminal(...args)
  };
  const receiver = new ZLinkHostServiceRelocationRuntime({
    meshNode: () => node,
    currentOwner: () => requesterOwner,
    locationStore: () => store,
    liveDescriptors: (...args) => receiverLiveDescriptors(...args),
    actorTransfer: {
      relayCanonicalMaintenanceTerminal() {
        return 'alreadyTerminal';
      }
    },
    boundSessionRelocation: {
      async receiveSeal(request) {
        return {
          sealResult: 'sealed',
          relocation: request.relocation,
          coordinator: request.coordinator,
          actor: request.actor,
          session: request.session
        };
      }
    }
  });
  const replies = replyFixture({
    ownerId: coordinator.ownerId,
    leaseGeneration: coordinator.leaseGeneration
  });
  await replies.setWriter(replies.writer);
  const targetStore = { ...store, relocationReplies: replies.store };
  const targetOptions = {
    spotManager: () => undefined,
    registration: { messageSerializers: undefined },
    meshNode: () => targetNode,
    flowCreationEnabled: () => flowEnabled,
    currentOwner: () => ({
      ownerId: coordinator.ownerId,
      leaseGeneration: coordinator.leaseGeneration
    }),
    locationStore: () => targetStore,
    liveDescriptors: (...args) => liveDescriptors(...args)
  };
  const target = new ZLinkHostServiceRelocationRuntime(targetOptions);
  const relays = [];
  const acks = [];
  const targetNode = {
    sendInfrastructureControl() {
      throw new Error('terminal relay requires multipart frames');
    },
    sendInfrastructureControlFrames: (rid, parts) => sendRelay(rid, parts)
  };
  const sendRelay = async (rid, parts) => {
    assert.equal(routingIds.routingIdsEqual(rid, sourceRid), true);
    assert.equal((await replies.rows())[0]?.state, 'pending', 'reply must follow result CAS');
    const relay = wire.decodeMaintenanceReplyRelay(parts);
    relays.push(relay);
    await deliverReplyRelay({ requester, receiver, targetRid, coordinator }, parts);
    return SubmitResult.Ok;
  };
  const sendAck = async (rid, bytes) => {
    assert.equal(rid, targetRid);
    try {
      const ack = readMaintenanceAck(bytes);
      acks.push(ack);
      await deliver(target, sourceRid, bytes, source.nodeGeneration);
    } catch {
      const response = wire.projectSessionRelocationSealed(decodeServiceWireFields([bytes]).value);
      if (streamClient !== undefined) streamClient.push('43');
      acks.push(response);
    }
    return SubmitResult.Ok;
  };
  const packet = {
    index: 0,
    header: Buffer.from(header).toString('base64'),
    payload: Buffer.from('{}').toString('base64'),
    returnResponse: true,
    source: {
      ownerId: 'owner-A',
      ownerLeaseGeneration: '9',
      nodeRid: String(sourceRid),
      ...(typeof sourceRid === 'string'
        ? {}
        : { nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceRid) }),
      nodeGeneration: '7',
      replyRouteId: pending.id.toString()
    },
    messageFollowContext: {
      operationId:
        operation.high.toString(16).padStart(16, '0') + operation.low.toString(16).padStart(16, '0')
    },
    messageFollowOrigin: {
      boundSession,
      sourceNodeRid: sourceRid,
      originalOperation: operation,
      originalReplyRouteId: pending.id,
      requestSource: source
    }
  };
  const stage = {
    lane: Promise.resolve(),
    staging: {
      envelope: {
        aggregateId: '00000000-0000-0000-0000-000000000001',
        participants: [{ key: 'zla1:a:5:actor' }]
      }
    },
    offer: { prepare: { targetAttemptGeneration: 1n } }
  };
  await replies.seed({
    relocationId: stage.staging.envelope.aggregateId,
    objectKey: stage.staging.envelope.participants[0].key,
    operationId: packet.messageFollowContext.operationId,
    replyRouteId: packet.source.replyRouteId,
    source: {
      ownerId: source.ownerId,
      leaseGeneration: source.leaseGeneration.toString(),
      nodeRid: routingIds.encodeRoutingIdStorageHex(sourceRid),
      nodeGeneration: source.nodeGeneration.toString()
    }
  });
  return {
    requester,
    stream,
    requesterOwner,
    startRequest,
    replyDirectly,
    submission,
    replies,
    targetStore,
    targetOptions,
    targetNode,
    pending,
    operation,
    source,
    packet,
    target,
    receiver,
    coordinator,
    stage,
    relays,
    acks,
    leaseReads,
    streamClient,
    targetRid,
    descriptors,
    setLiveDescriptors: (next) => { liveDescriptors = next; },
    setReceiverLiveDescriptors: (next) => { receiverLiveDescriptors = next; }
  };
}

async function deliverReplyRelay(f, parts) {
  const record = {
    ...decodeRouteMeshIngress(parts, false),
    sourceRoutingId: f.targetRid,
    sourceNodeGeneration: f.coordinator.nodeGeneration,
    parts
  };
  await f.requester.ingress(record);
  const previousAckCount = f.acks?.length;
  const handled = await deliver(
    f.receiver,
    f.targetRid,
    parts,
    undefined,
    record.boundSessionReservation
  );
  if (previousAckCount !== undefined) {
    await waitUntil(() => f.acks.length > previousAckCount, 'reply relay acknowledgement');
  }
  return handled;
}

async function deliverReplyRelayControl(f, sourceNodeRid, parts, sourceNodeGeneration) {
  const previousAckCount = f.acks.length;
  const handled = await deliver(f.receiver, sourceNodeRid, parts, sourceNodeGeneration);
  await waitUntil(() => f.acks.length > previousAckCount, 'reply relay acknowledgement');
  return handled;
}

async function openStream(requester, header, client, streamSubmission) {
  const framework = require('../../packages/framework/dist/internal');
  const { host, relay, meshRuntime } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      locations: { storeInstance: new ZLinkInMemoryLocationStore() },
      routeChannels: ['mesh']
    })
  });
  const completions = new ZLinkMeshCompletionTable();
  const sessions = host.streamBindingRuntime;
  const stream = new ZLinkManagedStream(
    {
      async submit(_rid, message) {
        const frame = protocol.decodeStreamFrame(message.data());
        const h = protocol.decodeStreamHeader(frame.header);
        const submitHook = typeof streamSubmission === 'function'
          ? streamSubmission
          : streamSubmission?.submit;
        await submitHook?.(frame, h);
        if (h.kind === protocol.ZLinkStreamMessageKind.Response) {
          assert.equal(h.requestSeq, 55n);
          client.push(JSON.parse(Buffer.from(frame.payload).toString()).answer);
        } else if (h.kind === protocol.ZLinkStreamMessageKind.Send) {
          client.push(h.name);
        } else if (h.kind === protocol.ZLinkStreamMessageKind.Error) {
          client.push('error');
        }
      }
    },
    'stream'
  );
  const context = sessions.createSessionContext(stream);
  const actor = { actorId: 'actor', nodeRid: 'B', generation: 1n };
  const fence = {
    targetNodeGeneration: 8n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n
  };
  requester.setSessionOwnerDescriptors({
    local: () => ({ ownerId: 'owner-A', leaseGeneration: 9n }),
    peer: async () => ({ ownerId: 'owner-B', leaseGeneration: 3n })
  });
  const bind = await requester.bindSession(
    'stream',
    actor,
    10000,
    (_rid, message) => sessions.sendLocalBoundSessionFrame('actor', Buffer.from(message.payload)),
    undefined,
    fence,
    async () => {
      await streamSubmission?.close?.();
      client.push('close');
    }
  ).promise;
  assert.equal(bind.terminalResult, RequestResult.Ok);
  const [binding] = requester.sessionBindings('stream');
  const ref = { actorId: 'actor', nodeRid: 'B', objectGeneration: 1n, meshName: 'mesh' };
  const remote = { actorId: 'actor', ref };
  await sessions.routes.bind(context, remote, 'binding', {
    ownerNodeGeneration: 8n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n
  });
  client.length = 0;
  let pending;
  let boundSession;
  let delivery;
  meshRuntime.meshCompletionTable = () => completions;
  meshRuntime.meshNode = () => ({
    status: () => ({ routingId: 'A' }),
    requestToActor(target, parts, options) {
      boundSession = { ...options.boundSession, sequence: 1n };
      pending = requester.requestToActor(
        target,
        {
          packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
          contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
          payload: multipart.encodeMultipartPayload(parts)
        },
        options.timeoutMs,
        undefined,
        boundSession,
        options.submitted,
        options.onAdmitted,
        options.routeFence ?? { ...fence, actor: target }
      );
      const operationId = { high: 7n, low: pending.id };
      const complete = (result, parts) => {
        completions.complete({
          operationId,
          operationKind: framework.OperationKind.ActorRequest,
          terminalResult: result.terminalResult,
          failureCode: result.failureCode,
          kindData: null,
          parts
        });
      };
      const completion = pending.promise.then(
        (result) => {
          const messages = multipart.decodeMultipartParts(
            result.payload.payload,
            (bytes) => Message.from(bytes),
            () => {}
          );
          try {
            complete(result, messages);
          } finally {
            for (const part of messages) part.close();
          }
        },
        () => complete({ terminalResult: RequestResult.NotConnected, failureCode: 0 }, [])
      );
      delivery = options.submitted?.settled ?? completion;
      return operationId;
    }
  });
  const payload = Message.from('{}');
  try {
    assert.equal(
      await relay.actorPackets.relayRemoteActorPacket(
        remote,
        protocol.decodeStreamHeader(header),
        payload,
        binding
      ),
      true
    );
  } finally {
    payload.close();
  }
  return {
    pending,
    binding,
    boundSession,
    operation: requester.operations.context(pending.id),
    delivery,
    sessions,
    context,
    meshRuntime,
    stream
  };
}

function actorFence(f, binding = f.stream.binding) {
  return {
    actor: binding.actor,
    targetNodeGeneration: 8n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n
  };
}

function sessionSeal(f, binding) {
  return {
    targetNodeRid: 'B',
    targetNodeGeneration: 8n,
    relocation: f.operation,
    coordinator: f.coordinator,
    senderRole: 'coordinator',
    actor: {
      actor: { ...binding.actor, nodeRid: f.targetRid },
      targetNodeGeneration: f.coordinator.nodeGeneration,
      authorityOwnerGeneration: 1n,
      ownerLeaseGeneration: 3n
    },
    session: {
      sessionOwnerNodeRid: 'A',
      sessionOwnerNodeGeneration: 7n,
      sessionOwnerId: 'owner-A',
      sessionOwnerLeaseGeneration: 9n,
      sessionRid: binding.sessionRid,
      bindingGeneration: binding.bindingGeneration
    }
  };
}

async function receivePush(f, binding = f.stream.binding) {
  const frame = protocol.encodeStreamFrame(
    {
      kind: protocol.ZLinkStreamMessageKind.Send,
      codec: protocol.ZLinkStreamCodec.Json,
      flags: protocol.ZLinkStreamHeaderFlags.None,
      name: 'push',
      metadata: new Map()
    },
    Buffer.from('{}')
  );
  const parts = [
    wire.encodeBoundSessionSendHeader(actorFence(f, binding), binding.bindingGeneration, {
      packetName: 'Probe',
      contentType: 'application/json'
    }),
    frame
  ];
  return f.requester.ingress({
    ...decodeRouteMeshIngress(parts, false),
    sourceRoutingId: 'B',
    sourceNodeGeneration: 8n,
    parts
  });
}

async function receiveReply(f, sequence = f.stream.boundSession.sequence) {
  const responseFrame = protocol.encodeStreamFrame(
    {
      kind: protocol.ZLinkStreamMessageKind.Response,
      codec: protocol.ZLinkStreamCodec.Json,
      flags: protocol.ZLinkStreamHeaderFlags.None,
      requestSeq: 55n,
      name: 'Probe',
      metadata: new Map()
    },
    Buffer.from(JSON.stringify({ answer: 42 }))
  );
  const parts = [
    wire.encodeBoundSessionReplyHeader(
      f.operation,
      { ...f.stream.boundSession, sequence },
      RequestResult.Ok,
      0,
      {
        packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
        contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
      }
    ),
    multipart.encodeMultipartPayload([responseFrame])
  ];
  return f.requester.ingress({
    ...decodeRouteMeshIngress(parts, false),
    sourceRoutingId: 'B',
    sourceNodeGeneration: 8n,
    parts
  });
}

async function receiveClose(f) {
  const binding = f.stream.binding;
  const session = {
    sessionOwnerNodeRid: binding.sessionOwnerNodeRid,
    sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
    sessionOwnerId: binding.sessionOwnerId,
    sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
    sessionRid: binding.sessionRid,
    retiredBindingGeneration: binding.bindingGeneration
  };
  const parts = [wire.encodeBoundSessionCloseHeader(99n, binding.actor, session)];
  return f.requester.ingress({
    ...decodeRouteMeshIngress(parts, true),
    sourceRoutingId: 'B',
    sourceNodeGeneration: 8n,
    requestSequence: 99n,
    reply: () => SubmitResult.Ok,
    parts
  });
}

async function bindSecondActor(f) {
  const actor = { actorId: 'actor-second', nodeRid: 'B', generation: 2n };
  const fence = {
    targetNodeGeneration: 8n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 3n
  };
  const result = await f.requester.bindSession(
    'stream',
    actor,
    10000,
    (_rid, message) =>
      f.stream.sessions.sendLocalBoundSessionFrame('actor-second', Buffer.from(message.payload)),
    undefined,
    fence
  ).promise;
  assert.equal(result.terminalResult, RequestResult.Ok);
  const binding = f.requester.sessionBindings('stream').find(
    (candidate) => candidate.actor.actorId === actor.actorId
  );
  assert.ok(binding);
  const ref = { actorId: actor.actorId, nodeRid: 'B', objectGeneration: 2n, meshName: 'mesh' };
  await f.stream.sessions.routes.bind(
    f.stream.context,
    { actorId: actor.actorId, ref },
    'binding-second',
    {
      ownerNodeGeneration: 8n,
      authorityOwnerGeneration: 1n,
      ownerLeaseGeneration: 3n
    }
  );
  return binding;
}

test('Core failure before 20 sends one STREAM error and suppresses a late 33', async (t) => {
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  const lost = new Error('source disconnected before 20');
  const failed = assert.rejects(f.pending.promise, (error) => error === lost);
  f.submission.fail(lost);
  await failed;
  await f.stream.delivery;
  assert.deepEqual(client, ['error']);
  await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
    index: 0,
    ok: true,
    response: { answer: 42 }
  });
  assert.equal(f.acks[0].status, 'alreadyTerminal');
  assert.deepEqual(client, ['error']);
  assert.equal(f.requester.pendingOperationCount, 0);
});

test('a bound request survives the source and reserves 33 before result CAS', async () => {
  const order = [];
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  const { delivery } = f.stream;
  let accepted;
  const previous = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      mailbox: {
        tryEnqueue(record) {
          accepted = record.stateful.messageFollowOrigin;
          return true;
        }
      },
      replyService(_record, parts) {
        const ack = wire.decodeStatefulReply(parts, f.pending.id, 'actorRequest');
        assert.deepEqual(ack.tail, { kind: 'boundSessionReplied' });
        f.submission.reply(parts);
      }
    },
    'B',
    8n
  );
  const target = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      async sendApplication(rid, parts) {
        assert.equal(rid, 'A');
        const record = decodeRouteMeshIngress(parts, false);
        order.push(record.command);
        const outcome = await f.requester.ingress({
          ...record,
          sourceRoutingId: 'C',
          sourceNodeGeneration: 11n,
          parts
        });
        return outcome === 'application';
      }
    },
    'C',
    11n
  );
  f.targetNode.sessionOrder = target.sessionOrder;
  const actor = target.createActor('actor').ref;
  const binding = { ...f.stream.binding, actor };
  target.registry.installSessionBinding(binding);
  let entered;
  const writing = new Promise((resolve) => {
    entered = resolve;
  });
  let release;
  const blocked = new Promise((resolve) => {
    release = resolve;
  });
  const original = f.replies.store.complete.bind(f.replies.store);
  f.replies.store.complete = async (...args) => {
    entered();
    await blocked;
    return original(...args);
  };
  const submit = f.targetNode.sendInfrastructureControlFrames;
  f.targetNode.sendInfrastructureControlFrames = (rid, parts) => {
    order.push(33);
    return submit(rid, parts);
  };
  try {
    const sourceActor = previous.createActor('actor').ref;
    previous.registry.installSessionBinding({ ...binding, actor: sourceActor });
    const request = decodeRouteMeshIngress(f.submission.parts, true);
    const ingress = await previous.ingress({
      ...request,
      sourceRoutingId: 'A',
      sourceNodeGeneration: 7n,
      requestSequence: 1n,
      applicationJobOwner: { takeInitial: () => ({ close() {} }), close() {} },
      parts: f.submission.parts
    });
    assert.equal(ingress, 'application');
    assert.equal(f.pending.isPending(), true);
    accepted.acknowledgeBoundRequest();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(f.pending.isPending(), true);
    previous.close();
    f.submission.fail(new Error('source disconnected after 20'));
    assert.equal(f.pending.isPending(), true);
    const result = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    const push = target.sendBoundSession(actor, binding.bindingGeneration, {
      packetName: 'push',
      contentType: 'application/octet-stream',
      payload: protocol.encodeStreamFrame(
        {
          kind: protocol.ZLinkStreamMessageKind.Send,
          codec: protocol.ZLinkStreamCodec.Json,
          flags: protocol.ZLinkStreamHeaderFlags.None,
          name: 'push',
          metadata: new Map()
        },
        Buffer.from('{}')
      )
    });
    const close = target.sessionOrder.submit(binding, async () => order.push(54));
    await writing;
    assert.deepEqual(order, []);
    assert.equal((await f.replies.rows())[0].state, 'accepted');
    release();
    await Promise.all([result, delivery, close]);
    assert.equal(await push, SubmitResult.Ok);
    assert.deepEqual(order, [33, 36, 54]);
    await waitUntil(() => client.includes('push'), 'ordered Session push');
    assert.deepEqual(client, [42, 'push']);
    assert.equal((await f.pending.promise).terminalResult, RequestResult.Ok);
    assert.equal(f.acks[0].status, 'terminalReceived');
    await deliverReplyRelay(f, wire.encodeMaintenanceReplyRelay(f.relays[0]));
    assert.equal(f.acks[1].status, 'alreadyTerminal');
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(client, [42, 'push']);
    assert.equal(f.requester.pendingOperationCount, 0);
    assert.equal(target.sessionOrder.retained.size, 0);
  } finally {
    release();
    target.close();
    f.requester.close();
  }
});

test('a reserved 33 turn follows an earlier blocked 36 submission', async (t) => {
  const client = [];
  const entered = gate();
  const f = await fixture('C', false, 'A', false, client, async (_frame, header) => {
    if (header.kind === protocol.ZLinkStreamMessageKind.Send) {
      entered.enter();
      await entered.blocked;
    }
  });
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  try {
    const push = receivePush(f);
    await entered.entered;
    const relay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    entered.release();
    await withDeadline(Promise.all([push, relay, f.stream.delivery]), '36 then 33 submission');
    assert.deepEqual(client, ['push', 42]);
  } finally {
    entered.release();
  }
});

test('session seal 42 waits for a reserved 33 response before sending 43', async (t) => {
  const client = [];
  const check = gate();
  const f = await fixture('C', false, 'A', false, client);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  f.setReceiverLiveDescriptors(async () => {
    check.enter();
    await check.blocked;
    return f.descriptors;
  });
  try {
    const relay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    await check.entered;
    const binding = f.stream.binding;
    const seal = {
      targetNodeRid: 'B',
      targetNodeGeneration: 8n,
      relocation: f.operation,
      coordinator: f.coordinator,
      senderRole: 'coordinator',
      actor: {
        actor: { ...binding.actor, nodeRid: f.targetRid },
        targetNodeGeneration: f.coordinator.nodeGeneration,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 3n
      },
      session: {
        sessionOwnerNodeRid: 'A',
        sessionOwnerNodeGeneration: 7n,
        sessionOwnerId: 'owner-A',
        sessionOwnerLeaseGeneration: 9n,
        sessionRid: 'stream',
        bindingGeneration: binding.bindingGeneration
      }
    };
    const sealResponse = deliver(
      f.receiver,
      f.targetRid,
      wire.encodeSessionRelocationSeal(seal)
    );
    check.release();
    await Promise.all([relay, f.stream.delivery, sealResponse]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(client, [42, '43']);
  } finally {
    check.release();
  }
});

for (const command of ['36', '54']) {
  test(`session seal 43 follows a blocked command ${command} submission`, async (t) => {
    const client = [];
    const check = gate();
    const submission = gate();
    const streamSubmission = command === '36'
      ? async (_frame, header) => {
          if (header.kind === protocol.ZLinkStreamMessageKind.Send) {
            submission.enter();
            await submission.blocked;
          }
        }
      : { close: async () => { submission.enter(); await submission.blocked; } };
    const f = await fixture('C', false, 'A', false, client, streamSubmission);
    t.after(() => f.requester.close());
    t.after(() => f.target.dispose());
    f.setReceiverLiveDescriptors(async () => {
      check.enter();
      await check.blocked;
      return f.descriptors;
    });
    try {
      const relay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: true,
        response: { answer: 42 }
      });
      await check.entered;
      if (command === '36') await receivePush(f);
      else await receiveClose(f);
      const seal = deliver(
        f.receiver,
        f.targetRid,
        wire.encodeSessionRelocationSeal(sessionSeal(f, f.stream.binding))
      );
      check.release();
      await withDeadline(submission.entered, `command ${command} submission start`);
      assert.deepEqual(client, [42]);
      submission.release();
      await withDeadline(
        Promise.all([relay, f.stream.delivery, seal]),
        `command ${command}, 33 and 42`
      );
      await waitUntil(() => client.includes('43'), 'session seal response');
      assert.deepEqual(client, command === '36' ? [42, 'push', '43'] : [42, 'close', '43']);
    } finally {
      check.release();
      submission.release();
    }
  });
}

for (const command of ['36', '54', '56']) {
  test(`a verified 33 precedes command ${command}`, async (t) => {
    const client = [];
    const check = gate();
    const f = await fixture('C', false, 'A', false, client);
    t.after(() => f.requester.close());
    t.after(() => f.target.dispose());
    f.setReceiverLiveDescriptors(async () => {
      check.enter();
      await check.blocked;
      return f.descriptors;
    });
    try {
      const relay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: true,
        response: { answer: 42 }
      });
      await check.entered;
      if (command === '36') await receivePush(f);
      if (command === '54') await receiveClose(f);
      if (command === '56') await receiveReply(f);
      check.release();
      await Promise.all([relay, f.stream.delivery]);
      await waitUntil(() => client.includes(42), 'relocated response');
      assert.equal(client[0], 42);
      assert.equal(client.filter((value) => value === 42).length, 1);
      if (command === '36') {
        await waitUntil(() => client.includes('push'), 'ordered Session push');
        assert.equal(client[1], 'push');
      }
      if (command === '54') assert.equal(client[1], 'close');
    } finally {
      check.release();
    }
  });
}

test('a wrong-sequence 56 releases its slot for 36 and a later valid 56', async (t) => {
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  await receiveReply(f, f.stream.boundSession.sequence + 1n);
  await receivePush(f);
  await receiveReply(f);
  await f.stream.delivery;
  await waitUntil(() => client.length === 2, 'push and valid command 56 response');
  assert.deepEqual(client, ['push', 42]);
});

test('a rejected 33 releases its turn for a later valid 33 and 36', async (t) => {
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  f.setReceiverLiveDescriptors(async () => []);
  const first = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
    index: 0,
    ok: true,
    response: { answer: 42 }
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(f.relays.length, 1);
  f.setReceiverLiveDescriptors(async () => f.descriptors);
  await deliverReplyRelay(f, wire.encodeMaintenanceReplyRelay(f.relays[0]));
  const push = receivePush(f);
  await Promise.all([first, push, f.stream.delivery]);
  await waitUntil(() => client.includes('push'), 'push after rejected command 33');
  assert.deepEqual(client, [42, 'push']);
});

test('a rejected 33 alone releases the binding for a later 36', async (t) => {
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  f.setReceiverLiveDescriptors(async () => []);
  const pendingRelay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
    index: 0,
    ok: true,
    response: { answer: 42 }
  });
  void pendingRelay.catch(() => {});
  await new Promise((resolve) => setImmediate(resolve));
  const rejectedRelay = wire.encodeMaintenanceReplyRelay(f.relays[0]);
  await assert.rejects(deliverReplyRelay(f, rejectedRelay));
  await receivePush(f);
  await waitUntil(() => client.includes('push'), 'push after rejected command 33');
  assert.deepEqual(client, ['push']);
});

test('a duplicate 33 submits one response and its second acknowledgement is alreadyTerminal', async (t) => {
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
    index: 0,
    ok: true,
    response: { answer: 42 }
  });
  await f.stream.delivery;
  await deliverReplyRelay(f, wire.encodeMaintenanceReplyRelay(f.relays[0]));
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(client, [42]);
  assert.equal(f.acks.at(-1).status, 'alreadyTerminal');
});

test('another binding processes 36 and 42 while the first binding submission is blocked', async (t) => {
  const client = [];
  const responseSubmit = gate();
  const f = await fixture('C', false, 'A', false, client, async (_frame, header) => {
    if (header.kind === protocol.ZLinkStreamMessageKind.Response) {
      responseSubmit.enter();
      await responseSubmit.blocked;
    }
  });
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  try {
    const otherBinding = await bindSecondActor(f);
    const relay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    await responseSubmit.entered;
    await receivePush(f, otherBinding);
    await deliver(f.receiver, f.targetRid, wire.encodeSessionRelocationSeal(
      sessionSeal(f, otherBinding)
    ));
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(client, ['push', '43']);
    responseSubmit.release();
    await Promise.all([relay, f.stream.delivery]);
    assert.deepEqual(client, ['push', '43', 42]);
  } finally {
    responseSubmit.release();
  }
});

test('a reserved response rechecks its captured binding inside the turn', async (t) => {
  const f = await fixture('C', false, 'A', false, []);
  t.after(() => f.requester.close());
  t.after(() => f.target.dispose());
  const original = f.stream.binding;
  const captured = f.requester.captureSessionSubmission(original);
  assert.ok(captured);
  const retired = await f.requester.unbindSession(
    'stream',
    original.actor,
    original.bindingGeneration,
    10000
  ).promise;
  assert.equal(retired.terminalResult, RequestResult.Ok);
  await assert.rejects(
    captured(
      async () => true,
      async (submit) => submit()
    ),
    (error) =>
      error instanceof ZLinkBackendResultError &&
      error.operation === 'submit' &&
      error.result === SubmitResult.NotConnected
  );
});

test('unreadable stored terminal reply fails with DataLost without delivery', async () => {
  const f = await fixture();
  try {
    const [accepted] = await f.replies.rows();
    const corrupt = Buffer.from([0]).toString('base64');
    await f.replies.store.complete(accepted, f.replies.writer, corrupt, () => corrupt);
    const before = await f.replies.rows();
    assert.equal(before[0].state, 'pending');
    assert.equal(before[0].reply, corrupt);
    await assert.rejects(
      f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: false,
        errorKind: ZLinkFrameworkInternalErrorKind.RouteNotConnected
      }),
      { kind: ZLinkFrameworkErrorKind.DataLost }
    );
    assert.deepEqual(f.relays, []);
    assert.deepEqual(await f.replies.rows(), before);
  } finally {
    const closed = assert.rejects(f.pending.promise, { name: 'OperationCancelledError' });
    f.requester.close();
    await closed;
  }
});

for (const mode of ['off', 'errors', 'normal', 'detailed']) {
  test(`relocated Actor reply respects current tracing mode ${mode}`, async () => {
    const enabled = mode === 'normal' || mode === 'detailed';
    const f = await fixture('C', false, 'A', enabled);
    const requestHeader = protocol.decodeStreamHeader(Buffer.from(f.packet.header, 'base64'));
    f.packet.header = Buffer.from(
      protocol.encodeStreamHeader({
        ...requestHeader,
        flowId: '01900000-0000-7000-8000-000000000001',
        flowOrigin: 'Inbound'
      })
    ).toString('base64');
    try {
      await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: true,
        response: { answer: 42 }
      });
      const result = await f.pending.promise;
      const parts = multipart.decodeMultipartParts(
        result.payload.payload,
        (bytes) => Buffer.from(bytes),
        () => {}
      );
      assert.equal(parts.length, 1);
      const header = protocol.decodeStreamHeader(protocol.decodeStreamFrame(parts[0]).header);
      assert.equal(header.flowId, enabled ? '01900000-0000-7000-8000-000000000001' : undefined);
      assert.equal(header.flowOrigin, enabled ? 'Inbound' : undefined);
      assert.equal(header.correlationId, 'original-A');
      assert.equal(header.requestSeq, 55n);
    } finally {
      f.requester.close();
    }
  });
}

test('relocated Actor rejection reaches the original requester as Unavailable', async () => {
  const f = await fixture();
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: false,
      errorKind: ZLinkFrameworkInternalErrorKind.RouteNotConnected
    });
    const { terminalResult, failureCode } = await f.pending.promise;
    assert.equal(
      wireReplyFailureException(terminalResult, failureCode, 'Actor unavailable').kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
    assert.equal(f.relays.length, 1);
    assert.equal(f.acks.length, 1);
  } finally {
    f.requester.close();
  }
});

for (const targetRid of ['C', 'D']) {
  test(`original requester A accepts the terminal from ${targetRid} after previous owner B ended`, async () => {
    const f = await fixture(targetRid);
    try {
      await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: true,
        response: { answer: 42 }
      });
      const result = await f.pending.promise;
      assert.equal(result.terminalResult, RequestResult.Ok);
      const parts = multipart.decodeMultipartParts(
        result.payload.payload,
        (bytes) => Buffer.from(bytes),
        () => {}
      );
      assert.equal(parts.length, 1);
      const frame = protocol.decodeStreamFrame(parts[0]);
      const header = protocol.decodeStreamHeader(frame.header);
      assert.equal(header.requestSeq, 55n);
      assert.equal(header.correlationId, 'original-A');
      assert.deepEqual(JSON.parse(Buffer.from(frame.payload).toString()), { answer: 42 });
      assert.deepEqual(f.leaseReads, ['owner-A']);
      assert.deepEqual(f.acks[0].requestSource, f.source);
      assert.equal(f.acks[0].status, 'terminalReceived');
      await deliverReplyRelayControl(
        f,
        targetRid,
        wire.encodeMaintenanceReplyRelay(f.relays[0]),
        f.coordinator.nodeGeneration
      );
      assert.equal(f.acks[1].status, 'alreadyTerminal');
      await deliver(
        f.target,
        'A',
        wire.encodeMaintenanceReplyRelayAck(f.acks[0]),
        f.source.nodeGeneration
      );
      assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 0);
      assert.equal(f.requester.pendingOperationCount, 0);
      assert.equal(
        f.requester.acceptRelocatedActorTerminal(
          { ...f.operation, low: f.operation.low + 1n },
          f.pending.id,
          result
        ),
        undefined
      );
      assert.equal(
        f.requester.acceptRelocatedActorTerminal(f.operation, f.pending.id + 1n, result),
        undefined
      );
    } finally {
      f.requester.close();
    }
  });
}

test('a relay after a direct result is discarded and acknowledged as alreadyTerminal', async () => {
  const f = await fixture();
  try {
    f.replyDirectly();
    const direct = await f.pending.promise;
    await deliverReplyRelayControl(
      f,
      'C',
      wire.encodeMaintenanceReplyRelay({
        relocation: { high: 0n, low: 1n },
        operation: f.operation,
        replyRouteId: f.pending.id,
        coordinator: f.coordinator,
        targetAttemptGeneration: 1n,
        participantId: 1n,
        sequence: 1n,
        terminalResult: RequestResult.TimedOut,
        failureCode: 0
      }),
      f.coordinator.nodeGeneration
    );
    assert.equal(direct.terminalResult, RequestResult.Ok);
    assert.equal(f.acks[0].status, 'alreadyTerminal');
    assert.deepEqual(f.acks[0].requestSource, f.source);
    assert.equal(f.requester.pendingOperationCount, 0);
  } finally {
    await f.target.dispose();
    f.requester.close();
  }
});

test('an unauthenticated coordinator gets no ACK for an unknown operation', async () => {
  const f = await fixture();
  try {
    f.replyDirectly();
    await f.pending.promise;
    await assert.rejects(
      deliver(
        f.receiver,
        'C',
        wire.encodeMaintenanceReplyRelay({
          relocation: { high: 0n, low: 1n },
          operation: f.operation,
          replyRouteId: f.pending.id,
          coordinator: { ...f.coordinator, leaseGeneration: f.coordinator.leaseGeneration + 1n },
          targetAttemptGeneration: 1n,
          participantId: 1n,
          sequence: 1n,
          terminalResult: RequestResult.Ok,
          failureCode: 0
        })
      ),
      /not the exact admitted source fence/
    );
    assert.equal(f.acks.length, 0);
  } finally {
    f.requester.close();
  }
});

test('command 33 and 46 preserve the original requester binary RID', async () => {
  const rid = routingIds.decodeRoutingId('\ufffd', 'ff');
  const f = await fixture('C', false, rid);
  void f.pending.promise.catch(() => {});
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal((await f.pending.promise).terminalResult, RequestResult.Ok);
    assert.equal(routingIds.encodeRoutingIdStorageHex(f.acks[0].requestSource.nodeRid), 'ff');
    assert.equal(f.acks[0].status, 'terminalReceived');
    assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 0);
  } finally {
    f.requester.close();
  }
});

test('the target clears an expired original source lease without consulting B', async () => {
  const f = await fixture('C', true);
  try {
    const delivery = await f.target.sendReplyRelay(
      'mesh',
      'A',
      {
        relocation: { high: 0n, low: 1n },
        operation: f.operation,
        replyRouteId: f.pending.id,
        coordinator: f.coordinator
      },
      f.source
    );
    assert.equal(delivery, 'sourceLeaseExpired');
    assert.deepEqual(f.leaseReads, ['owner-A']);
    assert.equal(f.relays.length, 0);
    assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 0);
  } finally {
    const closed = assert.rejects(f.pending.promise);
    f.requester.close();
    await closed;
  }
});

test('the target rejects an ACK whose original source generation changed', async () => {
  const f = await fixture();
  let sent;
  const admission = new Promise((resolve) => {
    sent = resolve;
  });
  f.targetNode.sendInfrastructureControlFrames = async () => {
    sent();
    return SubmitResult.Ok;
  };
  const request = {
    relocation: { high: 0n, low: 1n },
    operation: f.operation,
    replyRouteId: f.pending.id,
    coordinator: f.coordinator,
    targetAttemptGeneration: 1n,
    participantId: 1n,
    sequence: 1n,
    terminalResult: RequestResult.Ok,
    failureCode: 0
  };
  const delivery = f.target.sendReplyRelay('mesh', 'A', request, f.source);

  try {
    await admission;
    await assert.rejects(
      deliver(
        f.target,
        'A',
        wire.encodeMaintenanceReplyRelayAck({
          ...request,
          requestSource: { ...f.source, nodeGeneration: 8n },
          status: 'terminalReceived'
        }),
        f.source.nodeGeneration
      ),
      /durable source fence/
    );
    assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 1);
    const validAck = wire.encodeMaintenanceReplyRelayAck({
      ...request,
      requestSource: f.source,
      status: 'terminalReceived'
    });
    await assert.rejects(deliver(f.target, 'A', validAck, 8n), /durable source fence/);
    assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 1);
    await deliver(f.target, 'A', validAck, f.source.nodeGeneration);
    assert.equal(await delivery, 'terminalReceived');
    assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 0);
  } finally {
    const closed = assert.rejects(f.pending.promise);
    f.requester.close();
    await closed;
  }
});

test('a current requester ACK leaves an earlier lease row pending', async () => {
  const f = await fixture();
  f.replyDirectly();
  await f.pending.promise;
  f.requesterOwner.leaseGeneration += 1n;
  const completion = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
    index: 0,
    ok: true,
    response: { answer: 42 }
  });

  try {
    await waitUntil(() => f.acks.length > 0, 'current requester ACK');
    assert.equal(f.acks[0]?.status, 'alreadyTerminal');
    assert.deepEqual(f.acks[0].requestSource, {
      ...f.source,
      leaseGeneration: f.requesterOwner.leaseGeneration
    });
    await assert.rejects(
      deliver(
        f.target,
        'A',
        wire.encodeMaintenanceReplyRelayAck(f.acks[0]),
        f.source.nodeGeneration
      ),
      /does not match its durable source fence/
    );
    assert.equal(f.target[inspectRuntime]().pendingReplyRelays, 1);
    assert.equal((await f.replies.rows())[0].state, 'pending');
    f.targetStore.readOwnerLease = async () => ({ kind: 'missing' });
    await completion;
    assert.equal((await f.replies.rows())[0].state, 'sourceLeaseExpired');
  } finally {
    await f.target.dispose();
    await completion.catch(() => {});
    f.requester.close();
  }
});

test('terminal reply relay retries transient failures and warns only once', async () => {
  const f = await fixture();
  void f.pending.promise.catch(() => {});
  const diagnostics = [];
  const stopObserving = observeDiagnosticSubmissions((record) => diagnostics.push(record));
  const send = f.targetNode.sendInfrastructureControlFrames;
  const transientFailures = [
    new ZLinkBackendResultError('submit', SubmitResult.Backpressured),
    new ZLinkBackendResultError('submit', SubmitResult.NotConnected),
    new ZLinkBackendResultError('submit', SubmitResult.NotFound),
    Object.assign(new Error('request timed out'), { name: 'TimeoutError' }),
    Object.assign(new Error('I/O failed'), { code: 'EIO' }),
    new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'retry after backoff')
  ];
  let attempts = 0;
  f.targetNode.sendInfrastructureControlFrames = async (...args) => {
    const error = transientFailures[attempts++];
    if (error !== undefined) throw error;
    return send(...args);
  };
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal(attempts, transientFailures.length + 1);
    assert.equal(diagnostics.filter(({ marker }) => marker === '[zlink.runtime.relocation.delivery_retry]').length, 1);
    assert.equal((await f.replies.rows())[0].state, 'terminalReceived');
  } finally {
    stopObserving();
    await f.target.dispose();
    f.requester.close();
  }
});

test('terminal reply relay retries an indeterminate retain failure', async () => {
  const f = await fixture();
  void f.pending.promise.catch(() => {});
  const retain = f.replies.store.retain.bind(f.replies.store);
  let attempts = 0;
  f.replies.store.retain = async (...args) => {
    attempts++;
    if (attempts === 1) throw new Error('Location Store operation failed');
    return retain(...args);
  };
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal(attempts, 2);
    assert.equal(f.relays.length, 1);
    assert.equal((await f.replies.rows())[0].state, 'terminalReceived');
  } finally {
    await f.target.dispose();
    f.requester.close();
  }
});

test('terminal reply relay retries an indeterminate source lease read failure', async () => {
  const f = await fixture();
  void f.pending.promise.catch(() => {});
  const readOwnerLease = f.targetStore.readOwnerLease.bind(f.targetStore);
  let attempts = 0;
  f.targetStore.readOwnerLease = async (...args) => {
    attempts++;
    if (attempts === 1) throw new Error('Location Store operation failed');
    return readOwnerLease(...args);
  };
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal(attempts, 2);
    assert.equal(f.relays.length, 1);
    assert.equal((await f.replies.rows())[0].state, 'terminalReceived');
  } finally {
    await f.target.dispose();
    f.requester.close();
  }
});

test('terminal reply relay retires permanent delivery failure after one diagnostic', async () => {
  const f = await fixture();
  void f.pending.promise.catch(() => {});
  const diagnostics = [];
  const stopObserving = observeDiagnosticSubmissions((record) => diagnostics.push(record));
  const shutdown = new AbortController();
  f.target.options.shutdownSignal = () => shutdown.signal;
  const stopTimer = setTimeout(() => shutdown.abort(new Error('test stopped')), 1000);
  let attempts = 0;
  f.targetNode.sendInfrastructureControlFrames = async () => {
    attempts++;
    throw new Error('permanent relay failure');
  };
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal(attempts, 1);
    assert.equal(diagnostics.filter(({ marker }) => marker === '[zlink.runtime.relocation.delivery_failed]').length, 1);
    assert.equal((await f.replies.rows())[0].state, 'alreadyTerminal');
  } finally {
    clearTimeout(stopTimer);
    shutdown.abort(new Error('test complete'));
    stopObserving();
    await f.target.dispose();
    const closed = assert.rejects(f.pending.promise);
    f.requester.close();
    await closed;
  }
});

test('terminal reply relay permanent delivery failure releases sessionOrder for later replies', async () => {
  const client = [];
  const f = await fixture('C', false, 'A', false, client);
  void f.pending.promise.catch(() => {});
  const target = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      sendBoundSession: async () => SubmitResult.Ok,
      closeBoundSession: async () => {}
    },
    'C',
    11n
  );
  f.targetNode.sessionOrder = target.sessionOrder;
  const binding = f.stream.binding;
  const order = [];
  const diagnostics = [];
  const stopObserving = observeDiagnosticSubmissions((record) => diagnostics.push(record));
  const shutdown = new AbortController();
  f.target.options.shutdownSignal = () => shutdown.signal;
  const stopTimer = setTimeout(() => shutdown.abort(new Error('test stopped')), 1000);
  let attempts = 0;
  f.targetNode.sendInfrastructureControlFrames = async () => {
    attempts++;
    throw new Error('permanent relay failure');
  };
  try {
    const relay = f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    const followUp = target.sessionOrder.submit(binding, async () => {
      order.push('next');
    });
    await Promise.all([relay, followUp]);
    assert.equal(attempts, 1);
    assert.equal(diagnostics.filter(({ marker }) => marker === '[zlink.runtime.relocation.delivery_failed]').length, 1);
    assert.equal((await f.replies.rows())[0].state, 'alreadyTerminal');
    assert.deepEqual(order, ['next']);
    assert.equal(target.sessionOrder.retained.size, 0);
    assert.equal(target.sessionOrder.lanes.size, 0);
  } finally {
    clearTimeout(stopTimer);
    shutdown.abort(new Error('test complete'));
    stopObserving();
    target.close();
    await f.target.dispose();
    const closed = assert.rejects(f.pending.promise);
    f.requester.close();
    await closed;
  }
});

test('the requester registry tracks only requests awaiting direct or relayed results', async () => {
  const f = await fixture();
  const direct = [f.startRequest(), f.startRequest()];
  const results = Promise.all([f.pending.promise, ...direct.map(({ pending }) => pending.promise)]);
  try {
    assert.equal(f.requester.pendingOperationCount, 3);
    for (const request of direct) request.replyDirectly();
    await Promise.all(direct.map(({ pending }) => pending.promise));
    assert.equal(f.requester.pendingOperationCount, 1);
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal((await results).length, 3);
    assert.equal(f.requester.pendingOperationCount, 0);
    assert.equal(f.requester.nextMaintenanceDeadlineMs(), Infinity);
  } finally {
    await f.target.dispose();
    f.requester.close();
    await results.catch(() => {});
  }
});

for (const local of [false, true]) {
  test(`accepted Actor source keeps the same reference in the mailbox and dispatch origin (local=${local})`, async () => {
    let queued;
    let admitted;
    const admission = new Promise((resolve) => {
      admitted = resolve;
    });
    const job = { close() {} };
    const owner = { takeInitial: () => job, close() {} };
    let ingressHandler;
    const raw = {
      setServiceIngress(handler) {
        ingressHandler = handler;
      },
      topology: { peer: () => ({ descriptor: { lifecycleGeneration: 7n } }) },
      peerLifecycleGeneration: () => 7n,
      mailbox: {
        tryEnqueue(record) {
          queued = record;
          admitted();
          return true;
        }
      },
      reserveLocalIngress: async () => owner
    };
    const runtime = new ServiceStatefulRuntime(raw, 'B', 8n);
    const actor = runtime.createActor('actor').ref;
    const source = {
      ownerId: local ? 'owner-B' : 'owner-A',
      leaseGeneration: 9n,
      nodeRid: local ? 'B' : 'A',
      nodeGeneration: local ? 8n : 7n
    };
    let reads = 0;
    runtime.setRequestSourceAcceptance(() => {
      reads++;
      return source;
    });
    try {
      if (local) {
        const pending = runtime.requestToActor(
          actor,
          { packetName: 'Probe', contentType: 'application/json', payload: Buffer.from('{}') },
          1000
        );
        await admission;
        assert.equal(reads, 0);
        assert.equal(
          await queued.sourcePreparationOwner.prepareDispatch(queued, new AbortController().signal),
          true
        );
        assert.strictEqual(queued.requestSource, source);
        assert.strictEqual(queued.stateful.messageFollowOrigin.requestSource, source);
        assert.equal(queued.stateful.messageFollowOrigin.originalReplyRouteId, pending.id);
        queued.stateful.reply(RequestResult.Ok, 0);
        await pending.promise;
      } else {
        const ingress = {
          sourceRoutingId: 'A',
          sourceNodeGeneration: 7n,
          requestSequence: 500n,
          command: wire.M6bServiceWireCommand.actorRequest,
          flags: 0,
          applicationJobOwner: owner,
          parts: [
            wire.encodeActorHeader(
              'actorRequest',
              {
                actor,
                targetNodeGeneration: 8n,
                authorityOwnerGeneration: 1n,
                ownerLeaseGeneration: 1n
              },
              91n,
              undefined,
              undefined,
              { high: 7n, low: 15n },
              0,
              { packetName: 'Probe', contentType: 'application/json' }
            ),
            Buffer.from('{}')
          ]
        };
        ingress.wire = decodeServiceWireFields(ingress.parts).value;
        assert.equal(await ingressHandler(ingress), 'application');
        assert.equal(reads, 0);
        assert.equal(
          await queued.sourcePreparationOwner.prepareDispatch(queued, new AbortController().signal),
          true
        );
        assert.strictEqual(queued.requestSource, source);
        assert.strictEqual(queued.stateful.messageFollowOrigin.requestSource, source);
        assert.equal(queued.stateful.messageFollowOrigin.originalReplyRouteId, 91n);
        assert.strictEqual(ingress.requestSource, source);
      }
      assert.equal(reads, 1);
    } finally {
      runtime.close();
    }
  });
}

test('result CAS rejection forbids reply and leaves the row accepted', async () => {
  const f = await fixture();
  f.replies.provider.write = async () => {
    throw new TypeError('injected result CAS failure');
  };
  try {
    await assert.rejects(
      f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: true,
        response: {}
      }),
      /injected result CAS failure/
    );
    assert.equal((await f.replies.rows())[0].state, 'accepted');
    assert.equal(f.relays.length, 0);
  } finally {
    void f.pending.promise.catch(() => {});
    f.requester.close();
  }
});

test('lost ACK CAS response rereads the terminal row without a second relay', async () => {
  const f = await fixture();
  const write = f.replies.provider.write.bind(f.replies.provider);
  let lost = 0;
  f.replies.provider.write = async (batch, signal) => {
    const result = await write(batch, signal);
    if (JSON.parse(Buffer.from(batch.mutations[0].bytes)).state === 'terminalReceived') {
      lost++;
      throw new Error('injected lost ACK CAS response');
    }
    return result;
  };
  try {
    await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
      index: 0,
      ok: true,
      response: { answer: 42 }
    });
    assert.equal(lost, 1);
    assert.equal(f.relays.length, 1);
    assert.equal((await f.replies.rows())[0].state, 'terminalReceived');
  } finally {
    await f.target.dispose();
    void f.pending.promise.catch(() => {});
    f.requester.close();
  }
});

for (const lease of [
  { kind: 'missing' },
  {
    kind: 'found',
    token: { ownerId: 'owner-A', leaseGeneration: 10n },
    storeNow: new Date(0),
    leaseExpiresAt: new Date(1000)
  },
  {
    kind: 'found',
    token: { ownerId: 'owner-A', leaseGeneration: 9n },
    storeNow: new Date(1000),
    leaseExpiresAt: new Date(1000)
  }
])
  test(`exact requester lease terminal: ${lease.kind}-${lease.token?.leaseGeneration}`, async () => {
    const f = await fixture();
    f.targetStore.readOwnerLease = async () => lease;
    try {
      await f.target.relayTerminalReply('mesh', f.stage, f.coordinator, 1n, f.packet, {
        index: 0,
        ok: true,
        response: {}
      });
      assert.equal((await f.replies.rows())[0].state, 'sourceLeaseExpired');
      assert.equal(f.relays.length, 0);
    } finally {
      void f.pending.promise.catch(() => {});
      f.requester.close();
    }
  });

test('Relocate deadline ends the caller while durable terminal delivery continues', async () => {
  const f = await fixture();
  const deadline = new AbortController();
  deadline.abort(new Error('Relocate deadline'));
  try {
    await f.target.relayTerminalReply(
      'mesh',
      f.stage,
      f.coordinator,
      1n,
      f.packet,
      { index: 0, ok: true, response: { answer: 42 } },
      deadline.signal
    );
    assert.equal((await f.pending.promise).terminalResult, RequestResult.Ok);
    assert.equal((await f.replies.rows())[0].state, 'terminalReceived');
  } finally {
    void f.pending.promise.catch(() => {});
    f.requester.close();
  }
});
