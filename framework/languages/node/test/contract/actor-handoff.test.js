const deferred = require('./helpers/deferred.cjs');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const assert = require('node:assert/strict');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const actorHandoff = require('../../packages/framework/dist/runtime/actors/actor-handoff');
const messageFollow = require('../../packages/framework/dist/runtime/actors/actor-message-follow-context');
const routingIds = require('../../packages/framework/dist/runtime/routing-id');
const { ZLinkSpotActorPacketDispatch } = require('../../packages/framework/dist/runtime/spots/spot-actor-packet-dispatch');
const { dispatchActorPacketInMailbox } = require('../../packages/framework/dist/runtime/spots/spot-actor-admission-coordinator');
const {
  decodeStatefulHeader,
  encodeActorHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeServiceWireFields
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  decodeMultipartParts,
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkActorSerialExecutor
} = require('../../packages/framework/dist/runtime/actors/actor-mailbox');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  releaseApplicationJobPermitBeforeHandler,
  runWithApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');

function frame(value) {
  return [zlink.Message.from(`header:${value}`), zlink.Message.from(value)];
}

test('an empty transferred prefix retains arrivals from target restore until dispatch opens', async () => {
  const { coordinator } = harness();
  const executed = [];
  let open;
  const start = new Promise((resolve) => {
    open = resolve;
  });
  const requestParts = frame('direct');
  const sendParts = frame('followed');
  coordinator.beginProvisional('actor-1', 1n);
  const request = coordinator.capture(
    'remote',
    'actor-1',
    requestParts,
    true,
    undefined,
    actorRef(),
    undefined,
    {
      sourceNodeRid: 'caller',
      originalOperation: { high: 7n, low: 13n },
      originalReplyRouteId: 1n,
      target: {
        actor: { actorId: 'actor-1', nodeRid: 'source-node', generation: 1n },
        targetNodeGeneration: 1n,
        authorityOwnerGeneration: 2n,
        ownerLeaseGeneration: 1n
      }
    }
  );
  assert.notEqual(request, undefined);
  const requestResult = request.then(
    (response) => ({ response }),
    (error) => ({ error })
  );
  try {
    const [pending] = coordinator.snapshot('actor-1');
    assert.equal(pending.messageFollowContext.targetOwner.authorityOwnerGeneration, '2');
    const admission = coordinator.admitTransferredPrefix(
      'actor-1',
      1n,
      [],
      (records) => ({
        terminal: (async () => {
          for (const record of records) {
            record.onWithdrawable(() => false);
            await record.preparation.prepare(new AbortController().signal);
            await record.drain(async (parts) => {
              const value = parts[1].data().toString();
              executed.push(value);
              return value;
            });
          }
        })()
      }),
      undefined,
      start,
      () => assert.fail('live arrivals retain their own terminal')
    );
    await coordinator.capture('remote', 'actor-1', sendParts, false, undefined, actorRef());
    assert.deepEqual(executed, []);
    assert.equal(coordinator.snapshot('actor-1').length, 2);
    open();
    assert.deepEqual(await requestResult, { response: 'direct' });
    await admission.terminal;
    assert.deepEqual(executed, ['direct', 'followed']);
    assert.equal(coordinator.isActive('actor-1'), false);
  } finally {
    open();
    coordinator.cancel('actor-1');
    requestParts.forEach((part) => part.close());
    sendParts.forEach((part) => part.close());
  }
});

test('a followed Session disconnect completes in the published Actor turn', async () => {
  const { DefaultZLinkActorContext } = require('../../packages/framework/dist/runtime/actors/actor-context');
  const { encodeSessionDisconnected } = require('../../packages/framework/dist/runtime/actors/session-disconnected-wire');
  const { ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET } = require('../../packages/framework/dist/runtime/actors/actor-packet-relay-wire');
  const { coordinator } = harness();
  const state = new framework.ZLinkActorRuntimeState('actor-1');
  const actor = { context: new DefaultZLinkActorContext(state) };
  let callbacks = 0;
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: {},
    spotId: () => 'room',
    registry: {},
    resolveActor: () => actor,
    onDisconnectActor: async () => {
      assert.equal(state.boundSession.bindingGeneration, 7n);
      callbacks++;
    }
  });
  const parts = [
    zlink.Message.from(streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Raw,
      flags: streamProtocol.ZLinkStreamHeaderFlags.HasRequestSeq,
      requestSeq: 1n,
      name: ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET,
      metadata: new Map()
    })),
    zlink.Message.from(encodeSessionDisconnected('session-owner', 4n, 7n))
  ];
  const publication = deferred();
  const confirmed = deferred();
  coordinator.beginProvisional('actor-1', 1n);
  try {
    const reply = coordinator.capture(
      'remote', 'actor-1', parts, true, undefined,
      contextRef(parts, {
        request: true,
        hopCount: 1,
        sourceOwner: ownerFence('previous', 9n),
        targetOwner: sourceOwnerFence(),
        visitedOwners: [
          messageFollow.messageFollowOwnerFenceKey(ownerFence('previous', 9n)),
          messageFollow.messageFollowOwnerFenceKey(sourceOwnerFence())
        ]
      }), undefined,
      {
        sourceNodeRid: 'source-node',
        originalOperation: { high: 7n, low: 13n },
        originalReplyRouteId: 1n,
        target: {
          actor: { actorId: 'actor-1', nodeRid: 'source-node', generation: 1n },
          targetNodeGeneration: 1n,
          authorityOwnerGeneration: 2n,
          ownerLeaseGeneration: 1n
        }
      },
      undefined, confirmed.resolve, undefined, async () => {}
    );
    assert.notEqual(reply, undefined);
    await confirmed.promise;
    const admission = coordinator.admitTransferredPrefix(
      'actor-1', 1n, [],
      (records) => ({
        terminal: (async () => {
          for (const record of records) {
            record.onWithdrawable(() => false);
            await record.preparation.prepare(new AbortController().signal);
            await record.drain((packet) =>
              dispatch.dispatch(undefined, 'remote', 'actor-1', packet, true)
            );
          }
        })()
      }),
      undefined, publication.promise, () => assert.fail('the requester owns the reply')
    );
    assert.equal(coordinator.snapshot('actor-1').length, 1);
    assert.equal(callbacks, 0);
    state.installBoundSessionBinding({
      routerChannelId: 'route', targetNodeRid: 'session-owner', spotId: 'room',
      sessionRid: 'session', sessionOwnerId: 'session-owner-id', sessionOwnerLeaseGeneration: 8n,
      sessionNodeRid: 'session-owner', sessionOwnerNodeGeneration: 4n, bindingGeneration: 7n
    });
    publication.resolve();
    assert.notEqual(await reply, undefined);
    await admission.terminal;
    assert.equal(callbacks, 1);
    assert.equal(state.boundSession, undefined);
  } finally {
    publication.resolve();
    coordinator.cancel('actor-1');
    parts.forEach((part) => part.close());
  }
});

test('transferred prefix terminal waits for the original requester delivery', async () => {
  const source = harness().coordinator;
  source.beginProvisional('actor-1', 1n);
  const parts = frame('completion');
  const pending = source.capture('remote', 'actor-1', parts, true, undefined, actorRef());
  const ended = assert.rejects(pending);
  const nextParts = frame('next');
  await source.capture('remote', 'actor-1', nextParts, false, undefined, actorRef());
  const packets = source.snapshot('actor-1');
  let drained = 0;
  const target = harness().coordinator;
  let deliver;
  const delivery = new Promise((resolve) => {
    deliver = resolve;
  });
  let observed = false;
  const admission = target.admitTransferredPrefix(
    'actor-1',
    1n,
    packets,
    (records) => ({
      terminal: (async () => {
        for (const record of records) {
          await record.preparation.prepare(new AbortController().signal);
          await record.drain(async () => {
            drained++;
            return 'result';
          });
        }
      })()
    }),
    undefined,
    Promise.resolve(),
    async () => {
      observed = true;
      await delivery;
    }
  );
  let terminal = false;
  void admission.terminal.then(() => {
    terminal = true;
  });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(observed, true);
    assert.equal(drained, 2, 'request delivery must not hold the next FIFO handler');
    assert.equal(terminal, false, 'handler completion alone cannot end delivery ownership');
    deliver();
    await admission.terminal;
    assert.equal(terminal, true);
  } finally {
    deliver();
    source.cancel('actor-1');
    await ended;
    parts.forEach((part) => part.close());
    nextParts.forEach((part) => part.close());
  }
});

test('relocation captures the original requester fence and reply route', async () => {
  const { coordinator } = harness();
  coordinator.beginProvisional('actor-1', 1n);
  const parts = frame('original-request');
  const source = { ownerId: 'requester-A', leaseGeneration: 9n, nodeRid: 'A', nodeGeneration: 7n };
  const pending = coordinator.capture(
    'remote',
    'actor-1',
    parts,
    true,
    undefined,
    actorRef(),
    undefined,
    {
      sourceNodeRid: 'A',
      originalOperation: { high: 7n, low: 15n },
      originalReplyRouteId: 12n,
      requestSource: source
    }
  );
  const ended = assert.rejects(pending);
  try {
    const [packet] = coordinator.snapshot('actor-1');
    assert.deepEqual(packet.source, {
      ownerId: 'requester-A',
      ownerLeaseGeneration: '9',
      nodeRid: 'A',
      nodeGeneration: '7',
      replyRouteId: '12'
    });
    assert.strictEqual(packet.messageFollowOrigin.requestSource, source);
    const {
      encodeHandoffQueuedMessages,
      decodeQueuedHandoffPacket
    } = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
    const restoredC = decodeQueuedHandoffPacket(encodeHandoffQueuedMessages([packet])[0]);
    const restoredD = decodeQueuedHandoffPacket(encodeHandoffQueuedMessages([restoredC])[0]);
    assert.deepEqual(restoredD.source, packet.source);
    assert.deepEqual(restoredD.messageFollowOrigin.requestSource, source);
  } finally {
    coordinator.cancel('actor-1');
    parts.forEach((part) => part.close());
    await ended;
  }
});

test('a queued request moving B to C to D leaves terminal delivery to D and original A', async () => {
  const b = harness();
  b.coordinator.begin('actor-1', 1n);
  const parts = frame('original-A');
  const source = { ownerId: 'owner-A', leaseGeneration: 9n, nodeRid: 'A', nodeGeneration: 7n };
  const pending = b.coordinator.capture(
    'remote',
    'actor-1',
    parts,
    true,
    undefined,
    actorRef(),
    undefined,
    {
      sourceNodeRid: 'A',
      originalOperation: { high: 7n, low: 15n },
      originalReplyRouteId: 12n,
      requestSource: source
    }
  );
  const backlog = b.coordinator.snapshot('actor-1');
  b.coordinator.complete('actor-1', target('C'), targetActorRef('C'), [], ownerFence('C', 2n));
  assert.equal(await pending, actorHandoff.RELOCATED_REQUEST_OWNED_BY_REQUESTER);
  assert.equal(b.coordinator[inspectRuntime]().replyRouteCount, 0);
  parts.forEach((part) => part.close());
  const c = harness();
  const cTerminals = [];
  let releaseQueue;
  let openStart;
  const queueTerminal = new Promise((resolve) => {
    releaseQueue = resolve;
  });
  const start = new Promise((resolve) => {
    openStart = resolve;
  });
  const cAdmission = c.coordinator.admitTransferredPrefix(
    'actor-1',
    1n,
    backlog,
    (records) => {
      records.forEach((record) => record.onWithdrawable(() => true));
      return { terminal: queueTerminal };
    },
    undefined,
    start,
    (...args) => cTerminals.push(args)
  );
  try {
    c.coordinator.begin('actor-1', 1n);
    const second = c.coordinator.snapshot('actor-1');
    assert.deepEqual(second[0].source, backlog[0].source);
    c.coordinator.complete('actor-1', target('D'), targetActorRef('D'), [], ownerFence('D', 3n));
    assert.equal(
      cTerminals.length,
      0,
      'C transferred the queued record and must not emit a terminal'
    );
    const d = harness();
    const dTerminals = [];
    const dAdmission = d.coordinator.admitTransferredPrefix(
      'actor-1',
      1n,
      second,
      (records) => ({
        terminal: (async () => {
          for (const record of records) {
            await record.preparation.prepare(new AbortController().signal);
            await record.drain(async () => ({ answer: 42 }));
          }
        })()
      }),
      undefined,
      Promise.resolve(),
      (...args) => dTerminals.push(args)
    );
    await dAdmission.terminal;
    assert.equal(dTerminals.length, 1);
    assert.equal(dTerminals[0][0].source.nodeRid, 'A');
    assert.deepEqual(dTerminals[0][1].response, { answer: 42 });
  } finally {
    releaseQueue();
    openStart();
    await cAdmission.terminal;
  }
});

test('relocation keeps the original requester binary RID across serialization', async () => {
  const { coordinator } = harness();
  const { decodeRoutingId, routingIdsEqual } = routingIds;
  const rid = decodeRoutingId('\ufffd', 'ff');
  const source = { ownerId: 'owner-A', leaseGeneration: 9n, nodeRid: rid, nodeGeneration: 7n };
  coordinator.begin('actor-1', 1n);
  const parts = frame('binary-requester');
  const pending = coordinator.capture(
    'remote',
    'actor-1',
    parts,
    true,
    undefined,
    actorRef(),
    undefined,
    {
      sourceNodeRid: rid,
      originalOperation: { high: 7n, low: 15n },
      originalReplyRouteId: 12n,
      requestSource: source
    }
  );
  const ended = assert.rejects(pending);
  try {
    const {
      encodeHandoffQueuedMessages,
      decodeQueuedHandoffPacket
    } = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
    const [packet] = coordinator.snapshot('actor-1');
    const restored = decodeQueuedHandoffPacket(encodeHandoffQueuedMessages([packet])[0]);
    assert.equal(routingIdsEqual(restored.messageFollowOrigin.requestSource.nodeRid, rid), true);
    assert.equal(
      routingIdsEqual(
        restored.messageFollowOrigin.requestSource.nodeRid,
        decodeRoutingId('\ufffd', 'fe')
      ),
      false
    );
  } finally {
    coordinator.cancel('actor-1');
    parts.forEach((part) => part.close());
    await ended;
  }
});

for (const origin of ['local', 'remote']) {
  test(`durable Actor source replay preserves the ${origin} ingress origin`, async () => {
    const { coordinator } = harness();
    const queue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
    );
    coordinator.beginProvisional('actor-1', 1n);
    const parts = frame('held');
    try {
      const initial = await queue.acquire(undefined, origin);
      await runWithApplicationJobPermit(initial, () =>
        coordinator.capture(origin, 'actor-1', parts, false, undefined, actorRef())
      );
    } finally {
      parts.forEach((part) => part.close());
    }
    const observed = [];
    const admission = coordinator.admitDeferredPrefix(
      'actor-1',
      (records) => ({
        terminal: (async () => {
          for (const record of records) {
            await record.preparation.prepare(new AbortController().signal);
            await record.drain(async () => undefined);
          }
        })()
      }),
      async (signal, retainedOrigin) => {
        observed.push(retainedOrigin);
        const permit = await queue.acquire(signal, retainedOrigin);
        return {
          run(operation) {
            return runWithApplicationJobPermit(permit, operation);
          },
          cancel() {
            permit.releaseAfterInternalProcessing();
          }
        };
      }
    );
    await admission.terminal;
    assert.deepEqual(observed, [origin]);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  });
}

for (const origin of ['local', 'remote']) {
  test(`permitless Actor capture preserves the ${origin} ingress origin`, async () => {
    const { coordinator } = harness();
    const queue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
    );
    coordinator.beginProvisional('actor-1', 1n);
    const parts = frame('held');
    try {
      await coordinator.capture(origin, 'actor-1', parts, false, undefined, actorRef());
    } finally {
      parts.forEach((part) => part.close());
    }
    const observed = [];
    const admission = coordinator.admitDeferredPrefix(
      'actor-1',
      (records) => ({
        terminal: (async () => {
          for (const record of records) {
            await record.preparation.prepare(new AbortController().signal);
            await record.drain(async () => undefined);
          }
        })()
      }),
      async (signal, retainedOrigin) => {
        observed.push(retainedOrigin);
        const permit = await queue.acquire(signal, retainedOrigin);
        return {
          run(operation) {
            return runWithApplicationJobPermit(permit, operation);
          },
          cancel() {
            permit.releaseAfterInternalProcessing();
          }
        };
      }
    );
    await admission.terminal;
    assert.deepEqual(observed, [origin]);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  });
}

function actorRef(generation = 1n) {
  return {
    nodeRid: zlink.RoutingId.from('source'),
    actorId: 'actor-1',
    objectGeneration: generation,
    meshName: 'mesh'
  };
}

function target(name = 'target') {
  return {
    routerChannelId: 'mesh',
    targetNodeRid: zlink.RoutingId.from(`${name}-node`),
    spotId: zlink.RoutingId.from(`${name}-spot`),
    spotKind: framework.ZLinkSpotKind.User,
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 2n,
    targetOwnerId: `${name}-owner`,
    ownerLeaseGeneration: 1n
  };
}

function targetActorRef(name = 'target', generation = 1n) {
  return {
    nodeRid: zlink.RoutingId.from(`${name}-node`),
    actorId: 'actor-1',
    objectGeneration: generation,
    meshName: 'mesh'
  };
}

function ownerFence(name, authorityOwnerGeneration) {
  return messageFollow.ownerFence({
    ownerId: `${name}-owner`,
    ownerLeaseGeneration: 1n,
    nodeRid: `${name}-node`,
    nodeGeneration: 1n,
    authorityOwnerGeneration
  });
}

function sourceOwnerFence(authorityOwnerGeneration = 1n) {
  return messageFollow.ownerFence({
    meshName: 'mesh',
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'source-node',
    nodeGeneration: 1n,
    authorityOwnerGeneration
  });
}

function contextRef(parts, options = {}) {
  const source = options.sourceOwner ?? sourceOwnerFence();
  const context = {
    operationId: options.operationId ?? '11111111111111111111111111111111',
    objectGeneration: String(options.objectGeneration ?? 1n),
    sourceOwner: source,
    targetOwner: options.targetOwner ?? source,
    deadlineUnixMs: options.deadlineUnixMs,
    correlationId: options.request
      ? (options.correlationId ?? '22222222222222222222222222222222')
      : undefined,
    replyRouteId: options.request
      ? (options.replyRouteId ?? '33333333333333333333333333333333')
      : undefined,
    request: options.request ?? false,
    hopCount: options.hopCount ?? 0,
    visitedOwners: options.visitedOwners ?? [
      messageFollow.messageFollowOwnerFenceKey(options.targetOwner ?? source)
    ],
    payloadChecksumSha256: messageFollow.actorMessageFollowPayloadChecksum(parts)
  };
  const decoded = messageFollow.decodeActorMessageFollowContext(context);
  return messageFollow.attachActorMessageFollowContext(
    options.actorRef ?? actorRef(BigInt(context.objectGeneration)),
    decoded
  );
}

test('Actor request preserves wire deadline across relay', () => {
  const route = {
    actor: { nodeRid: zlink.RoutingId.from('target'), actorId: 'alice', generation: 1n },
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n
  };
  for (const deadlineUnixMs of [undefined, 1n, 5000n, 2n ** 63n - 1n]) {
    const wire = {
      kind: 'actorRequest',
      operation: { high: 1n, low: 2n },
      hopCount: 1,
      deadlineUnixMs
    };
    const parts = [Buffer.from('a'), Buffer.from('b')];
    const { record } = decodeFollowRelay(route, parts, wire, { id: 1n });
    assert.equal(record.deadlineUnixMs, deadlineUnixMs);
    assert.throws(
      () => decodeFollowRelay(route, parts, { ...wire, deadlineUnixMs: 0n }, { id: 1n }),
      /nonzero-u64/
    );
  }
});

function decodeFollowRelay(route, parts, wire, requestOperation) {
  const head = encodeActorHeader(
    wire.kind,
    route,
    requestOperation?.id,
    undefined,
    wire.boundSession,
    wire.operation,
    wire.hopCount,
    {
      packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
      contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
    },
    wire.deadlineUnixMs
  );
  const { value, payload } = decodeServiceWireFields([head, encodeMultipartPayload(parts)]);
  return {
    record: decodeStatefulHeader(value),
    parts: decodeMultipartParts(payload, (part) => part)
  };
}

function harness(messageFollowDurationMs = 30, requestReply, onMessageFollowRelayed, sendResult) {
  const followed = [];
  const followRecords = [];
  const markers = [];
  let currentGeneration = 2n;
  let currentNodeRid = 'target-node';
  let currentOwner = ownerFence('target', 2n);
  let sourceStateAvailable = true;
  let sourceLookupCount = 0;
  let replyHostOwnerId = 'source-owner';
  let replyHostOwnerLeaseGeneration = 1n;
  let replyHostNodeRid = 'source-node';
  let replyHostNodeRidHex = Buffer.from(replyHostNodeRid).toString('hex');
  let replyHostNodeGeneration = 1n;
  let requestSource = {
    meshName: 'mesh',
    objectGeneration: 1n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'source-node',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  };
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    async relayMessageFollow(actor, route, parts, wire, requestOperation) {
      if (wire.kind === 'actorRequest') {
        return requestReply?.(actor, route, parts, wire, requestOperation);
      }
      if (sendResult?.status === 'routeNotConnected') {
        throw new Error('Actor relay route is not connected');
      }
      const relay = decodeFollowRelay(route, parts, wire);
      followRecords.push(relay.record);
      followed.push(relay.parts[1].toString());
    },
    messageFollowDurationMs,
    isStaleActorRef: (_actorId, ref) => ref.objectGeneration !== currentGeneration,
    isCurrentActorRef: (_actorId, ref) =>
      ref.objectGeneration === currentGeneration && String(ref.nodeRid) === currentNodeRid,
    isCurrentHandoffTarget: (_actorId, spotId) => spotId === 'target-spot',
    currentOwnerFence: () => currentOwner,
    requestSource: () => {
      sourceLookupCount += 1;
      if (!sourceStateAvailable) throw new Error('Actor source state was removed.');
      return requestSource;
    },
    validateReplySource: (source) =>
      source.ownerId === replyHostOwnerId &&
      source.ownerLeaseGeneration === replyHostOwnerLeaseGeneration &&
      source.nodeRid === replyHostNodeRid &&
      source.nodeRidHex === replyHostNodeRidHex &&
      source.nodeGeneration === replyHostNodeGeneration,
    onMessageFollowRelayed,
    onMarker: (marker, actorId, index, context) => markers.push({ marker, actorId, index, context })
  });
  return {
    coordinator,
    followed,
    followRecords,
    markers,
    setCurrentGeneration(value) {
      currentGeneration = value;
    },
    setCurrentNodeRid(value) {
      currentNodeRid = value;
    },
    setCurrentOwner(value) {
      currentOwner = value;
    },
    setRequestSource(value) {
      requestSource = { meshName: 'mesh', ...value };
      sourceStateAvailable = true;
      replyHostOwnerId = requestSource.ownerId;
      replyHostOwnerLeaseGeneration = requestSource.ownerLeaseGeneration;
      replyHostNodeRid = requestSource.nodeRid;
      replyHostNodeRidHex =
        requestSource.nodeRidHex ?? Buffer.from(requestSource.nodeRid).toString('hex');
      replyHostNodeGeneration = requestSource.nodeGeneration;
    },
    removeSourceState() {
      sourceStateAvailable = false;
    },
    setReplyHostOwnerLeaseGeneration(value) {
      replyHostOwnerLeaseGeneration = value;
    },
    setReplyHostNodeGeneration(value) {
      replyHostNodeGeneration = value;
    },
    sourceLookupCount() {
      return sourceLookupCount;
    }
  };
}

test('Message Follow one-way rejects a failed outbound submit without marking it relayed', async () => {
  const h = harness(30_000, undefined, undefined, { status: 'routeNotConnected' });
  h.coordinator.begin('actor-1', 1n);
  h.coordinator.snapshot('actor-1');
  h.coordinator.complete(
    'actor-1',
    target(),
    targetActorRef(),
    [],
    ownerFence('target', 2n)
  );
  const parts = frame('failed-follow-submit');
  const ref = { ...actorRef(), nodeRid: 'source-node' };
  try {
    await assert.rejects(
      h.coordinator.capture(
        'remote',
        'actor-1',
        parts,
        false,
        undefined,
        contextRef(parts, { actorRef: ref })
      ),
      /route is not connected/u
    );
    assert.equal(h.markers.some((entry) => entry.marker === 'message_follow_relay'), false);
  } finally {
    parts.forEach((part) => part.close());
  }
});

test('Message Follow one-way dispatch reports one dropped failure without reply or unhandled rejection', async () => {
  const errors = [];
  let replies = 0;
  const dispatch = new ZLinkSpotActorPacketDispatch({
    spot: {},
    spotId: () => 'previous-owner-spot',
    registry: {},
    resolveActor: () => undefined,
    onDisconnectActor: async () => {},
    dispatchErrors: {
      flow: { flowCreationEnabled: () => false, accepts: () => false },
      report: (event) => errors.push(event)
    },
    actorResponseSender: async () => { replies++; },
    actorErrorSender: async () => { replies++; }
  });
  const failure = new Error('route is not connected');
  const handoffRuntime = {
    capture: () => Promise.reject(failure)
  };
  const parts = [
    zlink.Message.from(streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Send,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: 0,
      name: 'Ping',
      metadata: new Map()
    })),
    zlink.Message.from('{}')
  ];
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  try {
    await assert.rejects(
      dispatchActorPacketInMailbox(
        async (operation) => operation(undefined),
        (serial) => dispatch.admitDelivery(
          serial,
          {
            origin: 'remote',
            actorId: 'actor-1',
            parts,
            returnResponse: false,
            fallbackActorRef: { actorId: 'actor-1', nodeRid: 'source', objectGeneration: 1n }
          },
          handoffRuntime
        )
      ),
      /route is not connected/u
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(replies, 0);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].action, 'drop');
    assert.equal(unhandled.length, 0);
  } finally {
    process.off('unhandledRejection', onUnhandled);
    parts.forEach((part) => part.close());
  }
});

test('Actor ingress lookup does not inspect unrelated actors or departed tenures', async () => {
  const h = harness(30_000);
  const reads = new Map();
  for (let index = 0; index < 128; index++) {
    const actorId = index < 64 ? `other-${index}` : 'actor-1';
    const generation = BigInt(index + 1);
    h.setRequestSource({
      objectGeneration: generation,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      nodeRid: 'source-node',
      nodeGeneration: 1n,
      authorityOwnerGeneration: 1n
    });
    const ref = {
      ...targetActorRef('target', generation),
      get actorId() {
        reads.set(index, (reads.get(index) ?? 0) + 1);
        return actorId;
      }
    };
    h.coordinator.begin(actorId, generation);
    h.coordinator.snapshot(actorId);
    h.coordinator.complete(actorId, target(), ref, [], ownerFence('target', 2n));
  }
  assert.equal(h.coordinator.messageFollowCount(), 128);
  assert.equal(h.coordinator.messageFollowCount('actor-1'), 64);
  const parts = frame('indexed-native');
  const ref = { ...actorRef(128n), nodeRid: 'source-node' };
  reads.clear();
  try {
    await h.coordinator.capture('remote', ref.actorId, parts, false, undefined, ref, undefined, {
      sourceNodeRid: 'caller',
      originalOperation: { high: 7n, low: 13n },
      originalReplyRouteId: 0n,
      target: {
        actor: {
          actorId: ref.actorId,
          nodeRid: ref.nodeRid,
          generation: ref.objectGeneration
        },
        targetNodeGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 1n
      }
    });
    assert.deepEqual(h.followed, ['indexed-native']);
    assert.deepEqual(
      [...reads.keys()].filter((index) => index !== 127),
      []
    );
    reads.clear();
    assert.equal(
      h.coordinator[inspectRuntime]().hasMessageFollowRoute('missing-actor', ref),
      false
    );
    assert.equal(h.coordinator[inspectRuntime]().hasMessageFollowRoute('actor-1', ref), true);
    assert.deepEqual(
      [...reads.keys()].filter((index) => index < 64),
      []
    );
  } finally {
    parts.forEach((part) => part.close());
  }
});

test('native fence lookup preserves contextual owner identity and replacement order', async () => {
  const h = harness(30_000);
  const sourceA = sourceOwnerFence();
  const sourceB = messageFollow.ownerFence({
    ...sourceA,
    ownerId: 'other-source-owner'
  });
  for (const [source, destination] of [
    [sourceA, 'first'],
    [sourceB, 'second'],
    [sourceA, 'replacement']
  ]) {
    h.setRequestSource({ ...source, objectGeneration: 1n });
    h.coordinator.begin('actor-1', 1n);
    h.coordinator.snapshot('actor-1');
    h.coordinator.complete(
      'actor-1',
      target(destination),
      targetActorRef(destination),
      [],
      ownerFence(destination, 2n)
    );
  }
  assert.equal(h.coordinator.messageFollowCount('actor-1'), 2);
  const parts = frame('owner-identity');
  const ref = { ...actorRef(), nodeRid: 'source-node' };
  try {
    await h.coordinator.capture('remote', ref.actorId, parts, false, undefined, ref, undefined, {
      sourceNodeRid: 'caller',
      originalOperation: { high: 7n, low: 14n },
      originalReplyRouteId: 0n,
      target: {
        actor: { actorId: ref.actorId, nodeRid: ref.nodeRid, generation: 1n },
        targetNodeGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 1n
      }
    });
    await h.coordinator.capture(
      'remote',
      ref.actorId,
      parts,
      false,
      undefined,
      contextRef(parts, { actorRef: ref, sourceOwner: sourceB })
    );
    assert.deepEqual(
      h.markers
        .filter((entry) => entry.marker === 'message_follow_relay')
        .map((entry) => entry.context.targetOwner.ownerId),
      ['replacement-owner', 'second-owner']
    );
    assert.deepEqual(
      h.followRecords.map((record) => String(record.target.actor.nodeRid)),
      ['replacement-node', 'second-node']
    );
    await assert.rejects(
      h.coordinator.capture(
        'remote',
        ref.actorId,
        parts,
        false,
        undefined,
        contextRef(parts, {
          actorRef: ref,
          sourceOwner: { ...sourceA, ownerId: 'missing-owner' }
        })
      ),
      { kind: framework.ZLinkFrameworkErrorKind.Unavailable }
    );
  } finally {
    parts.forEach((part) => part.close());
  }
});

test('native Actor ingress retains its exact source fence across a completed Join', async () => {
  const h = harness(30_000);
  h.setCurrentGeneration(1n);
  h.coordinator.begin('actor-1', 1n);
  h.coordinator.snapshot('actor-1');
  h.coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  const parts = frame('native-after-join');
  const ref = { ...actorRef(), nodeRid: 'source-node' };
  const origin = {
    sourceNodeRid: 'caller',
    originalOperation: { high: 7n, low: 11n },
    originalReplyRouteId: 0n,
    target: {
      actor: { actorId: ref.actorId, nodeRid: ref.nodeRid, generation: ref.objectGeneration },
      targetNodeGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerLeaseGeneration: 1n
    }
  };
  try {
    for (const field of [
      'targetNodeGeneration',
      'authorityOwnerGeneration',
      'ownerLeaseGeneration'
    ]) {
      await assert.rejects(
        h.coordinator.capture('remote', ref.actorId, parts, false, undefined, ref, undefined, {
          ...origin,
          target: { ...origin.target, [field]: 99n }
        }),
        { kind: framework.ZLinkFrameworkErrorKind.Unavailable }
      );
    }
    await h.coordinator.capture(
      'remote',
      ref.actorId,
      parts,
      false,
      undefined,
      ref,
      undefined,
      origin
    );
    await h.coordinator.capture(
      'remote',
      ref.actorId,
      parts,
      false,
      undefined,
      ref,
      undefined,
      origin
    );
    assert.deepEqual(h.followed, ['native-after-join']);
    const [record] = h.followRecords;
    assert.deepEqual(record.operation, { high: 7n, low: 11n });
    assert.equal(record.target.actor.generation, 1n);
    assert.equal(record.target.authorityOwnerGeneration, 2n);
    const { context } = h.markers.find((entry) => entry.marker === 'message_follow_relay');
    assert.equal(context.sourceOwner.authorityOwnerGeneration, '1');
  } finally {
    parts.forEach((part) => part.close());
  }
});

test('native ingress for a departed tenure follows that route while a successor Join is active', async () => {
  const h = harness(30_000);
  h.setCurrentGeneration(1n);
  h.coordinator.begin('actor-1', 1n);
  h.coordinator.snapshot('actor-1');
  h.coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  h.setRequestSource({
    meshName: 'mesh',
    objectGeneration: 1n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'source-node',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 3n
  });
  h.setCurrentNodeRid('source-node');
  h.setCurrentOwner(sourceOwnerFence(3n));
  h.coordinator.begin('actor-1', 1n);
  const parts = frame('departed-tenure');
  const ref = { ...actorRef(), nodeRid: 'source-node' };
  try {
    await h.coordinator.capture('remote', ref.actorId, parts, false, undefined, ref, undefined, {
      sourceNodeRid: 'caller',
      originalOperation: { high: 7n, low: 12n },
      originalReplyRouteId: 0n,
      target: {
        actor: { actorId: ref.actorId, nodeRid: ref.nodeRid, generation: ref.objectGeneration },
        targetNodeGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 1n
      }
    });
    assert.deepEqual(h.followed, ['departed-tenure']);
    assert.deepEqual(h.coordinator.snapshot(ref.actorId), []);
  } finally {
    h.coordinator.cancel(ref.actorId);
    parts.forEach((part) => part.close());
  }
});

test('handoff admission requires committed source and target owner fences', () => {
  let sourceLookupCount = 0;
  const invalidGeneration = new framework.ZLinkActorHandoffCoordinator({
    requestSource() {
      sourceLookupCount += 1;
      return {
        meshName: 'mesh',
        objectGeneration: 1n,
        ownerId: 'source-owner',
        ownerLeaseGeneration: 1n,
        nodeRid: 'source-node',
        nodeGeneration: 1n,
        authorityOwnerGeneration: 1n
      };
    },
    validateReplySource: () => true
  });
  assert.throws(() => invalidGeneration.begin('actor-1', 0n), /positive source ObjectGeneration/u);
  assert.equal(sourceLookupCount, 0);
  assert.equal(invalidGeneration.isActive('actor-1'), false);

  const replacedSource = new framework.ZLinkActorHandoffCoordinator({
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 2n,
      ownerId: 'replacement-owner',
      ownerLeaseGeneration: 2n,
      nodeRid: 'replacement-node',
      nodeGeneration: 2n,
      authorityOwnerGeneration: 2n
    }),
    validateReplySource: () => true
  });
  assert.throws(
    () => replacedSource.begin('actor-1', 1n),
    /source ObjectGeneration changed from 1 to 2/u
  );
  assert.equal(replacedSource.isActive('actor-1'), false);

  const missingSource = new framework.ZLinkActorHandoffCoordinator({
    requestSource() {
      throw new Error('source fence unavailable');
    },
    validateReplySource: () => true
  });
  assert.throws(() => missingSource.begin('actor-1', 1n), /source fence unavailable/);

  const { coordinator } = harness();
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  const incompleteTarget = {
    ...target(),
    targetOwnerId: undefined,
    ownerLeaseGeneration: undefined
  };
  assert.throws(
    () => coordinator.complete('actor-1', incompleteTarget, targetActorRef(), []),
    /committed target owner fence/
  );
  assert.equal(coordinator.isActive('actor-1'), true);
  coordinator.cancel('actor-1');
});

test('in-flight handoff preserves moving packet arrival order in the commit backlog', async () => {
  const { coordinator, markers } = harness();
  coordinator.begin('actor-1', 1n);
  for (const value of ['P1', 'P2', 'P3']) {
    const parts = frame(value);
    await coordinator.capture('remote', 'actor-1', parts, false, undefined, actorRef());
    parts.forEach((part) => part.close());
  }

  const backlog = coordinator.snapshot('actor-1');
  assert.deepEqual(
    backlog.map((packet) => Buffer.from(packet.payload, 'base64').toString()),
    ['P1', 'P2', 'P3']
  );
  assert.deepEqual(
    backlog.map((packet) => packet.index),
    [0, 1, 2]
  );
  assert.deepEqual(
    markers.map((entry) => entry.marker),
    ['handoff_backlog', 'handoff_backlog', 'handoff_backlog']
  );
});

test('provisional Join ingress replays one-way packets through the source mailbox in order', async () => {
  const { coordinator } = harness();
  const replayed = [];
  const replay = async (parts) => {
    replayed.push(parts[1].data().toString());
  };
  coordinator.beginProvisional('actor-1', 1n);
  for (const value of ['P1', 'P2']) {
    const parts = frame(value);
    await coordinator.capture(
      'remote',
      'actor-1',
      parts,
      false,
      undefined,
      actorRef(),
      undefined,
      undefined,
      replay
    );
    parts.forEach((part) => part.close());
  }

  await coordinator.releaseDeferred('actor-1');
  assert.deepEqual(replayed, ['P1', 'P2']);
  assert.equal(coordinator.isActive('actor-1'), false);
});

test('rejected provisional Join releases its current Actor mailbox record before source replay', async () => {
  const { coordinator } = harness();
  const actorMailbox = new ZLinkActorSerialExecutor('actor-1', 'source-spot');
  const spotSerial = new ZLinkSpotSerialTurnExecutor(true, 'source-spot');
  const events = [];
  const detachedErrors = [];
  let applicationAdmissions = 0;
  let activeApplicationAdmissions = 0;
  let peakApplicationAdmissions = 0;
  let newerQueued;
  let newerParts;
  let replayedNewerResolve;
  const replayedNewer = new Promise((resolve) => {
    replayedNewerResolve = resolve;
  });
  const directReplay = (
    replayedParts,
    _returnResponse,
    _remoteBoundSessionTarget,
    _fallbackActorRef
  ) =>
    actorMailbox.execute(() =>
      spotSerial.execute(() => {
        const value = replayedParts[1].data().toString();
        events.push(`source:replayed:${value}`);
        if (value === 'newer') replayedNewerResolve();
      })
    );
  const replayInCurrentActorTurn = (
    replayedParts,
    _returnResponse,
    _remoteBoundSessionTarget,
    _fallbackActorRef
  ) =>
    spotSerial.execute(() => {
      const value = replayedParts[1].data().toString();
      events.push(`source:replayed:${value}`);
      if (value === 'newer') replayedNewerResolve();
    });
  const transfer = new ZLinkActorTransferRuntime({
    actorHandoff: coordinator,
    spotManager: () => ({
      admitSourceActorPacketPrefix(actorId, records) {
        return this.admitRoutedActorPacketPrefix(undefined, actorId, records);
      },
      admitRoutedActorPacketPrefix(_spotId, _actorId, records) {
        const terminals = actorMailbox.admitDurablePrefix(
          records.map((record) => ({
            operation: (executeChild) =>
              record.drain((...args) => executeChild(() => replayInCurrentActorTurn(...args))),
            preparation: record.preparation,
            workOptions: {
              onWithdrawable: record.onWithdrawable
            }
          }))
        );
        return { terminal: Promise.all(terminals).then(() => undefined) };
      },
      dispatchRoutedActorPacket(
        _origin,
        _spotId,
        actorId,
        replayedParts,
        returnResponse,
        remoteBoundSessionTarget,
        fallbackActorRef
      ) {
        return (
          coordinator.capture(
            'remote',
            actorId,
            replayedParts,
            returnResponse,
            remoteBoundSessionTarget,
            fallbackActorRef,
            undefined,
            undefined,
            directReplay
          ) ??
          directReplay(replayedParts, returnResponse, remoteBoundSessionTarget, fallbackActorRef)
        );
      }
    }),
    reportPostCommitError(error) {
      detachedErrors.push(error);
    },
    async prepareApplicationJob() {
      applicationAdmissions += 1;
      activeApplicationAdmissions += 1;
      peakApplicationAdmissions = Math.max(peakApplicationAdmissions, activeApplicationAdmissions);
      let ready = true;
      return {
        async run(operation) {
          assert.equal(ready, true);
          ready = false;
          try {
            return await operation();
          } finally {
            activeApplicationAdmissions -= 1;
          }
        },
        cancel() {
          if (!ready) return;
          ready = false;
          activeApplicationAdmissions -= 1;
        }
      };
    }
  });
  try {
    const current = actorMailbox.execute(() =>
      spotSerial.execute(async () => {
        events.push('handler');
        coordinator.beginProvisional('actor-1', 1n);
        for (const value of ['held-1', 'held-2']) {
          const parts = frame(value);
          try {
            await coordinator.capture(
              'remote',
              'actor-1',
              parts,
              false,
              undefined,
              actorRef(),
              undefined,
              undefined,
              directReplay
            );
          } finally {
            parts.forEach((part) => part.close());
          }
        }
        events.push('release:start');
        await transfer.cancelDeferredActorHandoff(
          { context: { actorId: 'actor-1' } },
          { spotId: 'source-spot' }
        );
        events.push('release:end');
        newerParts = frame('newer');
        const captured = coordinator.capture(
          'remote',
          'actor-1',
          newerParts,
          false,
          undefined,
          actorRef(),
          undefined,
          undefined,
          directReplay
        );
        newerQueued = captured ?? directReplay(newerParts, false, undefined, actorRef());
      })
    );

    let timeout;
    try {
      await Promise.race([
        current,
        new Promise((_, reject) => {
          timeout = setTimeout(
            () =>
              reject(
                new Error(
                  `rejected Join replay deadlocked behind its current Actor mailbox record: ${events.join(',')}`
                )
              ),
            1_000
          );
        })
      ]);
    } finally {
      clearTimeout(timeout);
    }
    let replayTimeout;
    try {
      await Promise.race([
        Promise.all([newerQueued, replayedNewer]),
        new Promise((_, reject) => {
          replayTimeout = setTimeout(
            () => reject(new Error(`replayed backlog did not drain: ${events.join(',')}`)),
            1_000
          );
        })
      ]);
    } finally {
      clearTimeout(replayTimeout);
    }
    await actorMailbox.execute(() =>
      spotSerial.execute(() => {
        events.push('actor:next');
      })
    );

    assert.deepEqual(events, [
      'handler',
      'release:start',
      'release:end',
      'source:replayed:held-1',
      'source:replayed:held-2',
      'source:replayed:newer',
      'actor:next'
    ]);
    assert.deepEqual(detachedErrors, []);
    assert.equal(applicationAdmissions, 3);
    assert.equal(peakApplicationAdmissions, 1);
    assert.equal(coordinator.isActive('actor-1'), false);
  } finally {
    newerParts?.forEach((part) => part.close());
    await actorMailbox.close();
    await spotSerial.whenIdle();
  }
});

// #1771 and #1884: a record that runs while the previous deferred Join is
// still draining its durable prefix starts the next deferred Join. Ingress
// that arrives after the next Join completes stays behind the remaining
// durable record under a capacity-one host permit.
test('a running last prefix child does not retain later ingress as durable work', async () => {
  const { coordinator } = harness();
  const mailbox = new ZLinkActorSerialExecutor('actor-1', 'spot');
  coordinator.beginProvisional('actor-1', 1n);
  const first = frame('first');
  await coordinator.capture('remote', 'actor-1', first, false, undefined, actorRef());
  first.forEach((part) => part.close());
  let started;
  let finish;
  const running = new Promise((resolve) => {
    started = resolve;
  });
  const terminal = new Promise((resolve) => {
    finish = resolve;
  });
  const admission = coordinator.admitDeferredPrefix('actor-1', (records) => ({
    terminal: Promise.all(
      mailbox.admitDurablePrefix(
        records.map((record) => ({
          operation: (executeChild) =>
            record.drain(() =>
              executeChild(async () => {
                started();
                await terminal;
              })
            ),
          preparation: record.preparation,
          workOptions: { onWithdrawable: record.onWithdrawable }
        }))
      )
    ).then(() => undefined)
  }));
  await running;
  const later = frame('later');
  try {
    assert.equal(
      coordinator.capture('remote', 'actor-1', later, false, undefined, actorRef()),
      undefined
    );
  } finally {
    later.forEach((part) => part.close());
    finish();
  }
  await admission.terminal;
  await mailbox.close();
});

for (const firstJoin of ['accepted', 'rejected', 'transferred']) {
  test(`a record replayed after a ${firstJoin} deferred Join starts the next deferred Join`, async () => {
    const { coordinator } = harness();
    const queue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
    );
    const actorMailbox = new ZLinkActorSerialExecutor('actor-1', 'source-spot');
    const actor = { context: { actorId: 'actor-1' } };
    const state = { spotId: 'source-spot', nativeActorRef: { generation: 1n } };
    const events = [];
    const errors = [];
    const handlers = new Map();
    const lateIngress = [];
    const runHandler = async (value) => {
      releaseApplicationJobPermitBeforeHandler();
      events.push(value);
      await handlers.get(value)?.();
    };
    const transfer = new ZLinkActorTransferRuntime({
      actorHandoff: coordinator,
      spotManager: () => ({
        captureSourceActorPacketPrefix() {},
        admitSourceActorPacketPrefix(actorId, records) {
          return this.admitRoutedActorPacketPrefix(undefined, actorId, records);
        },
        admitRoutedActorPacketPrefix(_spotId, _actorId, records) {
          const terminals = actorMailbox.admitDurablePrefix(
            records.map((record) => ({
              operation: (executeChild) =>
                record.drain((parts) => {
                  const value = parts[1].data().toString();
                  return executeChild(() => runHandler(value));
                }),
              preparation: record.preparation,
              workOptions: {
                onWithdrawable: record.onWithdrawable
              }
            }))
          );
          return { terminal: Promise.all(terminals).then(() => undefined) };
        }
      }),
      reportPostCommitError(error) {
        errors.push(error);
      },
      async prepareApplicationJob(signal, origin) {
        const permit = await queue.acquire(signal, origin);
        return {
          run(operation) {
            return runWithApplicationJobPermit(permit, operation);
          },
          cancel() {
            permit.releaseAfterInternalProcessing();
          }
        };
      }
    });
    // Remote ingress acquires its host permit before the Actor FIFO claim.
    const ingress = async (value) => {
      const permit = await queue.acquire(undefined, 'remote');
      const parts = frame(value);
      try {
        return await runWithApplicationJobPermit(
          permit,
          () =>
            coordinator.capture('remote', 'actor-1', parts, false, undefined, actorRef()) ??
            actorMailbox.execute(() => runHandler(value))
        );
      } finally {
        parts.forEach((part) => part.close());
      }
    };
    const finishJoin = (outcome) =>
      outcome === 'accepted'
        ? transfer.completeDeferredActorHandoff(actor, { spotId: 'target-spot' }, actorRef())
        : transfer.cancelDeferredActorHandoff(actor, state);
    // The handler of the replayed record registers the next deferred Join,
    // which installs its provisional hold after the handler terminal and is
    // accepted with no held ingress.
    handlers.set('next-join', async () => {
      transfer.beginDeferredActorHandoff(actor, state);
      if (firstJoin !== 'rejected') {
        assert.deepEqual(
          coordinator
            .snapshot('actor-1')
            .map((packet) => Buffer.from(packet.payload, 'base64').toString()),
          ['held']
        );
      }
      await finishJoin('accepted');
      lateIngress.push(ingress('late'));
    });

    try {
      transfer.beginDeferredActorHandoff(actor, state);
      if (firstJoin !== 'rejected') {
        // #1771: a Spot send held by the first Join replays at the target.
        await ingress('next-join');
        await ingress('held');
        if (firstJoin === 'transferred') {
          const packets = coordinator.snapshot('actor-1');
          coordinator.cancel('actor-1');
          transfer.admitRelocationPrefix(actor, 1n, packets, Promise.resolve(), async () => {});
        } else {
          await finishJoin('accepted');
        }
      } else {
        // #1884: the rejected completion callback sends to its own Actor
        // before the source hold returns to the Actor FIFO.
        await ingress('held');
        lateIngress.push(actorMailbox.execute(() => runHandler('next-join')));
        await finishJoin('rejected');
      }

      const expected = ['next-join', 'held', 'late'];
      let timeout;
      try {
        await Promise.race([
          (async () => {
            while (events.length < expected.length && errors.length === 0) {
              await new Promise((resolve) => setImmediate(resolve));
            }
            await Promise.all(lateIngress);
          })(),
          new Promise((_, reject) => {
            timeout = setTimeout(
              () =>
                reject(
                  new Error(
                    `consecutive deferred Join did not drain: ${events.join(',')} ` +
                      `permits=${queue.snapshot().permitsInUse}`
                  )
                ),
              1_000
            );
          })
        ]);
      } finally {
        clearTimeout(timeout);
      }
      await actorMailbox.execute(() => undefined);
      await new Promise((resolve) => setImmediate(resolve));

      assert.deepEqual(errors.map(String), []);
      assert.deepEqual(events, expected);
      assert.equal(queue.snapshot().permitsInUse, 0n);
      assert.equal(coordinator.isActive('actor-1'), false);
    } catch (error) {
      // A stalled FIFO cannot close; report the first failure instead.
      void actorMailbox.close();
      throw error;
    }
    await actorMailbox.close();
  });
}

test('provisional Join ingress preserves request completion when replayed locally', async () => {
  const { coordinator } = harness();
  const parts = frame('request');
  const ref = contextRef(parts, { request: true });
  coordinator.beginProvisional('actor-1', 1n);
  const pending = coordinator.capture(
    'remote',
    'actor-1',
    parts,
    true,
    undefined,
    ref,
    undefined,
    undefined,
    async (_parts, returnResponse) => (returnResponse ? 'local-reply' : undefined)
  );
  parts.forEach((part) => part.close());

  await coordinator.releaseDeferred('actor-1');
  assert.equal(await pending, 'local-reply');
});

test('deferred Join release uses the direct Spot replay path without recapturing itself', async () => {
  const { coordinator } = harness();
  const replayed = [];
  const reported = [];
  let ordinaryDispatches = 0;
  let directDispatches = 0;
  const transfer = new ZLinkActorTransferRuntime({
    actorHandoff: coordinator,
    spotManager: () => ({
      admitSourceActorPacketPrefix(actorId, records) {
        return this.admitRoutedActorPacketPrefix(undefined, actorId, records);
      },
      admitRoutedActorPacketPrefix(_spotId, _actorId, records) {
        const terminals = records.map((record) =>
          record.drain(
            async (parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef) => {
              directDispatches += 1;
              const value = parts[1].data().toString();
              replayed.push(value);
              if (value === 'D2') throw new Error('observed direct replay failure');
              return returnResponse ? { remoteBoundSessionTarget, fallbackActorRef } : undefined;
            }
          )
        );
        return {
          terminal: Promise.allSettled(terminals).then((outcomes) => {
            const failed = outcomes.find((outcome) => outcome.status === 'rejected');
            if (failed !== undefined) throw failed.reason;
          })
        };
      },
      dispatchRoutedActorPacket(_origin) {
        ordinaryDispatches += 1;
        throw new Error('release replay re-entered ordinary handoff capture');
      },
      async dispatchRoutedActorPacketDirect(_origin, _spotId, _actorId, parts) {
        directDispatches += 1;
        const value = parts[1].data().toString();
        replayed.push(value);
        if (value === 'D2') throw new Error('observed direct replay failure');
      }
    }),
    reportPostCommitError(error) {
      reported.push(error);
    }
  });
  coordinator.beginProvisional('actor-1', 1n);
  for (const value of ['D1', 'D2']) {
    const parts = frame(value);
    await coordinator.capture('remote', 'actor-1', parts, false, undefined, actorRef());
    parts.forEach((part) => part.close());
  }

  await transfer.completeDeferredActorHandoff(
    { context: { actorId: 'actor-1' } },
    { spotId: 'target-spot' },
    actorRef()
  );
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(replayed, ['D1', 'D2']);
  assert.equal(directDispatches, 2);
  assert.equal(ordinaryDispatches, 0);
  assert.equal(reported.length, 1);
  assert.match(String(reported[0]), /observed direct replay failure/);
  assert.equal(coordinator.isActive('actor-1'), false);
});

test('release replay preserves typed request failures and observes one-way failures', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { coordinator, markers } = harness();
  const requestDeadlineUnixMs = Date.now() + 10;
  const requestParts = frame('expired-release');
  coordinator.beginProvisional('actor-1', 1n);
  const request = coordinator.capture(
    'remote',
    'actor-1',
    requestParts,
    true,
    undefined,
    contextRef(requestParts, {
      request: true,
      deadlineUnixMs: requestDeadlineUnixMs
    }),
    requestDeadlineUnixMs,
    undefined,
    async () => 'too-late'
  );
  const requestFailure = assert.rejects(
    request,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  requestParts.forEach((part) => part.close());
  // Capture owns the backlog before the original deadline.
  assert.equal(markers.filter((entry) => entry.marker === 'handoff_backlog').length, 1);
  assert.equal(coordinator.isActive('actor-1'), true);
  now += 20;
  t.mock.timers.tick(20);
  await coordinator.releaseDeferred('actor-1');
  await requestFailure;
  assert.equal(coordinator.isActive('actor-1'), false);

  coordinator.beginProvisional('actor-1', 1n);
  const sendParts = frame('failed-release-send');
  await coordinator.capture(
    'remote',
    'actor-1',
    sendParts,
    false,
    undefined,
    actorRef(),
    undefined,
    undefined,
    async () => {
      throw new Error('one-way replay failed');
    }
  );
  sendParts.forEach((part) => part.close());
  await assert.rejects(coordinator.releaseDeferred('actor-1'), /one-way replay failed/);
  assert.equal(coordinator.isActive('actor-1'), false);
});

test('durable request handoff returns its initial permit before capacity-one replay admission', async () => {
  const { coordinator } = harness();
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  coordinator.beginProvisional('actor-1', 1n);
  const parts = frame('capacity-one-request');
  const initialPermit = await queue.acquire(undefined, 'remote');
  initialPermit.markApplicationQueued(0);
  const ingress = runWithApplicationJobPermit(initialPermit, () =>
    coordinator.capture(
      'remote',
      'actor-1',
      parts,
      true,
      undefined,
      actorRef(),
      undefined,
      undefined,
      async () => 'capacity-one-reply'
    )
  );
  parts.forEach((part) => part.close());

  let replayAdmissions = 0;
  const release = coordinator.releaseDeferred('actor-1', undefined, async (operation) => {
    const permit = await queue.acquire(undefined, 'remote');
    permit.markApplicationQueued(0);
    replayAdmissions += 1;
    return await runWithApplicationJobPermit(permit, operation);
  });
  let timeout;
  try {
    const [, reply] = await Promise.race([
      Promise.all([release, ingress]),
      new Promise((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error('capacity-one handoff replay did not reacquire its permit')),
          1_000
        );
      })
    ]);
    assert.equal(reply, 'capacity-one-reply');
  } finally {
    clearTimeout(timeout);
  }
  assert.equal(replayAdmissions, 1);
  assert.equal(queue.snapshot().permitsInUse, 0n);
  assert.equal(coordinator.isActive('actor-1'), false);
});

test('a chained relocation closes the handoff without Follow and rejects the post-boundary request', async () => {
  const { coordinator, followed } = harness();
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  const held = frame('held-request');
  const pending = coordinator.capture('remote', 'actor-1', held, true, undefined, actorRef());
  const rejected = assert.rejects(
    pending,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  held.forEach((part) => part.close());
  coordinator.complete('actor-1', target(), targetActorRef(), [], null);
  await rejected;
  assert.equal(coordinator.isActive('actor-1'), false);
  assert.equal(coordinator.pendingCount('actor-1'), 0);
  assert.equal(coordinator.messageFollowCount(), 0);
  assert.deepEqual(followed, []);
});

test('Message Follow preserves operation identity and rejects an exhausted hop with its marker', async (t) => {
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const messageFollowDurationMs = 30;
  const { coordinator, followRecords, markers } = harness(messageFollowDurationMs);
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  const parts = frame('last-hop');
  const visited = Array.from({ length: 7 }, (_, index) =>
    messageFollow.messageFollowOwnerFenceKey(ownerFence(`visited-${index}`, BigInt(index + 10)))
  );
  visited.push(messageFollow.messageFollowOwnerFenceKey(sourceOwnerFence()));
  const ref = contextRef(parts, {
    operationId: '77777777777777777777777777777777',
    hopCount: 7,
    visitedOwners: visited
  });
  await coordinator.capture('remote', 'actor-1', parts, false, undefined, ref);
  parts.forEach((part) => part.close());
  assert.deepEqual(followRecords[0].operation, {
    high: 0x7777777777777777n,
    low: 0x7777777777777777n
  });
  assert.equal(followRecords[0].messageFollowHopCount, 8);
  assert.equal(followRecords[0].kind, 'actorSend');

  const loop = frame('loop');
  const exhaustedVisited = Array.from({ length: 8 }, (_, index) =>
    messageFollow.messageFollowOwnerFenceKey(ownerFence(`exhausted-${index}`, BigInt(index + 30)))
  );
  exhaustedVisited.push(messageFollow.messageFollowOwnerFenceKey(sourceOwnerFence()));
  const exhausted = contextRef(loop, {
    operationId: '88888888888888888888888888888888',
    hopCount: 8,
    visitedOwners: exhaustedVisited
  });
  await assert.rejects(
    coordinator.capture('remote', 'actor-1', loop, false, undefined, exhausted),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  loop.forEach((part) => part.close());
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_rejected'),
    true
  );

  // The same committed route rejects ingress at its original lifetime boundary.
  now += messageFollowDurationMs;
  const expiredParts = frame('expired-route');
  await assert.rejects(
    coordinator.capture(
      'remote',
      'actor-1',
      expiredParts,
      false,
      undefined,
      contextRef(expiredParts)
    ),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  expiredParts.forEach((part) => part.close());
  t.mock.timers.tick(messageFollowDurationMs);
  assert.equal(followRecords.length, 1);
});

test('Message Follow rejects repeated stale packets that do not carry the original immutable context', async () => {
  const { coordinator, followed, markers } = harness();
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));

  for (let attempt = 0; attempt < 2; attempt++) {
    const parts = frame('missing-context');
    const departedRef = {
      ...actorRef(1n),
      nodeRid: zlink.RoutingId.from('source-node')
    };
    await assert.rejects(
      coordinator.capture('remote', 'actor-1', parts, false, undefined, departedRef),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
    );
    parts.forEach((part) => part.close());
  }

  assert.deepEqual(followed, []);
  assert.equal(markers.filter((entry) => entry.marker === 'message_follow_rejected').length, 2);
});

for (const configured of [false, true]) {
  test(`Message Follow uses a local relay window (configured=${configured})`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
    t.mock.method(performance, 'now', () => Date.now());
    const {
      DEFAULT_REQUEST_TIMEOUT_MS
    } = require('../../packages/framework/dist/contracts/Configuration/Registration');
    const relayWindowMs = configured ? DEFAULT_REQUEST_TIMEOUT_MS / 2 : DEFAULT_REQUEST_TIMEOUT_MS;
    const { requestTimeoutMs } = framework.createFrameworkRegistration(
      configured ? { requestTimeoutMs: relayWindowMs } : {}
    );
    const clientTimeoutMs = 80;
    let entered;
    const admitted = new Promise((resolve) => {
      entered = resolve;
    });
    const requests = [];
    let completeRelay;
    const coordinator = new framework.ZLinkActorHandoffCoordinator({
      async relayMessageFollow(_actor, route, parts, wire, requestOperation) {
        requests.push({
          ...decodeFollowRelay(route, parts, wire, requestOperation),
          requestOperation
        });
        return new Promise((resolve) => {
          completeRelay = resolve;
          entered();
        });
      },
      messageFollowDurationMs: 1_000,
      requestTimeoutMs,
      requestSource: () => ({
        meshName: 'mesh',
        objectGeneration: 1n,
        ownerId: 'source-owner',
        ownerLeaseGeneration: 1n,
        nodeRid: 'source-node',
        nodeGeneration: 1n,
        authorityOwnerGeneration: 1n
      }),
      validateReplySource: () => true
    });
    coordinator.begin('actor-1', 1n);
    coordinator.snapshot('actor-1');
    coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));

    const deadlineUnixMs = Date.now() + clientTimeoutMs;
    const correlationId = 'dddddddddddddddddddddddddddddddd';
    const requestHeader = streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags:
        streamProtocol.ZLinkStreamHeaderFlags.HasRequestSeq |
        streamProtocol.ZLinkStreamHeaderFlags.HasMetadata |
        streamProtocol.ZLinkStreamHeaderFlags.HasCorrelationId,
      requestSeq: 19n,
      name: 'DeadlineRequest',
      metadata: streamProtocol.actorRequestDeadlineMetadata(deadlineUnixMs),
      correlationId
    });
    const parts = [
      zlink.Message.from(Buffer.from(requestHeader)),
      zlink.Message.from(Buffer.from(JSON.stringify({ marker: 'deadline' })))
    ];
    const reply = coordinator.capture(
      'remote',
      'actor-1',
      parts,
      true,
      undefined,
      contextRef(parts, {
        request: true,
        deadlineUnixMs,
        correlationId
      })
    );
    parts.forEach((part) => part.close());

    let terminal;
    const observed = reply.then(
      (value) => {
        terminal = { value };
      },
      (error) => {
        terminal = { error };
      }
    );
    try {
      await admitted;
      assert.equal(requests.length, 1);
      assert.equal(requests[0].requestOperation.deadlineMs, relayWindowMs);
      assert.equal(requests[0].record.kind, 'actorRequest');
      assert.equal(
        streamProtocol.decodeActorRequestDeadlineUnixMs(requests[0].parts[0]),
        deadlineUnixMs
      );
      const relayedHeader = streamProtocol.decodeStreamHeader(requests[0].parts[0]);
      assert.equal(relayedHeader.correlationId, correlationId);
      t.mock.timers.tick(clientTimeoutMs);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(terminal, undefined, 'the original client deadline does not expire a relay hop');
      t.mock.timers.tick(relayWindowMs - clientTimeoutMs - 1);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(terminal, undefined, 'the relay remains pending before its local window');
      t.mock.timers.tick(1);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(terminal?.error?.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    } finally {
      completeRelay('late');
      await observed;
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.equal(terminal.error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
  });
}

test('Message Follow admits a request whose client deadline has already expired', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1_000 });
  t.mock.method(performance, 'now', () => Date.now());
  let requests = 0;
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    async relayMessageFollow() {
      requests += 1;
      return 'reply';
    },
    messageFollowDurationMs: 1_000,
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 1n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      nodeRid: 'source-node',
      nodeGeneration: 1n,
      authorityOwnerGeneration: 1n
    }),
    validateReplySource: () => true
  });
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));

  const parts = frame('expired');
  const deadlineUnixMs = Date.now() - 1;
  try {
    assert.equal(
      await coordinator.capture(
        'remote',
        'actor-1',
        parts,
        true,
        undefined,
        contextRef(parts, { request: true, deadlineUnixMs }),
        deadlineUnixMs
      ),
      'reply'
    );
    assert.equal(requests, 1);
  } finally {
    parts.forEach((part) => part.close());
  }
});

test('accepted handoff rejects an expired request before replay queue admission', async () => {
  const { coordinator } = harness();
  coordinator.begin('actor-1', 1n);
  const parts = frame('expired-accepted');
  const pending = coordinator.capture(
    'remote',
    'actor-1',
    parts,
    true,
    undefined,
    actorRef(1n),
    Date.now() - 1
  );
  parts.forEach((part) => part.close());
  await assert.rejects(
    pending,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  const backlog = coordinator.snapshot('actor-1');
  assert.equal(backlog.length, 0);
  coordinator.cancel('actor-1');
});

test('Message Follow route has no relocation-specific 1024-message admission cap', async () => {
  const markers = [];
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    relayMessageFollow: async () => new Promise(() => {}),
    messageFollowDurationMs: 60_000,
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 1n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      nodeRid: 'source-node',
      nodeGeneration: 1n,
      authorityOwnerGeneration: 1n
    }),
    validateReplySource: () => true,
    onMarker: (marker, actorId, index) => markers.push({ marker, actorId, index })
  });
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  for (let index = 0; index < 1024; index++) {
    const parts = frame(`queued-${index}`);
    void coordinator.capture(
      'remote',
      'actor-1',
      parts,
      false,
      undefined,
      contextRef(parts, {
        operationId: (index + 1).toString(16).padStart(32, '0')
      })
    );
    parts.forEach((part) => part.close());
  }
  const beyondFormerCap = frame('beyond-former-cap');
  const accepted = coordinator.capture(
    'remote',
    'actor-1',
    beyondFormerCap,
    false,
    undefined,
    contextRef(beyondFormerCap, { operationId: 'ffffffffffffffffffffffffffffffff' })
  );
  beyondFormerCap.forEach((part) => part.close());
  assert.equal(accepted instanceof Promise, true);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_rejected'),
    false
  );
});

test('Message Follow rejects an ActorRef generation mismatch as InvalidOperation', async () => {
  const { coordinator } = harness();
  coordinator.begin('actor-1', 1n);
  const parts = frame('generation-mismatch');
  const mismatched = contextRef(parts, {
    objectGeneration: 2n,
    actorRef: actorRef(1n)
  });

  await assert.rejects(
    coordinator.capture('remote', 'actor-1', parts, false, undefined, mismatched),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
  parts.forEach((part) => part.close());
  coordinator.cancel('actor-1');
});

test('packets captured after the commit snapshot use Message Follow after backlog completion', async () => {
  const { coordinator, followed } = harness();
  coordinator.begin('actor-1', 1n);
  const backlogParts = frame('B1');
  await coordinator.capture('remote', 'actor-1', backlogParts, false, undefined, actorRef());
  backlogParts.forEach((part) => part.close());
  const backlog = coordinator.snapshot('actor-1');

  const directParts = frame('D1');
  await coordinator.capture('remote', 'actor-1', directParts, false, undefined, actorRef());
  directParts.forEach((part) => part.close());
  assert.deepEqual(followed, []);

  coordinator.complete(
    'actor-1',
    target(),
    targetActorRef(),
    backlog.map((packet) => ({ index: packet.index, ok: true })),
    ownerFence('target', 2n)
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(followed, ['D1']);
});

test('bound-session packets keep one sequence across snapshot and Message Follow activation', async () => {
  const { coordinator, followed, followRecords } = harness();
  const sessionTarget = {
    routerChannelId: 'session-mesh',
    targetNodeRid: zlink.RoutingId.from('session-node'),
    spotId: zlink.RoutingId.from('session-spot')
  };
  const sessionOrigin = (sequence) => ({
    sourceNodeRid: 'session-node',
    originalOperation: { high: 7n, low: sequence },
    originalReplyRouteId: 0n,
    boundSession: { sessionRid: 'session-rid', bindingGeneration: 2n, sequence }
  });
  coordinator.begin('actor-1', 1n);
  for (const value of ['S1', 'S2']) {
    const parts = frame(value);
    await coordinator.capture(
      'remote', 'actor-1', parts, false, sessionTarget, actorRef(), undefined,
      sessionOrigin(BigInt(value.slice(1)))
    );
    parts.forEach((part) => part.close());
  }
  const backlog = coordinator.snapshot('actor-1');
  const s3 = frame('S3');
  await coordinator.capture(
    'remote', 'actor-1', s3, false, sessionTarget, actorRef(), undefined, sessionOrigin(3n)
  );
  s3.forEach((part) => part.close());
  coordinator.complete(
    'actor-1',
    target(),
    targetActorRef(),
    backlog.map((packet) => ({ index: packet.index, ok: true })),
    ownerFence('target', 2n)
  );
  const s4 = frame('S4');
  await coordinator.capture(
    'remote', 'actor-1', s4, false, sessionTarget, contextRef(s4), undefined, sessionOrigin(4n)
  );
  s4.forEach((part) => part.close());
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(
    backlog.map((packet) => Buffer.from(packet.payload, 'base64').toString()).concat(followed),
    ['S1', 'S2', 'S3', 'S4']
  );
  assert.equal(backlog[0].remoteBoundSessionTarget.routerChannelId, 'session-mesh');
  assert.deepEqual(
    backlog.map((packet) => packet.messageFollowOrigin.boundSession.sequence)
      .concat(followRecords.map((record) => record.boundSession.sequence)),
    [1n, 2n, 3n, 4n]
  );
  for (const record of followRecords) {
    assert.equal(record.boundSession.sessionRid, 'session-rid');
    assert.equal(record.boundSession.bindingGeneration, 2n);
  }
});

test('precommit abort returns the seal-era ingress hold to the source queue in order', async () => {
  const { coordinator } = harness();
  const replayed = [];
  coordinator.begin('actor-1', 1n);
  for (const value of ['H1', 'H2', 'H3']) {
    const parts = frame(value);
    await coordinator.capture('remote', 'actor-1', parts, false, undefined, actorRef());
    parts.forEach((part) => part.close());
  }

  await coordinator.releaseCanceled('actor-1', async (parts) => {
    replayed.push(parts[1].data().toString());
  });
  assert.deepEqual(replayed, ['H1', 'H2', 'H3']);
  assert.equal(coordinator.isActive('actor-1'), false);
});

test('precommit abort drains appended ingress once through a single release task', async () => {
  const { coordinator } = harness();
  const replayed = [];
  let admissions = 0;
  let activeAdmissions = 0;
  let peakAdmissions = 0;
  let unblockFirstAdmission;
  let firstAdmissionStartedResolve;
  const firstAdmissionStarted = new Promise((resolve) => {
    firstAdmissionStartedResolve = resolve;
  });
  const firstAdmissionBlocked = new Promise((resolve) => {
    unblockFirstAdmission = resolve;
  });
  const admission = async (operation) => {
    admissions += 1;
    activeAdmissions += 1;
    peakAdmissions = Math.max(peakAdmissions, activeAdmissions);
    try {
      if (admissions === 1) {
        firstAdmissionStartedResolve();
        await firstAdmissionBlocked;
      }
      return await operation();
    } finally {
      activeAdmissions -= 1;
    }
  };
  const replay = async (parts, returnResponse) => {
    const value = parts[1].data().toString();
    replayed.push(value);
    return returnResponse ? `reply:${value}` : undefined;
  };

  coordinator.begin('actor-1', 1n);
  const requestParts = frame('P1');
  const request = coordinator.capture(
    'remote',
    'actor-1',
    requestParts,
    true,
    undefined,
    actorRef()
  );
  requestParts.forEach((part) => part.close());
  const secondParts = frame('P2');
  await coordinator.capture('remote', 'actor-1', secondParts, false, undefined, actorRef());
  secondParts.forEach((part) => part.close());

  const firstRelease = coordinator.releaseCanceled('actor-1', replay, admission);
  await firstAdmissionStarted;
  const newerParts = frame('newer');
  await coordinator.capture('remote', 'actor-1', newerParts, false, undefined, actorRef());
  newerParts.forEach((part) => part.close());
  const duplicateRelease = coordinator.releaseCanceled('actor-1', replay, admission);
  coordinator.cancel('actor-1');
  unblockFirstAdmission();

  await Promise.all([firstRelease, duplicateRelease]);
  assert.equal(await request, 'reply:P1');
  assert.deepEqual(replayed, ['P1', 'P2', 'newer']);
  assert.equal(admissions, 3);
  assert.equal(peakAdmissions, 1);
  assert.equal(coordinator.isActive('actor-1'), false);
});

test('a sealed Session route refuses a connection-bound send at capture and keeps it out of the backlog', async () => {
  const { coordinator } = harness();
  const sessionTarget = {
    routerChannelId: 'session-mesh',
    targetNodeRid: zlink.RoutingId.from('session-node'),
    spotId: zlink.RoutingId.from('session-spot')
  };
  coordinator.begin('actor-1', 1n);
  const preSeal = frame('S1');
  await coordinator.capture('remote', 'actor-1', preSeal, false, sessionTarget, actorRef());
  preSeal.forEach((part) => part.close());

  coordinator.sealConnectionBoundIngress('actor-1');
  const postSeal = frame('S2');
  await assert.rejects(
    coordinator.capture('remote', 'actor-1', postSeal, false, sessionTarget, actorRef()),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  postSeal.forEach((part) => part.close());

  const direct = frame('D1');
  await coordinator.capture('remote', 'actor-1', direct, false, undefined, actorRef());
  direct.forEach((part) => part.close());

  const backlog = coordinator.snapshot('actor-1');
  assert.deepEqual(
    backlog.map((packet) => Buffer.from(packet.payload, 'base64').toString()),
    ['S1', 'D1']
  );
  coordinator.cancel('actor-1');
});

test('Message Follow relays before duration expiry and prunes route and stale records after removal', async (t) => {
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { coordinator, followed, markers } = harness(10);
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));

  const inside = frame('G1');
  await coordinator.capture('remote', 'actor-1', inside, false, undefined, contextRef(inside));
  inside.forEach((part) => part.close());
  assert.deepEqual(followed, ['G1']);

  now += 20;
  t.mock.timers.tick(20);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_route_removed'),
    true
  );
  assert.equal(coordinator.messageFollowCount('actor-1'), 0);

  // The stale-tenure records live only as long as the follow window: a late
  // send no longer receives a terminal stale verdict here and returns to the
  // normal resolution path instead.
  const outside = frame('G2');
  assert.equal(
    coordinator.capture('remote', 'actor-1', outside, false, undefined, contextRef(outside)),
    undefined
  );
  outside.forEach((part) => part.close());
  assert.deepEqual(followed, ['G1']);
  assert.equal(coordinator.isKnownStale(actorRef(1n)), false);
});

test('Message Follow notification suppression retries rejection and marks only accepted transport', async () => {
  let notificationAttempts = 0;
  let acceptNotification = false;
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    async relayMessageFollow() {},
    messageFollowDurationMs: 1_000,
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 1n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      nodeRid: 'source-node',
      nodeGeneration: 1n,
      authorityOwnerGeneration: 1n
    }),
    validateReplySource: () => true,
    onMessageFollowRelayed: async () => {
      notificationAttempts += 1;
      return acceptNotification;
    }
  });
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  const origin = {
    sourceNodeRid: zlink.RoutingId.from('ingress-source'),
    originalOperation: { high: 7n, low: 11n },
    originalReplyRouteId: 13n
  };

  const relay = async (value, operationId) => {
    const parts = frame(value);
    try {
      await coordinator.capture(
        'remote',
        'actor-1',
        parts,
        false,
        undefined,
        contextRef(parts, { operationId }),
        undefined,
        origin
      );
    } finally {
      parts.forEach((part) => part.close());
    }
  };

  await relay('retry-notification', '10101010101010101010101010101010');
  assert.equal(notificationAttempts, 1);
  acceptNotification = true;
  await relay('accepted-notification', '20202020202020202020202020202020');
  assert.equal(notificationAttempts, 2);
  await relay('suppressed-notification', '30303030303030303030303030303030');
  assert.equal(notificationAttempts, 2);
});

test('a returning tenure with a newer authority fence bypasses the departed stale record', async () => {
  const { coordinator, followed, markers, setRequestSource } = harness();
  setRequestSource({
    objectGeneration: 1n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'source',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  coordinator.begin('actor-1', 1n, 'source');
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));

  // A→B→A: the relocation preserved the ObjectGeneration, so the returning
  // tenure re-uses the departed (nodeRid, objectGeneration) pair — only its
  // authority fence is strictly newer than the recorded departure.
  const returnedFence = messageFollow.ownerFence({
    ownerId: 'returned-owner',
    ownerLeaseGeneration: 2n,
    nodeRid: 'source',
    nodeGeneration: 2n,
    authorityOwnerGeneration: 3n
  });
  const returned = frame('returned-tenure');
  assert.equal(
    coordinator.capture(
      'remote',
      'actor-1',
      returned,
      false,
      undefined,
      contextRef(returned, {
        sourceOwner: returnedFence,
        targetOwner: returnedFence
      })
    ),
    undefined
  );
  returned.forEach((part) => part.close());
  assert.deepEqual(followed, []);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_rejected'),
    false
  );
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_expired'),
    false
  );

  // A context that still addresses the departed tenure keeps following.
  const departedFence = messageFollow.ownerFence({
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'source',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  const departed = frame('departed-tenure');
  await coordinator.capture(
    'remote',
    'actor-1',
    departed,
    false,
    undefined,
    contextRef(departed, {
      sourceOwner: departedFence,
      targetOwner: departedFence
    })
  );
  departed.forEach((part) => part.close());
  assert.deepEqual(followed, ['departed-tenure']);
});

test('a Core-routed packet owned by the current actor bypasses an older Message Follow route', async () => {
  const { coordinator, followed, markers } = harness();
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));

  const current = frame('current-owner');
  assert.equal(
    coordinator.capture('remote', 'actor-1', current, false, undefined, actorRef(2n)),
    undefined
  );
  current.forEach((part) => part.close());

  assert.deepEqual(followed, []);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_relay'),
    false
  );
});

test('a current ActorRef bypasses an older same-generation route after returning to the node', async () => {
  const { coordinator, followed, markers, setCurrentGeneration, setCurrentNodeRid } = harness();
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete(
    'actor-1',
    target(),
    targetActorRef('target', 1n),
    [],
    ownerFence('target', 2n)
  );
  setCurrentGeneration(1n);
  setCurrentNodeRid(String(actorRef(1n).nodeRid));

  const current = frame('returned-owner');
  assert.equal(
    coordinator.capture('remote', 'actor-1', current, false, undefined, actorRef(1n)),
    undefined
  );
  current.forEach((part) => part.close());

  assert.deepEqual(followed, []);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_relay'),
    false
  );
});

test('an exact current-owner context bypasses an older Message Follow route', async () => {
  const { coordinator, followed, markers, setCurrentGeneration } = harness();
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  const currentFence = ownerFence('target', 2n);
  setCurrentGeneration(1n);
  coordinator.complete('actor-1', target(), targetActorRef(), [], currentFence);

  const current = frame('current-target');
  const owner = contextRef(current, {
    sourceOwner: currentFence,
    targetOwner: currentFence,
    actorRef: targetActorRef()
  });
  assert.equal(
    coordinator.capture('remote', 'actor-1', current, false, undefined, owner),
    undefined
  );
  current.forEach((part) => part.close());

  assert.deepEqual(followed, []);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_relay'),
    false
  );
});

test('chained relocation keeps exact source-owner routes with one ObjectGeneration', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
  t.mock.method(performance, 'now', () => Date.now());
  t.after(() => {
    t.mock.timers.reset();
    t.mock.restoreAll();
  });
  const { coordinator, followed, followRecords, setRequestSource } = harness(10);
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  const firstFence = ownerFence('first', 2n);
  coordinator.complete('actor-1', target('first'), targetActorRef('first', 1n), [], firstFence);
  assert.equal(coordinator.messageFollowCount('actor-1'), 1);

  setRequestSource({
    objectGeneration: 1n,
    ownerId: firstFence.ownerId,
    ownerLeaseGeneration: BigInt(firstFence.ownerLeaseGeneration),
    nodeRid: firstFence.nodeRid,
    nodeGeneration: BigInt(firstFence.nodeGeneration),
    authorityOwnerGeneration: BigInt(firstFence.authorityOwnerGeneration)
  });
  coordinator.begin('actor-1', 1n, 'first-node', 2n, 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete(
    'actor-1',
    target('second'),
    targetActorRef('second', 1n),
    [],
    ownerFence('second', 3n)
  );
  assert.equal(coordinator.messageFollowCount('actor-1'), 2);
  const packet = frame('chain');
  const sourceContext = contextRef(packet, {
    operationId: '44444444444444444444444444444444'
  });
  await coordinator.capture('remote', 'actor-1', packet, false, undefined, sourceContext);
  const [first] = followRecords;
  await coordinator.capture(
    'remote',
    'actor-1',
    packet,
    false,
    undefined,
    targetActorRef('first', 1n),
    undefined,
    {
      sourceNodeRid: 'source-node',
      originalOperation: first.operation,
      originalReplyRouteId: 0n,
      hopCount: first.messageFollowHopCount,
      target: first.target
    }
  );
  packet.forEach((part) => part.close());
  assert.deepEqual(followed, ['chain', 'chain']);
  assert.deepEqual(followRecords.map((record) => record.operation), [
    { high: 0x4444444444444444n, low: 0x4444444444444444n },
    { high: 0x4444444444444444n, low: 0x4444444444444444n }
  ]);
  assert.deepEqual(followRecords.map((record) => record.messageFollowHopCount), [1, 2]);
  assert.deepEqual(
    followRecords.map((record) => String(record.target.actor.nodeRid)),
    ['first-node', 'second-node']
  );

  t.mock.timers.tick(20);
  assert.equal(coordinator.messageFollowCount('actor-1'), 0);
});

test('duplicate Message Follow operation reaches the target exactly once', async () => {
  const { coordinator, followed } = harness(1_000);
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  const first = frame('deduplicated');
  const second = frame('deduplicated');
  const firstRef = contextRef(first, {
    operationId: '55555555555555555555555555555555'
  });
  const secondRef = contextRef(second, {
    operationId: '55555555555555555555555555555555'
  });

  await Promise.all([
    coordinator.capture('remote', 'actor-1', first, false, undefined, firstRef),
    coordinator.capture('remote', 'actor-1', second, false, undefined, secondRef)
  ]);
  first.forEach((part) => part.close());
  second.forEach((part) => part.close());
  assert.deepEqual(followed, ['deduplicated']);
});

test('Message Follow rejects a visited target owner before transport admission', async () => {
  const { coordinator, followed, markers } = harness(1_000);
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  const nextOwner = ownerFence('target', 2n);
  coordinator.complete('actor-1', target(), targetActorRef(), [], nextOwner);
  const parts = frame('loop');
  const source = sourceOwnerFence();
  const ref = contextRef(parts, {
    operationId: '66666666666666666666666666666666',
    sourceOwner: ownerFence('visited-origin', 9n),
    targetOwner: source,
    hopCount: 1,
    visitedOwners: [
      messageFollow.messageFollowOwnerFenceKey(nextOwner),
      messageFollow.messageFollowOwnerFenceKey(source)
    ]
  });
  await assert.rejects(
    coordinator.capture('remote', 'actor-1', parts, false, undefined, ref),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  parts.forEach((part) => part.close());
  assert.deepEqual(followed, []);
  assert.equal(
    markers.some((entry) => entry.marker === 'message_follow_rejected'),
    true
  );
});

test('hop-one ActorRequest with a stale Session binding returns an Unavailable terminal', async (t) => {
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
  const { decodeStatefulReply, encodeActorHeader } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const { ServiceWireFrameworkErrorCode } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
  const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  let ingress;
  let replyParts;
  const runtime = new ServiceStatefulRuntime({
    setServiceIngress(receive) { ingress = receive; },
    replyService(_record, parts) { replyParts = parts; }
  }, 'target-node', 5n);
  t.after(() => runtime.close());
  const actor = { actorId: 'bound-actor', nodeRid: 'target-node', generation: 3n };
  runtime.registry.restoreActor(
    actor,
    'actor-type',
    runtime.registry.createEntrySpot().ref,
    1n,
    7n
  );
  runtime.registry.installSessionBinding({
    actor,
    sessionRid: 'current-session',
    bindingGeneration: 2n,
    membershipEpoch: 1n,
    sessionOwnerNodeRid: 'session-owner',
    sessionOwnerNodeGeneration: 9n
  });
  const correlation = 0x1234n;
  const streamHeader = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 1n,
    name: 'Probe',
    metadata: new Map()
  });
  const parts = [
    encodeActorHeader(
      'actorRequest',
      {
        actor,
        targetNodeGeneration: 5n,
        authorityOwnerGeneration: 7n,
        ownerLeaseGeneration: 1n
      },
      correlation,
      undefined,
      { sessionRid: 'retired-session', bindingGeneration: 1n, sequence: 1n },
      { high: 0x1111n, low: 0x2222n },
      1,
      { packetName: 'Probe', contentType: 'application/json' }
    ),
    encodeMultipartPayload([streamHeader, '{}'])
  ];
  await ingress({
    ...decodeRouteMeshIngress(parts, true),
    sourceRoutingId: 'relay-node',
    parts
  });

  assert.ok(replyParts, 'the rejected forwarded request must receive a terminal reply');
  const reply = decodeStatefulReply(replyParts, correlation, 'actorRequest');
  assert.equal(reply.terminalResult, RequestResult.Conflict);
  assert.equal(reply.failureCode, ServiceWireFrameworkErrorCode.actorLocationStale);
  assert.equal(
    framework.wireReplyFailureException(reply.terminalResult, reply.failureCode, 'stale binding').kind,
    framework.ZLinkFrameworkErrorKind.Unavailable
  );
});

test('Java bound ActorSend golden enters the native Actor mailbox once', async (t) => {
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
  const { ReceiveKind } = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
  // Java protobuf, STREAM and multipart codecs produced the direct vector
  // (zlink-wire 334c3ea37d63). protoc encoded the variants from the same schema.
  const parts = [
    Buffer.from('c2016d0a0b090900000000000000100a100022190a056163746f7210031a016e210500000000000000280730082a070a0173100218033a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274', 'hex'),
    Buffer.from('0000000200000010f2010120094163746f72507573680201000000027b7d', 'hex')
  ];
  const mailbox = [];
  let ingress;
  const runtime = new ServiceStatefulRuntime({
    setServiceIngress(receive) { ingress = receive; },
    mailbox: { tryEnqueue(record) { mailbox.push(record); return true; } }
  }, 'n', 5n);
  t.after(() => runtime.close());
  const target = { actorId: 'actor', nodeRid: 'n', generation: 3n };
  runtime.registry.restoreActor(target, 'actor-type', runtime.registry.createEntrySpot().ref, 1n, 7n);
  runtime.registry.installSessionBinding({
    actor: target, sessionRid: 's', bindingGeneration: 2n, membershipEpoch: 1n,
    sessionOwnerNodeRid: 'session-owner', sessionOwnerNodeGeneration: 9n
  });
  const submit = (sourceRoutingId, head = parts[0]) => {
    const frames = [head, parts[1]];
    return ingress({
      ...decodeRouteMeshIngress(frames, false), sourceRoutingId, parts: frames,
      applicationJobOwner: { takeInitial: () => ({ close() {} }) }
    });
  };
  assert.equal(await submit('wrong-session-owner'), 'protocolError');
  assert.equal(await submit('session-owner'), 'application');
  assert.equal(await submit('session-owner'), 'application');
  const reversed = Buffer.from('c2016d0a0b090900000000000000100a100022190a056163746f7210031a016e210500000000000000280730082a070a0173100218023a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274', 'hex');
  assert.equal(await submit('session-owner', reversed), 'application');
  assert.equal(mailbox.length, 1);
  const [delivery] = mailbox;
  assert.equal(delivery.stateful.receiveKind, ReceiveKind.ActorSend);
  assert.deepEqual(delivery.stateful.targetActor, target);
  assert.deepEqual(delivery.stateful.messageFollowOrigin.originalOperation, { high: 9n, low: 10n });
  assert.deepEqual(delivery.stateful.messageFollowOrigin.boundSession, {
    sessionRid: 's', bindingGeneration: 2n, sequence: 3n
  });
  const [header, payload] = decodeMultipartParts(delivery.parts[1], (part) => part);
  const stream = streamProtocol.decodeStreamHeader(header);
  assert.equal(stream.kind, streamProtocol.ZLinkStreamMessageKind.Send);
  assert.equal(stream.name, 'ActorPush');
  assert.equal(stream.actorSlot, 513);
  assert.equal(payload.toString(), '{}');

  const reports = [];
  runtime.setDispatchErrorReporter({
    captureEnabled: () => true,
    flow: { flowCreationEnabled: () => false },
    report: (value) => reports.push(value)
  }, 'mesh');
  const forwarded = Buffer.from('c2016d0a0b090900000000000000100a100122190a056163746f7210031a016e210500000000000000280730082a070a0173100218043a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274', 'hex');
  assert.equal(await submit('previous-actor-owner', forwarded), 'application');
  assert.equal(mailbox.length, 2);
  assert.deepEqual(mailbox[1].stateful.messageFollowOrigin.boundSession, {
    sessionRid: 's', bindingGeneration: 2n, sequence: 4n
  });

  const stale = Buffer.from('c2016d0a0b090900000000000000100a100122190a056163746f7210031a016e210500000000000000280730082a070a0173100118053a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274', 'hex');
  const otherSession = Buffer.from('c2016d0a0b090900000000000000100a100122190a056163746f7210031a016e210500000000000000280730082a070a0178100218053a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274', 'hex');
  for (const head of [stale, otherSession]) {
    assert.equal(await submit('previous-actor-owner', head), 'dropped');
    assert.equal(reports.at(-1).error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
    assert.equal(mailbox.length, 2);
  }
});

test('positive Message Follow request returns one correlated reply and preserves typed errors', async () => {
  const relays = [];
  const contexts = [];
  const response = { accepted: true };
  let failure;
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    async relayMessageFollow(_actor, route, parts, wire, requestOperation) {
      const { record } = decodeFollowRelay(route, parts, wire, requestOperation);
      relays.push({ record, requestOperation });
      if (failure !== undefined) throw failure;
      return response;
    },
    onMarker(marker, _actor, _index, context) {
      if (marker === 'message_follow_relay') contexts.push(context);
    },
    messageFollowDurationMs: 1_000,
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 1n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      nodeRid: 'source-node',
      nodeGeneration: 1n,
      authorityOwnerGeneration: 1n
    }),
    validateReplySource: () => true
  });
  coordinator.begin('actor-1', 1n, 'source-node', 1n, 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  const request = frame('positive-request');
  const requestRef = contextRef(request, {
    operationId: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    request: true,
    correlationId: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
    replyRouteId: 'cccccccccccccccccccccccccccccccc',
    deadlineUnixMs: Date.now() + 10_000
  });
  assert.deepEqual(
    await coordinator.capture(
      'remote',
      'actor-1',
      request,
      true,
      undefined,
      requestRef,
      undefined,
      {
        sourceNodeRid: 'source-node',
        originalOperation: { high: 0xaaaaaaaaaaaaaaaan, low: 0xaaaaaaaaaaaaaaaan },
        originalReplyRouteId: 12n,
        deadlineUnixMs: 1n
      }
    ),
    {
      accepted: true
    }
  );
  request.forEach((part) => part.close());
  assert.equal(relays.length, 1);
  assert.equal(relays[0].record.kind, 'actorRequest');
  assert.equal(relays[0].record.correlation, relays[0].requestOperation.id);
  assert.equal(relays[0].record.deadlineUnixMs, 1n);
  assert.deepEqual(relays[0].record.operation, {
    high: 0xaaaaaaaaaaaaaaaan,
    low: 0xaaaaaaaaaaaaaaaan
  });
  assert.equal(contexts[0].correlationId, 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb');
  assert.equal(contexts[0].replyRouteId, 'cccccccccccccccccccccccccccccccc');

  failure = new framework.ZLinkFrameworkException(
    framework.ZLinkFrameworkErrorKind.Unavailable,
    'moving'
  );
  const failed = frame('typed-error');
  const failedRef = contextRef(failed, {
    operationId: 'dddddddddddddddddddddddddddddddd',
    request: true,
    deadlineUnixMs: Date.now() + 10_000
  });
  await assert.rejects(
    coordinator.capture('remote', 'actor-1', failed, true, undefined, failedRef),
    (error) => error === failure
  );
  failed.forEach((part) => part.close());
});

const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode: code
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { readActorCompletion } = require('../../packages/framework/dist/runtime/actors/actor-client');

for (const [kind, terminalResult, failureCode] of [
  ['Unavailable', RequestResult.InternalError, code.routeNotConnected],
  ['ShuttingDown', RequestResult.Terminated, 0],
  ['Unavailable', RequestResult.NotConnected, 0],
  ['DeadlineExceeded', RequestResult.TimedOut, 0],
  ['DeadlineExceeded', RequestResult.InternalError, code.workerTimedOut],
  ['InvalidOperation', RequestResult.InvalidState, 0],
  ['InternalFailure', RequestResult.InternalError, code.requestFailed],
  ['NotFound', RequestResult.NotFound, code.actorRouteNotFound]
]) {
  test(`Message Follow preserves Actor ${kind} (${terminalResult}, ${failureCode})`, async () => {
    const replies = await dispatchActorRequest((parts) =>
      followRequest(parts, { terminalResult, failureCode, parts: [] })
    );
    assert.deepEqual(replies, [{ terminalResult, failureCode, parts: [] }]);
    assert.throws(
      () => readActorCompletion(replies[0]),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind[kind]
    );
  });
}

test('Actor handler errors hide their message in an Error frame', () =>
  checkActorError(() => {
    throw new Error('handler failed');
  }, 'internal_failure', 'The request failed.')
);

test('Actor response encoding errors hide their message in an Error frame', () =>
  checkActorError(
    () => ({
      toJSON() {
        throw new Error('encode failed');
      }
    }),
    'internal_failure',
    'The request failed.'
  )
);

test('Message Follow preserves the target Error frame code and message', () => {
  const frame = streamProtocol.encodeStreamFrame(
    {
      kind: streamProtocol.ZLinkStreamMessageKind.Error,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      requestSeq: 1n,
      name: '',
      metadata: new Map()
    },
    Buffer.from(JSON.stringify({ code: 'unavailable', message: 'target unavailable' }))
  );
  return checkActorError(
    (parts) =>
      followRequest(parts, {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        parts: [zlink.Message.from(Buffer.from(frame))]
      }),
    'unavailable',
    'target unavailable'
  );
});

test('Actor handler rethrowing another request failure replies with an Error frame', () =>
  checkActorError(
    () =>
      readActorCompletion({
        terminalResult: RequestResult.TimedOut,
        failureCode: 0,
        parts: []
      }),
    'deadline_exceeded',
    `Actor request failed with request result ${RequestResult.TimedOut}.`
  )
);

test('Message Follow does not retry a reply that throws', async () => {
  const replies = [];
  await assert.rejects(dispatchActorRequest(() => ({ ok: true }), replies, true), /reply failed/);
  assert.deepEqual(replies.map((reply) => reply.terminalResult), [RequestResult.Ok]);
});

async function checkActorError(dispatch, code, message) {
  const replies = await dispatchActorRequest(dispatch);
  assert.equal(replies.length, 1);
  const [reply] = replies;
  assert.equal(reply.terminalResult, RequestResult.Ok);
  assert.equal(reply.parts.length, 1);
  const frame = streamProtocol.tryDecodeStreamFrame(reply.parts[0]);
  const header = streamProtocol.decodeStreamHeader(frame.header);
  assert.equal(header.kind, streamProtocol.ZLinkStreamMessageKind.Error);
  assert.deepEqual(JSON.parse(Buffer.from(frame.payload).toString()), { code, message });
}

function followRequest(parts, completion) {
  const {
    ZLinkMeshCompletionTable
  } = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
  const relay = new ZLinkActorPacketRelay({
    meshRouters: {},
    spotNodeRuntime: () => ({
      meshCompletionTable: () => new ZLinkMeshCompletionTable(),
      meshNode: () => ({
        requestToActor(target, parts, options, complete) {
          const { record } = decodeFollowRelay(
            options.routeFence,
            parts,
            { ...options.relay, kind: 'actorRequest' },
            options.requestOperation
          );
          assert.equal(record.kind, 'actorRequest');
          assert.equal(record.messageFollowHopCount, 1);
          const operationId = { high: 0n, low: record.correlation };
          complete({ operationId, terminalResult: completion.terminalResult }, () => completion);
          return operationId;
        }
      })
    })
  });
  const { coordinator } = harness(1_000, (...args) => relay.relayMessageFollow(...args));
  coordinator.begin('actor-1', 1n);
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  const ref = contextRef(parts, { request: true });
  return coordinator.capture('remote', 'actor-1', parts, true, undefined, ref);
}

async function dispatchActorRequest(dispatch, replies = [], replyThrows = false) {
  const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
  const { ReceiveKind } = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
  const spot = new DefaultZLinkSpotManager({
    spotFactories: [],
    detachedTaskRunner: {},
    dispatchEntryActorDelivery: ({ parts }) => dispatch(parts)
  });
  const header = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 1n,
    name: 'Probe',
    metadata: new Map()
  });
  const parts = [zlink.Message.from(Buffer.from(header)), zlink.Message.from('{}')];
  try {
    const owner = { spotId: null, actor: targetActorRef() };
    await spot.dispatchMeshActor('remote', 'mesh', owner, {
      kind: ReceiveKind.ActorRequest,
      sourceBindingGeneration: 0n,
      parts,
      reply(replyParts) {
        replies.push({ terminalResult: RequestResult.Ok, failureCode: 0, parts: replyParts });
        if (replyThrows) throw new Error('reply failed');
        return 0;
      },
      replyFailure(terminalResult, failureCode) {
        replies.push({ terminalResult, failureCode, parts: [] });
        return 0;
      }
    });
    return replies;
  } finally {
    parts.forEach((part) => part.close());
  }
}

test('operationless relocated reply route expires after the reply retention period', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { coordinator } = harness();
  const requestHeader = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 732n,
    name: 'HandoffRequest',
    metadata: new Map()
  });
  const parts = [
    zlink.Message.from(Buffer.from(requestHeader)),
    zlink.Message.from(Buffer.from('{}'))
  ];

  coordinator.begin('actor-1', 1n);
  const pendingReply = coordinator.capture('remote', 'actor-1', parts, true, undefined, actorRef());
  parts.forEach((part) => part.close());
  const [packet] = coordinator.snapshot('actor-1');
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  assert.equal(coordinator[inspectRuntime]().replyRouteCount, 1);

  let result;
  const outcome = pendingReply.then(
    () => {
      result = { status: 'resolved' };
    },
    (error) => {
      result = { status: 'rejected', error };
    }
  );
  assert.equal(packet.returnResponse, true);
  t.mock.timers.tick(24 * 60 * 60 * 1000);
  await Promise.resolve();

  assert.equal(coordinator[inspectRuntime]().replyRouteCount, 0);
  await Promise.race([outcome, Promise.resolve()]);
  assert.equal(result?.status, 'rejected');
  assert.equal(result.error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
});

test('in-flight request preserves framing, reply correlation, and the caller timeout', async () => {
  const { coordinator, setRequestSource } = harness();
  const requestHeader = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 731n,
    name: 'HandoffRequest',
    metadata: new Map([['trace-id', 'handoff-731']]),
    correlationId: 'caller-731'
  });
  const parts = [
    zlink.Message.from(Buffer.from(requestHeader)),
    zlink.Message.from(Buffer.from(JSON.stringify({ marker: 'R1' })))
  ];

  coordinator.begin('actor-1', 1n);
  const pendingReply = coordinator.capture('remote', 'actor-1', parts, true, undefined, actorRef());
  parts.forEach((part) => part.close());
  const backlog = coordinator.snapshot('actor-1');
  const replayHeader = streamProtocol.decodeStreamHeader(Buffer.from(backlog[0].header, 'base64'));

  assert.equal(backlog[0].returnResponse, true);
  assert.equal(replayHeader.kind, streamProtocol.ZLinkStreamMessageKind.Request);
  assert.equal(replayHeader.requestSeq, 731n);
  assert.equal(replayHeader.correlationId, 'caller-731');
  assert.equal(replayHeader.metadata.get('trace-id'), 'handoff-731');
  assert.notEqual(replayHeader.flags & streamProtocol.ZLinkStreamHeaderFlags.HasRequestSeq, 0);
  assert.notEqual(replayHeader.flags & streamProtocol.ZLinkStreamHeaderFlags.HasMetadata, 0);

  const terminal = {
    index: backlog[0].index,
    ok: true,
    response: { marker: 'R1', requestSeq: '731' }
  };
  coordinator.complete('actor-1', target(), targetActorRef(), [terminal], ownerFence('target', 2n));
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', backlog[0], terminal, 'target-node', 2n),
    'terminalReceived'
  );
  assert.deepEqual(await pendingReply, { marker: 'R1', requestSeq: '731' });

  setRequestSource({
    objectGeneration: 2n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'source-node',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  coordinator.begin('actor-1', 2n);
  const lateParts = [
    zlink.Message.from(Buffer.from(requestHeader)),
    zlink.Message.from(Buffer.from(JSON.stringify({ marker: 'late' })))
  ];
  const lateReply = coordinator.capture(
    'remote',
    'actor-1',
    lateParts,
    true,
    undefined,
    actorRef(2n)
  );
  lateParts.forEach((part) => part.close());
  const lateBacklog = coordinator.snapshot('actor-1');
  const caller = Promise.race([
    lateReply,
    new Promise((_resolve, reject) =>
      setTimeout(() => reject(new Error('normal request timeout')), 5)
    )
  ]);
  await assert.rejects(caller, /normal request timeout/);
  const lateTerminal = {
    index: lateBacklog[0].index,
    ok: true,
    response: { marker: 'late' }
  };
  coordinator.complete(
    'actor-1',
    target('late'),
    targetActorRef('late', 3n),
    [lateTerminal],
    ownerFence('late', 2n)
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', lateBacklog[0], lateTerminal, 'late-node', 2n),
    'terminalReceived'
  );
  assert.deepEqual(await lateReply, { marker: 'late' });
});

test('late terminal uses captured source evidence after Actor removal and rejects every stale fence', async () => {
  const {
    coordinator,
    removeSourceState,
    sourceLookupCount,
    setReplyHostOwnerLeaseGeneration,
    setReplyHostNodeGeneration
  } = harness();
  const request = frame('captured-terminal');
  coordinator.begin('actor-1', 1n);
  const pendingReply = coordinator.capture(
    'remote',
    'actor-1',
    request,
    true,
    undefined,
    actorRef()
  );
  assert.equal(sourceLookupCount(), 1);
  request.forEach((part) => part.close());
  const [packet] = coordinator.snapshot('actor-1');
  const terminal = { index: packet.index, ok: true, response: { accepted: true } };
  coordinator.complete('actor-1', target(), targetActorRef(), [terminal], ownerFence('target', 2n));
  removeSourceState();

  const withSource = (source) => ({ ...packet, source: { ...packet.source, ...source } });
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      withSource({ ownerId: 'forged-owner' }),
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      withSource({ ownerLeaseGeneration: '2' }),
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      withSource({ nodeRid: 'forged-node' }),
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      withSource({ nodeGeneration: '2' }),
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      withSource({ replyRouteId: 'ffffffffffffffffffffffffffffffff' }),
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal('forged-actor', packet, terminal, 'target-node', 2n),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      {
        ...packet,
        messageFollowContext: {
          ...packet.messageFollowContext,
          operationId: 'ffffffffffffffffffffffffffffffff'
        }
      },
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', packet, terminal, 'forged-target', 2n),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', packet, terminal, 'target-node', 3n),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      {
        ...packet,
        messageFollowContext: {
          ...packet.messageFollowContext,
          objectGeneration: '2'
        }
      },
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal(
      'actor-1',
      {
        ...packet,
        messageFollowContext: {
          ...packet.messageFollowContext,
          targetOwner: {
            ...packet.messageFollowContext.targetOwner,
            authorityOwnerGeneration: '2'
          }
        }
      },
      terminal,
      'target-node',
      2n
    ),
    'notAcknowledged'
  );

  setReplyHostOwnerLeaseGeneration(2n);
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', packet, terminal, 'target-node', 2n),
    'notAcknowledged'
  );
  setReplyHostOwnerLeaseGeneration(1n);
  setReplyHostNodeGeneration(2n);
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', packet, terminal, 'target-node', 2n),
    'notAcknowledged'
  );
  setReplyHostNodeGeneration(1n);

  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', packet, terminal, 'target-node', 2n),
    'terminalReceived'
  );
  assert.equal(sourceLookupCount(), 1);
  assert.deepEqual(await pendingReply, { accepted: true });
});

test('Message Follow keeps opaque node identities that share the same display text', async () => {
  const sourceA = routingIds.decodeRoutingId('\ufffd', 'ff');
  const sourceB = routingIds.decodeRoutingId('\ufffd', 'fe');
  assert.equal(String(sourceA), String(sourceB));
  assert.equal(routingIds.routingIdsEqual(sourceA, sourceB), false);

  const textPrefixFence = messageFollow.ownerFence({
    ownerId: 'same-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'rid:ff',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  const opaquePrefixFence = messageFollow.ownerFence({
    ownerId: 'same-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: String(sourceA),
    nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceA),
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  assert.notEqual(
    messageFollow.messageFollowOwnerFenceKey(textPrefixFence),
    messageFollow.messageFollowOwnerFenceKey(opaquePrefixFence)
  );
  assert.equal(
    messageFollow.messageFollowOwnerFencesEqual(textPrefixFence, opaquePrefixFence),
    false
  );

  const sourceFenceA = messageFollow.ownerFence({
    ownerId: 'same-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: String(sourceA),
    nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceA),
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  const sourceFenceB = messageFollow.ownerFence({
    ownerId: 'same-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: String(sourceB),
    nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceB),
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  assert.notEqual(
    messageFollow.messageFollowOwnerFenceKey(sourceFenceA),
    messageFollow.messageFollowOwnerFenceKey(sourceFenceB)
  );
  assert.equal(messageFollow.messageFollowOwnerFencesEqual(sourceFenceA, sourceFenceB), false);

  let source = {
    meshName: 'mesh',
    objectGeneration: 1n,
    ownerId: 'same-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: String(sourceA),
    nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceA),
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  };
  const relays = [];
  const contexts = [];
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    async relayMessageFollow(actor, route, parts, wire) {
      relays.push({ actor, record: decodeFollowRelay(route, parts, wire).record });
    },
    onMarker(marker, _actor, _index, context) {
      if (marker === 'message_follow_relay') contexts.push(context);
    },
    requestSource: () => source,
    validateReplySource: () => true
  });

  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete(
    'actor-1',
    target('first'),
    targetActorRef('first'),
    [],
    ownerFence('first', 2n)
  );
  source = {
    ...source,
    nodeRid: String(sourceB),
    nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceB)
  };
  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  coordinator.complete(
    'actor-1',
    target('second'),
    targetActorRef('second'),
    [],
    ownerFence('second', 2n)
  );
  assert.equal(coordinator.messageFollowCount('actor-1'), 2);

  for (const [sourceRid, sourceOwner] of [
    [sourceA, sourceFenceA],
    [sourceB, sourceFenceB]
  ]) {
    const parts = frame(`opaque-${sourceOwner.nodeRidHex}`);
    const ref = contextRef(parts, {
      actorRef: { ...actorRef(), nodeRid: sourceRid },
      sourceOwner,
      targetOwner: sourceOwner
    });
    await coordinator.capture('remote', 'actor-1', parts, false, undefined, ref);
    parts.forEach((part) => part.close());
  }
  assert.deepEqual(
    relays.map((relay) => String(relay.actor.nodeRid)),
    ['first-node', 'second-node']
  );
  assert.deepEqual(
    relays.map((relay) => routingIds.encodeRoutingIdStorageHex(relay.record.target.actor.nodeRid)),
    [Buffer.from('first-node').toString('hex'), Buffer.from('second-node').toString('hex')]
  );
  assert.deepEqual(
    contexts.map((context) => context.sourceOwner.nodeRidHex),
    ['ff', 'fe']
  );

  coordinator.begin('actor-1', 1n);
  const terminalParts = frame('opaque-target-terminal');
  const terminalReply = coordinator.capture('remote', 'actor-1', terminalParts, true, undefined, {
    ...actorRef(),
    nodeRid: sourceB
  });
  terminalParts.forEach((part) => part.close());
  const [terminalPacket] = coordinator.snapshot('actor-1');
  const terminal = { index: terminalPacket.index, ok: true, response: 'opaque-target' };
  const opaqueTarget = {
    ...target('opaque'),
    targetNodeRid: sourceA
  };
  const opaqueTargetRef = {
    ...targetActorRef('opaque'),
    nodeRid: sourceA
  };
  const opaqueTargetOwner = messageFollow.ownerFence({
    ownerId: 'opaque-owner',
    ownerLeaseGeneration: 1n,
    nodeRid: String(sourceA),
    nodeRidHex: routingIds.encodeRoutingIdStorageHex(sourceA),
    nodeGeneration: 1n,
    authorityOwnerGeneration: 2n
  });
  coordinator.complete('actor-1', opaqueTarget, opaqueTargetRef, [terminal], opaqueTargetOwner);
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', terminalPacket, terminal, sourceB, 2n),
    'notAcknowledged'
  );
  assert.equal(
    coordinator.acceptRelocatedTerminal('actor-1', terminalPacket, terminal, sourceA, 2n),
    'terminalReceived'
  );
  assert.equal(await terminalReply, 'opaque-target');
  assert.equal(coordinator[inspectRuntime]().replyRouteCount, 0);
  assert.equal(
    coordinator.acceptRelocatedTerminalRelay(
      terminalPacket.messageFollowContext.operationId,
      terminalPacket.source.replyRouteId,
      undefined,
      () => assert.fail('a duplicate terminal must not be read'),
      sourceA,
      2n,
      'actor-1'
    ),
    'alreadyTerminal'
  );
});

test('Message Follow accepts legacy visited owner keys without weakening opaque RID fences', () => {
  const parts = frame('legacy-visited-owner');
  const legacyKey = (fence) =>
    [
      fence.nodeRid,
      fence.nodeGeneration,
      fence.ownerId,
      fence.ownerLeaseGeneration,
      fence.authorityOwnerGeneration
    ].join('\u0000');
  const legacyOwner = sourceOwnerFence();
  const legacyOwnerKey = legacyKey(legacyOwner);
  const legacyContext = {
    operationId: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    objectGeneration: '1',
    sourceOwner: legacyOwner,
    targetOwner: legacyOwner,
    request: false,
    hopCount: 0,
    visitedOwners: [legacyOwnerKey],
    payloadChecksumSha256: messageFollow.actorMessageFollowPayloadChecksum(parts)
  };

  const decodedLegacy = messageFollow.decodeActorMessageFollowContext(legacyContext);
  assert.deepEqual(decodedLegacy.visitedOwners, [legacyOwnerKey]);
  assert.notEqual(legacyOwnerKey, messageFollow.messageFollowOwnerFenceKey(legacyOwner));

  const nextOwner = messageFollow.ownerFence({
    ownerId: 'next-owner',
    ownerLeaseGeneration: 2n,
    nodeRid: 'next-node',
    nodeRidHex: Buffer.from('next-node').toString('hex'),
    nodeGeneration: 2n,
    authorityOwnerGeneration: 2n
  });
  const advanced = messageFollow.advanceActorMessageFollowContext(
    decodedLegacy,
    legacyOwner,
    nextOwner
  );
  assert.deepEqual(advanced.visitedOwners, [
    legacyOwnerKey,
    messageFollow.messageFollowOwnerFenceKey(nextOwner)
  ]);
  assert.deepEqual(
    messageFollow.decodeActorMessageFollowContext(JSON.parse(JSON.stringify(advanced)))
      .visitedOwners,
    advanced.visitedOwners
  );

  const legacyOwnerWithCanonicalTextBytes = messageFollow.ownerFence({
    ...legacyOwner,
    nodeRidHex: Buffer.from(legacyOwner.nodeRid).toString('hex')
  });
  assert.throws(
    () =>
      messageFollow.advanceActorMessageFollowContext(
        advanced,
        nextOwner,
        legacyOwnerWithCanonicalTextBytes
      ),
    /owner loop was detected/u
  );

  const opaqueOwner = messageFollow.ownerFence({
    ...legacyOwner,
    nodeRid: '\ufffd',
    nodeRidHex: 'ff'
  });
  assert.throws(
    () =>
      messageFollow.decodeActorMessageFollowContext({
        ...legacyContext,
        sourceOwner: opaqueOwner,
        targetOwner: opaqueOwner,
        visitedOwners: [legacyKey(opaqueOwner)]
      }),
    /visited owner fence chain is invalid/u
  );

  const legacyTextCollisionOwner = messageFollow.ownerFence({
    ...legacyOwner,
    nodeRid: 'rid:ff'
  });
  assert.notEqual(
    legacyKey(legacyTextCollisionOwner),
    messageFollow.messageFollowOwnerFenceKey(opaqueOwner)
  );
  const decodedTextCollision = messageFollow.decodeActorMessageFollowContext({
    ...legacyContext,
    sourceOwner: legacyTextCollisionOwner,
    targetOwner: legacyTextCollisionOwner,
    visitedOwners: [legacyKey(legacyTextCollisionOwner)]
  });
  const exactOpaqueAdvance = messageFollow.advanceActorMessageFollowContext(
    decodedTextCollision,
    legacyTextCollisionOwner,
    opaqueOwner
  );
  assert.equal(exactOpaqueAdvance.hopCount, 1);
  assert.deepEqual(
    messageFollow.decodeActorMessageFollowContext(JSON.parse(JSON.stringify(exactOpaqueAdvance)))
      .visitedOwners,
    exactOpaqueAdvance.visitedOwners
  );
  parts.forEach((part) => part.close());
});

test('Message Follow rejects ambiguous legacy keys across embedded NUL boundaries', () => {
  const parts = frame('legacy-nul-boundary');
  const legacyKey = (fence) =>
    [
      fence.nodeRid,
      fence.nodeGeneration,
      fence.ownerId,
      fence.ownerLeaseGeneration,
      fence.authorityOwnerGeneration
    ].join('\u0000');
  const nodeBoundaryFence = messageFollow.ownerFence({
    ownerId: 'owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'node\u00001',
    nodeGeneration: 2n,
    authorityOwnerGeneration: 1n
  });
  const ownerBoundaryFence = messageFollow.ownerFence({
    ownerId: '2\u0000owner',
    ownerLeaseGeneration: 1n,
    nodeRid: 'node',
    nodeGeneration: 1n,
    authorityOwnerGeneration: 1n
  });
  const ambiguousLegacyKey = legacyKey(nodeBoundaryFence);
  assert.equal(ambiguousLegacyKey, legacyKey(ownerBoundaryFence));
  assert.notEqual(
    messageFollow.messageFollowOwnerFenceKey(nodeBoundaryFence),
    messageFollow.messageFollowOwnerFenceKey(ownerBoundaryFence)
  );

  const context = (fence, visitedOwner) => ({
    operationId: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
    objectGeneration: '1',
    sourceOwner: fence,
    targetOwner: fence,
    request: false,
    hopCount: 0,
    visitedOwners: [visitedOwner],
    payloadChecksumSha256: messageFollow.actorMessageFollowPayloadChecksum(parts)
  });
  assert.throws(
    () =>
      messageFollow.decodeActorMessageFollowContext(context(nodeBoundaryFence, ambiguousLegacyKey)),
    /visited owner fence chain is invalid/u
  );
  assert.throws(
    () =>
      messageFollow.decodeActorMessageFollowContext(
        context(ownerBoundaryFence, ambiguousLegacyKey)
      ),
    /visited owner fence chain is invalid/u
  );

  const decodedCanonical = messageFollow.decodeActorMessageFollowContext(
    context(nodeBoundaryFence, messageFollow.messageFollowOwnerFenceKey(nodeBoundaryFence))
  );
  const advanced = messageFollow.advanceActorMessageFollowContext(
    decodedCanonical,
    nodeBoundaryFence,
    ownerBoundaryFence
  );
  assert.equal(advanced.hopCount, 1);
  assert.deepEqual(
    messageFollow.decodeActorMessageFollowContext(JSON.parse(JSON.stringify(advanced)))
      .visitedOwners,
    advanced.visitedOwners
  );
  parts.forEach((part) => part.close());
});

for (const phase of ['captured', 'relay']) {
  test(`public Actor ${phase} admission completes at handoff queue acceptance before reply`, async () => {
    let releaseRelay;
    const relayReply = new Promise((_resolve, reject) => {
      releaseRelay = reject;
    });
    const { coordinator } = harness(30, () => relayReply);
    coordinator.begin('actor-1', 1n);
    if (phase === 'relay') {
      coordinator.snapshot('actor-1');
      coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
    }
    const client = new framework.DefaultZLinkActorClient({
      defaultRequestTimeoutMs: 30_000,
      nodeProvider: () => ({
        requestToActor() {
          assert.fail('handoff must own this request');
        }
      }),
      locationResolver: () => ({
        resolveDirectActorRoute: async () => ({
          kind: 'ready',
          route: {
            meshName: 'mesh',
            actorId: 'actor-1',
            actorRef: { ...actorRef(), nodeRid: zlink.RoutingId.from('source-node') },
            ownerNodeRid: 'source-node',
            ownerNodeGeneration: 1n,
            spotKind: framework.ZLinkSpotKind.Entry,
            spotId: 'source-spot',
            spotGeneration: 1n,
            authorityOwnerGeneration: 1n,
            ownerId: 'source-owner',
            ownerLeaseGeneration: 1n
          }
        })
      }),
      handoffCapture: (_mesh, actorId, parts, returnResponse, ref, _deadline, onAdmitted) =>
        coordinator.capture(
          'local',
          actorId,
          parts,
          returnResponse,
          undefined,
          ref,
          undefined,
          undefined,
          undefined,
          onAdmitted
        )
    });
    class Query {}
    const pending = client.requestToActor('actor-1', new Query()).submit();
    let admitted = false;
    let replied = false;
    void pending.admitted.then(() => {
      admitted = true;
    });
    void pending.then(
      () => {
        replied = true;
      },
      () => undefined
    );
    const terminal = assert.rejects(pending);
    try {
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(admitted, true);
      assert.equal(replied, false);
    } finally {
      if (phase === 'captured') coordinator.failPending('actor-1', new Error('test terminal'));
      else releaseRelay(new Error('test terminal'));
      await terminal;
    }
  });
}

for (const path of ['active backlog', 'Message Follow', 'departed fence']) {
  for (const withOperation of [false, true]) {
    for (const terminal of ['reply', 'cancel', 'error']) {
      test(`handoff request reference: ${path}, entry=${withOperation}, ${terminal}`, async () => {
        const {
          RequestRuntime
        } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
        const runtime = new RequestRuntime();
        const controller = new AbortController();
        const cancelReason = new Error('reference cancellation');
        const operation = runtime.begin(undefined, controller.signal);
        const expected = { accepted: true };
        let submitted;
        const submission = new Promise((resolve) => {
          submitted = resolve;
        });
        let finish, fail;
        const source = new Promise((resolve, reject) => {
          finish = resolve;
          fail = reject;
        });
        let observed;
        const h = harness(undefined, (_actor, route, parts, wire, requestOperation) => {
          observed = {
            record: decodeFollowRelay(route, parts, wire, requestOperation).record,
            requestOperation
          };
          submitted();
          return source;
        });
        h.coordinator.begin('actor-1', 1n, 'source-node', 1n, 1n);
        if (path !== 'active backlog') {
          h.coordinator.snapshot('actor-1');
          h.coordinator.complete(
            'actor-1',
            target(),
            targetActorRef(),
            [],
            ownerFence('target', 2n)
          );
        }
        if (path === 'departed fence') {
          h.setCurrentGeneration(1n);
          h.setCurrentNodeRid('source');
          h.setCurrentOwner(sourceOwnerFence(3n));
        }
        const parts = frame(`reference-${path}-${terminal}`);
        const ref = contextRef(parts, { request: true, deadlineUnixMs: Date.now() + 10_000 });
        let captured;
        const result = runtime.run(
          operation,
          (receiver) => {
            captured = h.coordinator.capture(
              'remote',
              'actor-1',
              parts,
              true,
              undefined,
              ref,
              undefined,
              undefined,
              undefined,
              undefined,
              withOperation ? operation : undefined
            );
            void captured.then(
              (value) => receiver.operationCompleted(operation.id, value, undefined),
              (error) => receiver.operationFailed(operation.id, error, undefined)
            );
          },
          (value) => value,
          (error) => error
        );
        const captureOutcome = captured.then(
          (value) => ({ value }),
          (error) => ({ error })
        );
        const outcome = result.then(
          (value) => ({ value }),
          (error) => ({ error })
        );
        try {
          if (path === 'active backlog') {
            const [packet] = h.coordinator.snapshot('actor-1');
            // The existing requestPacket spread omits the non-enumerable reference.
            assert.equal(Object.hasOwn(packet, 'requestOperation'), false);
            assert.equal(JSON.stringify(packet).includes('requestOperation'), false);
            if (terminal === 'cancel') {
              h.coordinator.cancel('actor-1');
            } else {
              const reply = {
                index: packet.index,
                ok: terminal === 'reply',
                response: expected,
                error: 'reference remote error',
                errorKind: framework.ZLinkFrameworkInternalErrorKind.ActorMoving
              };
              h.coordinator.complete(
                'actor-1',
                target(),
                targetActorRef(),
                [reply],
                ownerFence('target', 2n)
              );
              assert.equal(
                h.coordinator.acceptRelocatedTerminal('actor-1', packet, reply, 'target-node', 2n),
                'terminalReceived'
              );
            }
          } else {
            await submission;
            assert.equal(Object.hasOwn(observed.record, 'requestOperation'), false);
            assert.deepEqual(observed.record.operation, {
              high: 0x1111111111111111n,
              low: 0x1111111111111111n
            });
            assert.equal(observed.record.correlation, observed.requestOperation.id);
            if (withOperation) assert.strictEqual(observed.requestOperation, operation);
            else assert.notStrictEqual(observed.requestOperation, operation);
            if (terminal === 'cancel') controller.abort(cancelReason);
            if (terminal === 'error') {
              fail(new framework.ZLinkFrameworkException(
                framework.ZLinkFrameworkErrorKind.Unavailable, 'reference remote error'
              ));
            } else {
              finish(expected);
            }
          }
          const actual = await outcome;
          const capture = await captureOutcome;
          if (terminal === 'reply') {
            assert.deepEqual(actual, { value: expected });
            assert.deepEqual(capture, { value: expected });
          } else {
            assert.ok(actual.error);
            assert.notEqual(actual.error.name, 'TypeError');
            if (terminal === 'cancel') {
              if (path === 'active backlog')
                assert.equal(actual.error.message, "Actor 'actor-1' transfer was canceled.");
              else assert.strictEqual(actual.error, cancelReason);
            }
            if (terminal === 'error') {
              if (path === 'active backlog')
                assert.equal(actual.error.message, 'reference remote error');
              else {
                assert.equal(actual.error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
                assert.equal(actual.error.message, 'reference remote error');
              }
            }
            if (path !== 'active backlog' && terminal === 'cancel' && !withOperation) {
              assert.deepEqual(capture, { value: expected });
            } else {
              assert.ok(capture.error);
              assert.notEqual(capture.error.name, 'TypeError');
              assert.strictEqual(capture.error, actual.error);
              if (terminal === 'cancel' && path !== 'active backlog') {
                assert.strictEqual(capture.error, cancelReason);
              }
            }
          }
        } finally {
          finish(expected);
          h.coordinator.cancel('actor-1');
          parts.forEach((part) => part.close());
          runtime.close();
          await outcome;
          await captureOutcome;
        }
      });
    }
  }
}

for (const outcome of ['accepted', 'rejected', 'throws', 'cancel-notification']) {
  test(`Message Follow typed destination awaits notification submit/${outcome}`, async () => {
    const {
      RequestRuntime
    } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
    const runtime = new RequestRuntime();
    const controller = new AbortController();
    const operation = runtime.begin(1000, controller.signal);
    let release,
      submissions = 0;
    const snapshots = [];
    const notification = new Promise((resolve) => {
      release = resolve;
    });
    const expected = { ok: 'application property', response: 'application property', value: 42 };
    const h = harness(
      30_000,
      async () => {
        submissions++;
        return expected;
      },
      async (_actor, _target, _context, _origin, messages, bytes) => {
        snapshots.push({ messages, bytes });
        await notification;
        if (outcome === 'throws') throw new Error('notification submission failed');
        return outcome !== 'rejected';
      }
    );
    h.coordinator.begin('actor-1', 1n);
    h.coordinator.snapshot('actor-1');
    h.coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
    const parts = frame('held notification');
    const nextParts = frame('next notification');
    const ref = contextRef(parts, { request: true });
    const origin = {
      sourceNodeRid: zlink.RoutingId.from('ingress-source'),
      originalOperation: { high: 7n, low: 11n },
      originalReplyRouteId: 13n
    };
    const captured = h.coordinator.capture(
      'remote',
      'actor-1',
      parts,
      true,
      undefined,
      ref,
      undefined,
      origin,
      undefined,
      undefined,
      operation
    );
    const duplicate = h.coordinator.capture(
      'remote',
      'actor-1',
      parts,
      true,
      undefined,
      ref,
      undefined,
      origin,
      undefined,
      undefined,
      operation
    );
    let businessDone = false;
    void captured.then(
      () => {
        businessDone = true;
      },
      () => {
        businessDone = true;
      }
    );
    const caller = runtime
      .run(
        operation,
        (receiver) => {
          void captured.then(
            (value) => receiver.operationCompleted(operation.id, value, undefined),
            (error) => receiver.operationFailed(operation.id, error, undefined)
          );
        },
        (value) => value,
        (error) => error
      )
      .then(
        (value) => ({ value }),
        (error) => ({ error })
      );
    const reason = new Error('cancel while notification submit is pending');
    try {
      await new Promise(setImmediate);
      assert.equal(submissions, 1);
      assert.equal(snapshots.length, 1);
      assert.strictEqual(duplicate, captured);
      assert.deepEqual(snapshots[0], {
        messages: 1,
        bytes: parts.reduce((sum, part) => sum + part.data().byteLength, 0)
      });
      assert.ok(snapshots[0].bytes > 0);
      assert.equal(businessDone, false);
      if (outcome === 'cancel-notification') {
        controller.abort(reason);
        assert.equal((await caller).error, reason);
        await new Promise(setImmediate);
        assert.equal(businessDone, false);
        assert.equal(snapshots.length, 1);
      }
      release();
      assert.deepEqual(await captured, expected);
      assert.deepEqual(await duplicate, expected);
      assert.equal(businessDone, true);
      if (outcome === 'cancel-notification') assert.equal((await caller).error, reason);
      else assert.deepEqual((await caller).value, expected);
      const next = h.coordinator.capture(
        'remote',
        'actor-1',
        nextParts,
        true,
        undefined,
        contextRef(nextParts, { request: true, operationId: '44444444444444444444444444444444' }),
        undefined,
        origin
      );
      assert.deepEqual(await next, expected);
      assert.equal(submissions, 2);
      const retryNotification = outcome === 'rejected' || outcome === 'throws';
      assert.equal(snapshots.length, retryNotification ? 2 : 1);
      if (retryNotification) {
        assert.deepEqual(snapshots[1], {
          messages: 1,
          bytes: nextParts.reduce((sum, part) => sum + part.data().byteLength, 0)
        });
      }
      if (outcome === 'cancel-notification') assert.equal((await caller).error, reason);
      else assert.deepEqual((await caller).value, expected);
      assert.equal(runtime.registry.size, 0);
    } finally {
      release();
      h.coordinator.cancel('actor-1');
      runtime.close();
      [...parts, ...nextParts].forEach((part) => part.close());
    }
  });
}

for (const stage of ['already-terminal', 'queued', 'awaiting-physical']) {
  test(`Message Follow typed destination cancellation/${stage}`, async () => {
    const {
      RequestRuntime
    } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
    const runtime = new RequestRuntime();
    const controller = new AbortController();
    const operation = runtime.begin(1000, controller.signal);
    const reason = new Error(stage);
    const publicOutcome = operation.promise.then(
      (value) => ({ value }),
      (error) => ({ error })
    );
    let finish,
      submissions = 0;
    const snapshots = [];
    const physical = new Promise((resolve) => {
      finish = resolve;
    });
    const h = harness(
      30_000,
      async () => {
        submissions++;
        return await physical;
      },
      async (_actor, _target, _context, _origin, messages, bytes) => {
        snapshots.push({ messages, bytes });
        return true;
      }
    );
    h.coordinator.begin('actor-1', 1n);
    h.coordinator.snapshot('actor-1');
    h.coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
    const firstParts = frame('first');
    const parts = frame('cancelled');
    const barrierParts = frame('business barrier');
    const ref = contextRef(parts, { request: true });
    const origin = {
      sourceNodeRid: zlink.RoutingId.from('ingress-source'),
      originalOperation: { high: 7n, low: 11n },
      originalReplyRouteId: 13n
    };
    let blocker;
    if (stage === 'queued') {
      blocker = h.coordinator.capture(
        'remote',
        'actor-1',
        firstParts,
        true,
        undefined,
        contextRef(firstParts, { request: true, operationId: '22222222222222222222222222222222' })
      );
      await new Promise(setImmediate);
    }
    if (stage === 'already-terminal') controller.abort(reason);
    const capture = h.coordinator.capture(
      'remote',
      'actor-1',
      parts,
      true,
      undefined,
      ref,
      undefined,
      origin,
      undefined,
      undefined,
      operation
    );
    const outcome = capture.then(
      (value) => ({ value }),
      (error) => ({ error })
    );
    try {
      if (stage === 'awaiting-physical') await new Promise(setImmediate);
      if (stage !== 'already-terminal') controller.abort(reason);
      assert.equal((await publicOutcome).error, reason);
      assert.equal((await outcome).error, reason);
      finish('late');
      if (blocker) assert.equal(await blocker, 'late');
      await new Promise(setImmediate);
      const originalSubmissions = stage === 'already-terminal' ? 0 : 1;
      assert.equal(submissions, originalSubmissions);
      assert.equal(snapshots.length, 0);
      const barrier = h.coordinator.capture(
        'remote',
        'actor-1',
        barrierParts,
        true,
        undefined,
        contextRef(barrierParts, {
          request: true,
          operationId: '55555555555555555555555555555555'
        }),
        undefined,
        origin
      );
      assert.equal(await barrier, 'late');
      assert.equal(submissions, originalSubmissions + 1);
      assert.deepEqual(snapshots, [
        { messages: 1, bytes: barrierParts.reduce((sum, part) => sum + part.data().byteLength, 0) }
      ]);
      assert.ok(snapshots[0].bytes > 0);
      assert.equal((await publicOutcome).error, reason);
      assert.equal((await outcome).error, reason);
      assert.equal(runtime.registry.size, 0);
    } finally {
      finish();
      h.coordinator.cancel('actor-1');
      runtime.close();
      [...parts, ...firstParts, ...barrierParts].forEach((part) => part.close());
    }
  });
}

test('a relocated Spot source closes once its last member left and its held messages were forwarded', { timeout: 10_000 }, async (t) => {
  const {
    ZLinkRuntimeTaskErrorSink,
    ZLinkRuntimeTaskRunner
  } = require('../../packages/framework/dist/runtime/execution');
  let forwarding;
  const forwardingStarted = new Promise((resolve) => (forwarding = resolve));
  let forward;
  const forwarded = new Promise((resolve) => (forward = resolve));
  t.after(() => forward());
  let closed;
  const closing = new Promise((resolve) => (closed = resolve));
  const events = [];
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    relayMessageFollow: async () => {
      forwarding();
      await forwarded;
      events.push('forwarded');
    },
    messageFollowDurationMs: 60_000,
    requestSource: () => ({
      meshName: 'mesh',
      objectGeneration: 1n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 1n,
      nodeRid: 'source-node',
      nodeGeneration: 1n,
      authorityOwnerGeneration: 1n
    }),
    validateReplySource: () => true
  });
  class Room {
    async onClosing({ reason }) {
      events.push(framework.ZLinkSpotCloseReason[reason]);
      closed();
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh', new Map([['room', Room]])]]),
    actorHandoffRuntime: coordinator
  });
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  await manager.materializeInstance('mesh', 'room', 'room-1', 1n);
  const activation = manager.resolveRelocationActivation('mesh', 'room-1');
  activation.commitActorJoin({ context: { actorId: 'actor-1' } });

  manager.completeRelocationSource('mesh', 'room-1');
  assert.equal(await activation.commitRelocation(await activation.captureRelocation()), true);
  manager.completeRelocationSource('mesh', 'room-1');
  await settle();
  assert.deepEqual(events, []);

  coordinator.begin('actor-1', 1n);
  coordinator.snapshot('actor-1');
  const parts = frame('held');
  const held = coordinator.capture('remote', 'actor-1', parts, false, undefined, contextRef(parts));
  parts.forEach((part) => part.close());
  coordinator.complete('actor-1', target(), targetActorRef(), [], ownerFence('target', 2n));
  activation.commitActorDeparture('actor-1');
  manager.completeRelocationSource('mesh', 'room-1');
  manager.completeRelocationSource('mesh', 'room-1');
  await forwardingStarted;
  await settle();
  assert.deepEqual(events, []);
  assert.notEqual(manager.resolveRelocationActivation('mesh', 'room-1'), undefined);

  forward();
  await held;
  await closing;
  await manager.drainForShutdown('mesh');
  assert.deepEqual(events, ['forwarded', 'RelocationOut']);
  assert.equal(manager.resolveRelocationActivation('mesh', 'room-1'), undefined);
});
