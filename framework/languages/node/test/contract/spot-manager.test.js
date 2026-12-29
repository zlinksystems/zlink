const { prepareZLinkRequestReply, identityRequestReply } = require('../../packages/framework/dist/runtime/messaging/request-result');
const assert = require('node:assert/strict');
const test = require('node:test');

const telemetry = require('./helpers/telemetry-log-capture');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  ZLinkSpotRoutedActorAdmission
} = require('../../packages/framework/dist/runtime/spots/spot-routed-actor-admission');
const {
  ZLinkSpotActorMembership
} = require('../../packages/framework/dist/runtime/spots/spot-actor-membership');
const {
  ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME
} = require('../../packages/framework/dist/internal');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const channelProtocol = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const connector = require('../../packages/stream-connector/dist');
const json = connector;
const msgpack = require('../../packages/framework-codec-msgpack/dist/server/framework.cjs');
const flowContext = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const { ZLinkSpotActivationRegistry } = require(
  '../../packages/framework/dist/runtime/spots/spot-activation-registry'
);
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  currentApplicationJobPermit,
  runWithApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

function closeUserSpot(manager, meshName, spotId, signal) {
  return manager.closeUserWithAuthority(
    meshName,
    spotId,
    async (onCommitted) => {
      onCommitted();
      return { release: async () => undefined };
    },
    signal
  );
}

test('Close seal waits for an accepted Yielded turn and permits its continuation', async () => {
  const { ZLinkExecutionBarrier } = require('../../packages/framework/dist/runtime/execution');
  const { ZLinkSpotSerialTurnExecutor } = require(
    '../../packages/framework/dist/runtime/spots/spot-serial-turn-executor'
  );
  const barrier = new ZLinkExecutionBarrier();
  const serial = new ZLinkSpotSerialTurnExecutor();
  serial.setExecutionBarrier(barrier);
  const release = createDeferred();
  const entered = createDeferred();
  let continued = false;
  const turn = serial.execute(async () => {
    entered.resolve();
    await serial.yieldPromise(release.promise);
    continued = true;
  });
  await entered.promise;
  await Promise.resolve();
  // A Spot Close seal drains yielded turns; a relocation seal does not.
  const seal = barrier.seal('close');
  let quiescent = false;
  const wait = barrier.waitForQuiescence(seal).then(() => { quiescent = true; });
  await Promise.resolve();
  assert.equal(quiescent, false);
  release.resolve();
  await turn;
  await wait;
  assert.equal(continued, true);
  assert.equal(barrier.commit(seal), true);
});

test('Spot activation idle scan visits at most 64 entries and resumes from its cursor', () => {
  const registry = new ZLinkSpotActivationRegistry();
  for (let index = 0; index < 130; index += 1) {
    registry.register({
      meshName: 'test.mesh',
      spotId: `spot-${index}`,
      spotType: class TestSpot {}
    });
  }

  const first = registry.nextActiveActivationBatch();
  const second = registry.nextActiveActivationBatch();
  const third = registry.nextActiveActivationBatch();
  assert.equal(first.length, 64);
  assert.equal(second.length, 64);
  assert.equal(third.length, 2);
  assert.deepEqual(first.map(( value ) => value.spotId), Array.from({ length: 64 }, (_, index) => `spot-${index}`));
  assert.deepEqual(second.map(( value ) => value.spotId), Array.from({ length: 64 }, (_, index) => `spot-${index + 64}`));
  assert.deepEqual(third.slice(0, 2).map(( value ) => value.spotId), ['spot-128', 'spot-129']);
  assert.equal(registry.nextActiveActivationBatch()[0].spotId, 'spot-0');
});
const {
  ZLinkRoutedSpotPacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-routed-spot-packet-dispatch');
const {
  ZLinkSpotRuntimeOptionsFactory
} = require('../../packages/framework/dist/runtime/host/spot-runtime-options-factory');
const {
  disposeLifecycleHandlers
} = require('../../packages/framework/dist/runtime/handlers/handler-instance-scope');

test('local SPOT request failure rejects the caller and reports FailCaller', async () => {
  await telemetry.observed();
  telemetry.reset();
  const events = telemetry.records
  ; const dispatcher = new ZLinkRoutedSpotPacketDispatch({
    resolveActivation: () => undefined,
    dispatchErrors: dispatchErrorReporter()
  });

  await assert.rejects(
    () => dispatcher.request('missing-spot', 'MissingReq', {}, { channelName: 'local' }),
    /not active/
  );
  await new Promise((resolve) => setImmediate(resolve));

  await telemetry.observed();
  assert.equal(events.length, 1);
  assert.equal(events[0].surface, 'spot');
  assert.equal(events[0].messageKind, 'request');
  assert.equal(events[0].reason, 'no_handler');
  assert.equal(events[0].action, 'fail_caller');
});

function customTextSerializer(prefix = 'custom:') {
  return {
    serialize(value) {
      const text = typeof value === 'string' ? value : value.text;
      return zlink.Message.from(`${prefix}${text}`);
    },
    deserialize(message) {
      const text = message.getString('utf8');
      return { text: text.startsWith(prefix) ? text.slice(prefix.length) : text };
    }
  };
}

function customBinarySerializer() {
  return {
    serialize(value) {
      return zlink.Message.from(Buffer.concat([
        Buffer.from([0]),
        Buffer.from(value.text, 'utf8')
      ]));
    },
    deserialize(message) {
      const bytes = Buffer.from(message.toBytes());
      assert.equal(bytes[0], 0);
      return { text: bytes.subarray(1).toString('utf8') };
    }
  };
}

function createActorRequestParts(packetName, payload, requestSeq = 1n) {
  return [
    zlink.Message.from(Buffer.from(streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Request,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      requestSeq,
      name: packetName,
      metadata: new Map()
    }))),
    zlink.Message.from(Buffer.from(JSON.stringify(payload)))
  ];
}

function createActorSendParts(packetName, payload) {
  return [
    zlink.Message.from(Buffer.from(streamProtocol.encodeStreamHeader({
      kind: streamProtocol.ZLinkStreamMessageKind.Send,
      codec: streamProtocol.ZLinkStreamCodec.Json,
      flags: streamProtocol.ZLinkStreamHeaderFlags.None,
      name: packetName,
      metadata: new Map()
    }))),
    zlink.Message.from(Buffer.from(JSON.stringify(payload)))
  ];
}

function noBindInfo(requestId = 42n, flags = 1) {
  return {
    actor: { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'actor-1', generation: 1n },
    sourceNodeRid: zlink.RoutingId.from('source-node'),
    sourceSessionRid: zlink.RoutingId.from('source-session'),
    requestId,
    flags
  };
}

function decodeActorReplyFrame(message) {
  const frame = message.data();
  const headerSize = frame.readUInt16BE(0);
  const payloadSize = frame.readUInt32BE(2);
  const header = streamProtocol.decodeStreamHeader(frame.subarray(6, 6 + headerSize));
  const payload = JSON.parse(frame.subarray(6 + headerSize, 6 + headerSize + payloadSize).toString('utf8'));
  return { header, payload };
}

for (const spotId of ['spot-a', undefined]) {
  test(`spot runtime resolves a ${spotId === undefined ? 'Entry' : 'User'} Actor FIFO in its own mesh`, () => {
    const nativeActorRef = {
      actorId: 'actor-1',
      nodeRid: 'node-a',
      generation: 7n
    };
    const actorState = {
      actor: {},
      spot: spotId === undefined ? undefined : {},
      spotId,
      isMoving: false,
      nativeActorRef,
      meshName: 'test.mesh',
      remoteActorPacketTarget: undefined
    };
    const factory = new ZLinkSpotRuntimeOptionsFactory({
      registration: framework.createFrameworkRegistration(),
      channelTransport: {},
      routeTransport: {},
      addressTransport: {},
      spotPublisherTransport: {},
      meshRouters: { spotRouterChannelIdByMesh: () => new Map() },
      runtimeEventPublisher: {},
      spotNodeRuntime: () => ({
        primaryMeshNode: {
          status: () => ({ routingId: 'other-node' })
        },
        meshNode: (meshName) => {
          assert.equal(meshName, actorState.meshName);
          return { status: () => ({ routingId: nativeActorRef.nodeRid }) };
        }
      }),
      actorManager: () => ({
        getState: (actorId) => (actorId === nativeActorRef.actorId ? actorState : undefined)
      }),
      locationLifecycle: () => undefined,
      releaseInstanceAuthority: async () => {},
      beginInstanceIdleClosingAuthority: async () => undefined,
      beginInstanceClosingAuthority: async () => undefined,
      createLocationSpotRouteResolver: () => undefined,
      boundSessionRelay: { boundSessions: {} },
      actorHandoff: {},
      dispatchErrorReporter: () => ({}),
      runtimeOrPreStartErrorSink: {},
      detachedTaskRunner,
      metrics: {},
      admission: {}
    });

    const runtimeOptions = factory.create({});
    const owner = runtimeOptions.actorDispatchOwnerResolver(nativeActorRef.actorId);

    assert.equal(owner.spotId, spotId);
    assert.equal(owner.nativeActorRef.actorId, nativeActorRef.actorId);
    assert.equal(owner.nativeActorRef.nodeRid, nativeActorRef.nodeRid);
    assert.equal(owner.nativeActorRef.generation, nativeActorRef.generation);
    assert.equal(owner.meshName, actorState.meshName);
  });
}

test('Mesh actor ingress uses the current runtime owner for handoff capture', async () => {
  let fallbackActorRef;
  const currentSpotId = zlink.RoutingId.from('current-spot');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    actorDispatchOwnerResolver: () => ({
      nativeActorRef: {
        nodeRid: 'current-node',
        actorId: 'actor-1',
        generation: 3n
      },
      meshName: 'test.mesh',
      spotId: currentSpotId
    }),
    async dispatchEntryActorDelivery(delivery) {
      fallbackActorRef = delivery.fallbackActorRef;
    }
  });

  await manager.dispatchMeshActor('remote', 'test.mesh',
    {
      spotId: null,
      actor: {
        nodeRid: zlink.RoutingId.from('stale-node'),
        actorId: 'actor-1',
        generation: 1n
      }
    },
    {
      kind: framework.ReceiveKind.ActorSend,
      parts: []
    }
  );

  assert.equal(fallbackActorRef.nodeRid, 'current-node');
  assert.equal(fallbackActorRef.generation, 3n);
});

test('Mesh actor ingress routes the concrete Entry Spot RID to Entry Spot actor dispatch', async () => {
  const entryNodeRid = zlink.RoutingId.from('entry-node');
  let dispatched = false;
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    entryNodeRidProvider: () => entryNodeRid,
    async dispatchEntryActorDelivery({ actorId, parts, returnResponse, fallbackActorRef }) {
      dispatched = true;
      assert.equal(actorId, 'actor-1');
      assert.deepEqual(parts, []);
      assert.equal(returnResponse, false);
      assert.equal(fallbackActorRef.actorId, 'actor-1');
    }
  });

  await manager.dispatchMeshActor('remote', 'test.mesh',
    {
      spotId: entryNodeRid,
      actor: {
        nodeRid: entryNodeRid,
        actorId: 'actor-1',
        generation: 1n
      }
    },
    {
      kind: framework.ReceiveKind.ActorSend,
      parts: []
    }
  );

  assert.equal(dispatched, true);
});

test('Actor membership §4.1 Entry admission', async () => {
  const activation = { serial: new framework.ZLinkSpotSerialTurnExecutor() };
  const membership = new ZLinkSpotActorMembership({
    resolveActivation: () => activation,
    entryNodeRid: 'node-a'
  });
  const actor = {
    context: {
      actorId: 'player-1',
      spotId: 'room',
      async [ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME]() { return false; }
    }
  };
  await assert.rejects(membership.leaveActor('room', actor),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable);
});

test('spot actor leave rejoins the actor original remote Entry Spot', async () => {
  const events = [];
  const localNodeRid = zlink.RoutingId.from('play-node-a');
  const remoteEntryNodeRid = zlink.RoutingId.from('play-node-b');
  const actor = {
    actorId: 'player-2',
    context: {
      actorId: 'player-2',
      actorRef: {
        nodeRid: remoteEntryNodeRid,
        actorId: 'player-2',
        generation: 1n
      },
      async [ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME](nodeRid, request) {
        events.push(['join-entry', String(nodeRid), request]);
        // The remote two-phase source transfer owns the user Spot leave.
        await activation.spot.onLeaveActor(actor);
        activation.commitActorDeparture(actor.context.actorId);
        events.push(['submitted']);
        return true;
      }
    }
  };
  const activation = {
    meshName: 'test.mesh',
    serial: new framework.ZLinkSpotSerialTurnExecutor(),
    beginActorTransfer: (actorId) => events.push(['begin', actorId]),
    spot: { onLeaveActor: async (left) => events.push(['leave', left.actorId]) },
    commitActorDeparture: (actorId) => events.push(['commit', actorId])
  };
  const membership = new ZLinkSpotActorMembership({
    resolveActivation: () => activation,
    entryNodeRidProvider: () => localNodeRid,
    actorTransferRuntime: {
      clearRoutedActor: (left) => events.push(['clear', left.actorId]),
      actorEntryNodeRid: () => remoteEntryNodeRid
    }
  });

  await membership.leaveActor('bingo-room', actor);

  assert.deepEqual(events.map((entry) => entry.slice(0, 2)), [
    ['join-entry', 'play-node-b'],
    ['leave', 'player-2'],
    ['commit', 'player-2'],
    ['submitted']
  ]);
});

test('spot actor leave completes inside the current owner turn without nested admission', async () => {
  const events = [];
  let sourceNotified;
  const sourceNotification = new Promise(( resolve ) => { sourceNotified = resolve; });
  const localNodeRid = zlink.RoutingId.from('play-node-a');
  const serial = new framework.ZLinkSpotSerialTurnExecutor();
  const actor = {
    actorId: 'player-1',
    context: {
      actorId: 'player-1',
      async [ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME](nodeRid) {
        events.push(`join-entry:${String(nodeRid)}`);
        events.push('entry-commit', 'entry-joined');
        void membership.notifyActorLeftAfterTransfer('tictactoe-room', actor).then(sourceNotified);
        return true;
      }
    }
  };
  const activation = {
    serial,
    beginActorTransfer(actorId) {
      events.push(`begin:${actorId}`);
    },
    spot: {
      async onLeaveActor(leftActor) {
        events.push(`leave:${leftActor.actorId}`);
      }
    },
    commitActorDeparture(actorId) {
      events.push(`commit:${actorId}`);
    }
  };
  const membership = new ZLinkSpotActorMembership({
    resolveActivation: () => activation,
    entryNodeRid: localNodeRid,
    actorTransferRuntime: {
      actorEntryNodeRid() {
        return localNodeRid;
      },
      clearRoutedActor(leftActor) {
        events.push(`clear:${leftActor.actorId}`);
      }
    }
  });

  await serial.execute(async () => {
    events.push('handler:start');
    await membership.leaveActor('tictactoe-room', actor);
    events.push('handler:end');
  });

  await sourceNotification;
  assert.deepEqual(events.filter(( event ) => event !== 'handler:end'), [
    'handler:start',
    'join-entry:play-node-a',
    'entry-commit',
    'entry-joined',
    'begin:player-1',
    'leave:player-1',
    'commit:player-1'
  ]);
  assert.equal(events.filter(( event ) => event === 'handler:end').length, 1);
  assert.ok(events.indexOf('handler:end') > events.indexOf('entry-joined'));
});

test('spot actor leave yields its current turn while the Entry rejoin is pending', async () => {
  const events = [];
  let sourceNotified;
  const sourceNotification = new Promise(( resolve ) => { sourceNotified = resolve; });
  const localNodeRid = zlink.RoutingId.from('play-node-a');
  let completeJoin;
  const actor = {
    actorId: 'player-1',
    context: {
      actorId: 'player-1',
      async [ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME](nodeRid) {
        events.push(`join-entry:${String(nodeRid)}`);
        return await new Promise(( resolve ) => {
          completeJoin = () => {
            events.push('entry-commit', 'entry-joined');
            void membership.notifyActorLeftAfterTransfer('bingo-room', actor).then(sourceNotified);
            resolve(true);
          };
        });
      }
    }
  };
  const activation = {
    meshName: 'test.mesh',
    serial: new framework.ZLinkSpotSerialTurnExecutor(),
    beginActorTransfer(actorId) {
      events.push(`begin:${actorId}`);
    },
    spot: {
      async onLeaveActor(leftActor) {
        events.push(`leave:${leftActor.actorId}`);
      }
    },
    commitActorDeparture(actorId) {
      events.push(`commit:${actorId}`);
    }
  };
  const membership = new ZLinkSpotActorMembership({
    resolveActivation: () => activation,
    entryNodeRid: localNodeRid,
    actorTransferRuntime: {
      actorEntryNodeRid() {
        return localNodeRid;
      },
      clearRoutedActor(leftActor) {
        events.push(`clear:${leftActor.actorId}`);
      }
    }
  });

  const leaving = activation.serial.execute(async () => {
    await membership.leaveActor('bingo-room', actor);
    events.push('handler:end');
  });
  await waitFor(() => events.includes('join-entry:play-node-a'));
  await activation.serial.execute(() => events.push('other-turn'));
  assert.equal(events.includes('handler:end'), false);
  completeJoin();
  await leaving;
  await sourceNotification;

  assert.deepEqual(events.filter(( event ) => event !== 'handler:end'), [
    'join-entry:play-node-a',
    'other-turn',
    'entry-commit',
    'entry-joined',
    'begin:player-1',
    'leave:player-1',
    'commit:player-1'
  ]);
  assert.equal(events.filter(( event ) => event === 'handler:end').length, 1);
  assert.ok(events.indexOf('handler:end') > events.indexOf('entry-joined'));
});

test('ZLinkSpotManager creates lists finds and closes spots with lifecycle order', async () => {
  const events = [];
  class StageSpot {
    configure() {
      events.push('configure');
    }
    async onCreate(request) {
      events.push(`onCreate:${request.decode()}`);
      return { accepted: true };
    }
    async onInitialize() {
      events.push('onInitialize');
    }
    async onClosing(context) {
      events.push(`onClosing:${context.reason}`);
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  const created = await manager.create('test.mesh', StageSpot, 'open');
  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.equal(typeof created.spotId, 'string');
  assert.deepEqual(events, ['configure', 'onCreate:open', 'onInitialize']);
  assert.deepEqual(await manager.find('test.mesh', created.spotId), { spotId: created.spotId });
  assert.deepEqual(await manager.list('test.mesh'), [{ spotId: created.spotId }]);
  assert.equal(await closeUserSpot(manager, 'test.mesh', created.spotId), true);
  assert.equal(await closeUserSpot(manager, 'test.mesh', created.spotId), false);
  assert.equal(await manager.find('test.mesh', created.spotId), null);
  assert.deepEqual(events, [
    'configure',
    'onCreate:open',
    'onInitialize',
    `onClosing:${framework.ZLinkSpotCloseReason.ExplicitClose}`
  ]);
});

test('ZLinkSpotManager consumes MeshNode Spot send and request records', async () => {
  const handled = [];
  class MeshSpot {}
  class MeshSpotPacket {
    handle(_spot, message, context) {
      handled.push({ message, context });
      return { echoed: message.value };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [MeshSpot],
    spotPacketHandlers: [{
      spotType: MeshSpot,
      handlerType: MeshSpotPacket,
      packetName: 'MeshSpotPacket'
    }]
  });
  const created = await manager.create('test.mesh', MeshSpot);
  const owner = {
    ownerKind: framework.ReadyOwnerKind.Spot,
    spotId: created.spotId
  };
  const sendParts = channelProtocol.encodeChannelEnvelopeParts(
    3,
    'mesh',
    'MeshSpotPacket',
    { value: 'sent' }
  ).map((part) => zlink.Message.from(part));
  const requestParts = channelProtocol.encodeChannelEnvelopeParts(
    1,
    'mesh',
    'MeshSpotPacket',
    { value: 'asked' }
  ).map((part) => zlink.Message.from(part));
  let replyParts;

  try {
    await manager.dispatchMeshSpot('test.mesh', owner, {
      kind: framework.ReceiveKind.SpotSend,
      parts: sendParts
    });
    await manager.dispatchMeshSpot('test.mesh', owner, {
      kind: framework.ReceiveKind.SpotRequest,
      parts: requestParts,
      reply(parts) {
        replyParts = parts.map((part) => zlink.Message.from(part));
        return zlink.SubmitResult.Ok;
      }
    });

    assert.deepEqual(handled.map((entry) => entry.message), [
      { value: 'sent' },
      { value: 'asked' }
    ]);
    const reply = channelProtocol.decodeChannelEnvelope(replyParts);
    assert.deepEqual(JSON.parse(reply.payload.toString()), { echoed: 'asked' });
  } finally {
    for (const part of sendParts) part.close();
    for (const part of requestParts) part.close();
    for (const part of replyParts ?? []) part.close();
    await closeUserSpot(manager, 'test.mesh', created.spotId);
  }
});

test('MeshNode User Spot request preserves a typed Rejected reply', async () => {
  const { createInternalFrameworkException, ZLinkFrameworkInternalErrorKind } = require(
    '../../packages/framework/dist/runtime/framework-errors-internal'
  );
  class Spot {}
  class RejectingPacket {
    handle() {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestRejected,
        'Closing authority rejects this request.'
      );
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [Spot],
    spotPacketHandlers: [{ spotType: Spot, handlerType: RejectingPacket, packetName: 'RejectingPacket' }]
  });
  const created = await manager.create('test.mesh', Spot);
  const parts = channelProtocol.encodeChannelEnvelopeParts(
    1,
    'mesh',
    'RejectingPacket',
    { value: 1 }
  ).map((part) => zlink.Message.from(part));
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const permit = await queue.acquire(undefined, 'remote');
  permit.markApplicationQueued(0);
  let releaseCount = 0;
  const release = permit.releaseAfterInternalProcessing.bind(permit);
  permit.releaseAfterInternalProcessing = () => {
    const wasReleased = permit.isReleased;
    release();
    if (!wasReleased && permit.isReleased) releaseCount += 1;
  };
  let reply;
  try {
    await runWithApplicationJobPermit(permit, () =>
      manager.dispatchMeshSpot(
        'test.mesh',
        { ownerKind: framework.ReadyOwnerKind.Spot, spotId: created.spotId },
        {
          kind: framework.ReceiveKind.SpotRequest,
          parts,
          reply(response) {
            assert.strictEqual(currentApplicationJobPermit(), permit);
            assert.equal(queue.snapshot().permitsInUse, 0n);
            reply = response.map((part) => zlink.Message.from(part));
            return zlink.SubmitResult.Ok;
          }
        }
      )
    );
    assert.equal(releaseCount, 1);
    assert.equal(queue.snapshot().permitsInUse, 0n);
    assert.throws(
      () => channelProtocol.decodeChannelReply(reply),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.Rejected
    );
  } finally {
    for (const part of parts) part.close();
    for (const part of reply ?? []) part.close();
    await closeUserSpot(manager, 'test.mesh', created.spotId);
  }
});

test('ZLinkSpotManager drain closes every local Spot in the selected mesh', async () => {
  const closed = [];
  class NaturalSpot {
    async onClosing() { closed.push('natural'); }
  }
  class RecreatedSpot {
    async onClosing() { closed.push('recreated'); }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [NaturalSpot, RecreatedSpot]
  });
  const natural = await manager.create('test.mesh', NaturalSpot);
  const recreated = await manager.create('test.mesh', RecreatedSpot);

  let completed = false;
  const draining = manager.drainForShutdown('test.mesh').then(() => { completed = true; });
  await draining;
  assert.equal(completed, true);
  assert.equal(await manager.find('test.mesh', recreated.spotId), null);
  assert.equal(await manager.find('test.mesh', natural.spotId), null);
  assert.deepEqual(closed.sort(), ['natural', 'recreated']);
});

test('ZLinkSpotManager reports HostShutdown only for shutdown-drained User and Instance Spots', async () => {
  const reasons = new Map();
  const record = (name) => async (context) => {
    reasons.set(name, context.reason);
  };
  class ExplicitUserSpot {
    onClosing = record('explicit-user');
  }
  class ShutdownUserSpot {
    onClosing = record('shutdown-user');
  }
  class ExplicitInstanceSpot {
    onClosing = record('explicit-instance');
  }
  class ShutdownInstanceSpot {
    onClosing = record('shutdown-instance');
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [ExplicitUserSpot, ShutdownUserSpot],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([
        ['explicit-instance', ExplicitInstanceSpot],
        ['shutdown-instance', ShutdownInstanceSpot]
      ])
    ]])
  });
  const explicitUser = await manager.create('test.mesh', ExplicitUserSpot);
  await manager.create('test.mesh', ShutdownUserSpot);
  const explicitInstanceRid = zlink.RoutingId.from('explicit-instance-rid');
  const shutdownInstanceRid = zlink.RoutingId.from('shutdown-instance-rid');
  await manager.materializeInstance(
    'test.mesh',
    'explicit-instance',
    explicitInstanceRid
  );
  await manager.materializeInstance(
    'test.mesh',
    'shutdown-instance',
    shutdownInstanceRid
  );

  assert.equal(await closeUserSpot(manager, 'test.mesh', explicitUser.spotId), true);
  assert.equal(await manager.close('test.mesh', explicitInstanceRid), true);
  await manager.drainForShutdown('test.mesh');

  assert.equal(
    reasons.get('explicit-user'),
    framework.ZLinkSpotCloseReason.ExplicitClose
  );
  assert.equal(
    reasons.get('explicit-instance'),
    framework.ZLinkSpotCloseReason.ExplicitClose
  );
  assert.equal(
    reasons.get('shutdown-user'),
    framework.ZLinkSpotCloseReason.HostShutdown
  );
  assert.equal(
    reasons.get('shutdown-instance'),
    framework.ZLinkSpotCloseReason.HostShutdown
  );
});

test('ZLinkSpotManager waits for Instance close cleanup before rematerializing the same intent', async () => {
  const closeEntered = createDeferred();
  const releaseClose = createDeferred();
  let initialized = 0;
  let closed = 0;
  class ReusableInstanceSpot {
    async onInitialize() {
      initialized++;
    }

    async onClosing() {
      closed++;
      closeEntered.resolve();
      await releaseClose.promise;
    }
  }
  const spotId = zlink.RoutingId.from('reusable-instance');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['reusable', ReusableInstanceSpot]])
    ]])
  });

  await manager.materializeInstance('test.mesh', 'reusable', spotId, 1n);
  const close = manager.close('test.mesh', spotId);
  await closeEntered.promise;
  const rematerialize = manager.materializeInstance('test.mesh', 'reusable', spotId, 2n);

  await Promise.resolve();
  assert.equal(initialized, 1);
  releaseClose.resolve();
  assert.equal(await close, true);
  await rematerialize;

  assert.equal(initialized, 2);
  assert.equal(closed, 1);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
  await manager.close('test.mesh', spotId);
});

test('ZLinkSpotManager does not merge pending Instance materialization generations', async () => {
  const firstStarted = createDeferred();
  const releaseFirst = createDeferred();
  let initialized = 0;
  class GenerationAwareInstanceSpot {
    async onInitialize() {
      initialized++;
      if (initialized === 1) {
        firstStarted.resolve();
        await releaseFirst.promise;
      }
    }
  }
  const spotId = zlink.RoutingId.from('generation-aware-instance');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['generation-aware', GenerationAwareInstanceSpot]])
    ]])
  });

  const first = manager.materializeInstance('test.mesh', 'generation-aware', spotId, 1n);
  await firstStarted.promise;
  const second = manager.materializeInstance('test.mesh', 'generation-aware', spotId, 2n);
  await Promise.resolve();
  assert.equal(initialized, 1);

  releaseFirst.resolve();
  await first;
  await second;
  assert.equal(initialized, 2);
  await manager.close('test.mesh', spotId);
});

test('ZLinkSpotManager converges to a newer Instance generation observed during dispatch', async () => {
  const firstStarted = createDeferred();
  const releaseFirst = createDeferred();
  let targetGeneration = 1n;
  let initialized = 0;
  const handled = [];
  class GenerationAwareInstanceSpot {
    async onInitialize() {
      initialized++;
      if (initialized === 1) {
        targetGeneration = 2n;
        firstStarted.resolve();
        await releaseFirst.promise;
      }
    }
  }
  class PingPacket {
    handle(_spot, message) {
      handled.push(message);
    }
  }
  const spotId = zlink.RoutingId.from('generation-converge-instance');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['generation-aware', GenerationAwareInstanceSpot]])
    ]]),
    spotPacketHandlers: [{
      spotType: GenerationAwareInstanceSpot,
      handlerType: PingPacket,
      packetName: 'PingPacket'
    }],
    instanceSpotApplicationTargetProvider: () => ({
      stableType: 'generation-aware',
      objectGeneration: targetGeneration
    })
  });
  const parts = channelProtocol.encodeChannelEnvelopeParts(
    3,
    'instance',
    'PingPacket',
    { generation: true }
  ).map((part) => zlink.Message.from(part));
  try {
    const dispatch = manager.dispatchMeshInstance(
      'test.mesh',
      { ownerKind: framework.ReadyOwnerKind.Spot, spotId },
      { kind: framework.ReceiveKind.InstanceSpotActivation, operationKind: 0, parts }
    );
    await firstStarted.promise;
    releaseFirst.resolve();
    await dispatch;
  } finally {
    for (const part of parts) part.close();
  }
  assert.equal(initialized, 2);
  assert.deepEqual(handled, [{ generation: true }]);
  await manager.close('test.mesh', spotId);
});

test('ZLinkSpotManager waits for the Close of an Instance before rematerializing', async () => {
  const releaseClosing = createDeferred();
  let initialized = 0;
  class ReusableInstanceSpot {
    async onInitialize() {
      initialized++;
    }
  }
  const spotId = zlink.RoutingId.from('closing-instance');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['reusable', ReusableInstanceSpot]])
    ]]),
    async beginInstanceClosingAuthority(_meshName, _spotId, onCommitted) {
      await releaseClosing.promise;
      onCommitted();
      return { release: async () => undefined };
    }
  });

  await manager.materializeInstance('test.mesh', 'reusable', spotId, 1n);
  const close = manager.close('test.mesh', spotId);
  const rematerialize = manager.materializeInstance('test.mesh', 'reusable', spotId, 2n);

  await Promise.resolve();
  assert.equal(initialized, 1);
  releaseClosing.resolve();
  assert.equal(await close, true);
  await rematerialize;

  assert.equal(initialized, 2);
  await manager.close('test.mesh', spotId);
});

test('ZLinkSpotManager establishes the durable Closing fence before explicit Instance cleanup', async () => {
  const order = [];
  let closingCalls = 0;
  class ExplicitCloseInstanceSpot {
    async onClosing() {
      closingCalls++;
      order.push('local-close');
    }
  }
  const spotId = zlink.RoutingId.from('explicit-durable-close');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['explicit', ExplicitCloseInstanceSpot]])
    ]]),
    async beginInstanceClosingAuthority(meshName, candidateSpotId, onCommitted) {
      assert.equal(meshName, 'test.mesh');
      assert.equal(String(candidateSpotId), String(spotId));
      order.push('durable-closing');
      onCommitted();
      return { release: async () => undefined };
    }
  });

  await manager.materializeInstance('test.mesh', 'explicit', spotId, 1n);
  assert.equal(await manager.close('test.mesh', spotId), true);
  assert.deepEqual(order, ['durable-closing', 'local-close']);
  assert.equal(closingCalls, 1);
  assert.equal(await manager.find('test.mesh', spotId), null);
});

test('ZLinkSpotManager releases Instance authority when no newer application is present', async () => {
  // Spot messaging §7 step 3: without Reincarnate, the Close operation releases the
  // authority through its own Closing fence; the generic release path stays unused.
  const released = [];
  const genericReleases = [];
  class RelocatedInstanceSpot {}
  const spotId = zlink.RoutingId.from('relocated-instance-close');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['relocated', RelocatedInstanceSpot]])
    ]]),
    instanceSpotApplicationTargetProvider: () => undefined,
    async beginInstanceClosingAuthority(meshName, candidateSpotId, onCommitted) {
      onCommitted();
      return { release: async () => { released.push([meshName, String(candidateSpotId)]); } };
    },
    async releaseInstanceAuthority(meshName, candidateSpotId, objectGeneration) {
      genericReleases.push([meshName, String(candidateSpotId), objectGeneration]);
    }
  });

  await manager.materializeInstance('test.mesh', 'relocated', spotId, 7n);
  assert.equal(await manager.close('test.mesh', spotId), true);
  assert.deepEqual(released, [['test.mesh', String(spotId)]]);
  assert.deepEqual(genericReleases, []);
});

test('Host Instance Close without Reincarnate releases the closed generation through the Instance authority owner', async () => {
  // The host's Instance authority release also forgets the node's Ready
  // projection. A Closing-fence release that skips it leaves the closed
  // generation Ready on the node, and a request on a cached Ready route then
  // rematerializes that same generation instead of being refused.
  const ownerReleases = [];
  const fenceOnlyReleases = [];
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const node = new ServiceStatefulRuntime({
    topology: { peer: () => undefined },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    setServiceIngress() {},
    sendService: () => true
  }, 'node-a', 3n);
  class ClosedInstanceSpot {}
  const spotId = zlink.RoutingId.from('host-instance-close');
  const route = {
    targetNodeRid: 'node-a', targetNodeGeneration: 3n,
    targetSpotId: String(spotId), objectGeneration: 7n,
    ownerId: 'node-a', authorityOwnerGeneration: 4n,
    leaseGeneration: 1n, storeVersion: 'store-v7'
  };
  node.activateInstanceSpot(String(spotId), 'closed', 7n, 4n);
  node.registerInstanceIntent('closed', route);
  const factory = new ZLinkSpotRuntimeOptionsFactory({
    registration: framework.createFrameworkRegistration(),
    channelTransport: {},
    routeTransport: {},
    addressTransport: {},
    spotPublisherTransport: {},
    meshRouters: { spotRouterChannelIdByMesh: () => new Map() },
    runtimeEventPublisher: {},
    spotNodeRuntime: () => undefined,
    actorManager: () => undefined,
    locationLifecycle: () => undefined,
    releaseInstanceAuthority: async (meshName, candidateSpotId, objectGeneration) => {
      ownerReleases.push([meshName, candidateSpotId, objectGeneration]);
      node.completeClosedInstance(candidateSpotId, objectGeneration);
    },
    beginInstanceIdleClosingAuthority: async () => undefined,
    beginInstanceClosingAuthority: async (_meshName, _spotId, onCommitted) => {
      onCommitted();
      return {
        release: async () => {
          fenceOnlyReleases.push(String(_spotId));
        },
        reincarnate: async () => {
          throw new Error('Close without a pending intent must not reincarnate.');
        }
      };
    },
    createLocationSpotRouteResolver: () => undefined,
    boundSessionRelay: { boundSessions: {} },
    actorHandoff: {},
    dispatchErrorReporter: () => ({}),
    runtimeOrPreStartErrorSink: {},
    detachedTaskRunner,
    metrics: {},
    admission: {}
  });
  const runtimeOptions = factory.create({});
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['closed', ClosedInstanceSpot]])
    ]]),
    instanceSpotApplicationTargetProvider: (_meshName, candidateSpotId) =>
      node.instanceSpotApplicationTarget(String(candidateSpotId)),
    beginInstanceClosingAuthority: runtimeOptions.beginInstanceClosingAuthority
  });

  await manager.materializeInstance('test.mesh', 'closed', spotId, 7n);
  assert.equal(await manager.close('test.mesh', spotId), true);
  assert.equal(node.instanceSpotApplicationTarget(String(spotId)), undefined);
  assert.equal(node.registry.spot(String(spotId)), undefined);
  assert.deepEqual(ownerReleases, [['test.mesh', String(spotId), 7n]]);
  assert.deepEqual(fenceOnlyReleases, []);

  // The old Ready route can no longer provide an application target. Closing
  // that incarnation again must leave a subsequently published one available.
  node.activateInstanceSpot(String(spotId), 'closed', 8n, 4n);
  node.registerInstanceIntent('closed', { ...route, objectGeneration: 8n, storeVersion: 'store-v8' });
  await runtimeOptions.releaseInstanceAuthority('test.mesh', spotId, 7n);
  assert.equal(node.instanceSpotApplicationTarget(String(spotId)).objectGeneration, 8n);
  await node.close();
});

test('Instance context close returns after activation completion', async () => {
  const closingEntered = createDeferred();
  const releaseClosing = createDeferred();
  const events = [];
  let durableCloseCalls = 0;
  class DeferredCloseInstanceSpot {}
  const spotId = zlink.RoutingId.from('deferred-activation-close');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([
      ['test.mesh', new Map([['deferred', DeferredCloseInstanceSpot]])]
    ]),
    async beginInstanceClosingAuthority(_meshName, _spotId, onCommitted) {
      closingEntered.resolve();
      await releaseClosing.promise;
      onCommitted();
      durableCloseCalls++;
      events.push('durable-closing');
      return { release: async () => undefined };
    }
  });

  await manager.materializeInstance('test.mesh', 'deferred', spotId, 1n);
  let closeResult = Symbol('pending');
  const operation = manager.executeOnSpot(DeferredCloseInstanceSpot, spotId, async (spot) => {
    closeResult = spot.context.close();
    assert.equal(closeResult instanceof Promise, true);
    events.push('close-returned');
  });

  await operation;
  assert.equal(closeResult instanceof Promise, true);
  let closeResultSettled = false;
  const closeSettlement = closeResult.then(
    (result) => {
      closeResultSettled = true;
      return result;
    },
    (error) => {
      closeResultSettled = true;
      throw error;
    }
  );
  await closingEntered.promise;
  assert.equal(closeResultSettled, false);
  assert.equal(durableCloseCalls, 0);
  assert.deepEqual(events, ['close-returned']);

  const activation = manager.resolveRelocationActivation('test.mesh', spotId);
  const laterLifecycle = activation.serial.executeLifecycleOperation(() => {
    events.push('later-lifecycle');
  });
  const laterLifecycleRejected = assert.rejects(
    laterLifecycle,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  await Promise.resolve();
  assert.equal(events.includes('later-lifecycle'), false);

  releaseClosing.resolve();
  assert.equal(await closeSettlement, true);
  await laterLifecycleRejected;
  await waitFor(() => durableCloseCalls === 1);
  assert.equal(await manager.find('test.mesh', spotId), null);
  assert.deepEqual(events, ['close-returned', 'durable-closing']);
});

test('Spot Close retains its lifecycle item until a failed authority decision settles', async () => {
  const enteredAuthority = createDeferred();
  const finishAuthority = createDeferred();
  const events = [];
  class Spot {}
  const spotId = zlink.RoutingId.from('failed-close-fifo');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', Spot]])]]),
    beginInstanceClosingAuthority: async () => {
      events.push('authority-start');
      enteredAuthority.resolve();
      await finishAuthority.promise;
      throw new Error('authority failed');
    }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  const activation = manager.resolveRelocationActivation('test.mesh', spotId);
  const close = manager.close('test.mesh', spotId);
  await enteredAuthority.promise;
  const laterLifecycle = activation.serial.executeLifecycleOperation(() => {
    events.push('later-lifecycle');
  });
  await Promise.resolve();
  assert.deepEqual(events, ['authority-start']);
  finishAuthority.resolve();
  await assert.rejects(() => close, /authority failed/);
  await laterLifecycle;
  assert.deepEqual(events, ['authority-start', 'later-lifecycle']);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
});

test('ZLinkSpotManager leaves an explicit Instance intact when the durable Closing CAS loses', async () => {
  let closingCalls = 0;
  class CasLosingInstanceSpot {
    async onClosing() {
      closingCalls++;
    }
  }
  const spotId = zlink.RoutingId.from('explicit-durable-close-cas-loser');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['explicit', CasLosingInstanceSpot]])
    ]]),
    beginInstanceClosingAuthority: async () => undefined
  });

  await manager.materializeInstance('test.mesh', 'explicit', spotId, 1n);
  assert.equal(await manager.close('test.mesh', spotId), false);
  assert.equal(closingCalls, 0);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
  await manager.close('test.mesh', spotId);
});

test('Close holds admission until a pending authority CAS reports its outcome', async () => {
  const casResult = createDeferred();
  const entered = createDeferred();
  const spotId = zlink.RoutingId.from('pending-authority-decision');
  let storedState = 'ready';
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', class {}]])]]),
    async beginInstanceClosingAuthority(_meshName, _spotId, onCommitted) {
      storedState = 'closing';
      entered.resolve();
      await casResult.promise;
      onCommitted();
      return { release: async () => undefined };
    }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  const close = manager.close('test.mesh', spotId);
  await entered.promise;
  assert.equal(storedState, 'closing');
  assert.equal(manager.isSpotClosing('test.mesh', spotId), false);
  let decided = false;
  const admission = manager.pendingSpotCloseDecision('test.mesh', spotId).then(() => {
    decided = true;
    return manager.isSpotClosing('test.mesh', spotId);
  });
  await Promise.resolve();
  assert.equal(decided, false);
  casResult.resolve();
  assert.equal(await admission, true);
  assert.equal(await close, true);
});

test('Close leaves admission Ready when authority CAS fails before commit', async () => {
  const spotId = zlink.RoutingId.from('failed-authority-decision');
  let closingCalls = 0;
  class Spot { async onClosing() { closingCalls++; } }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', Spot]])]]),
    beginInstanceClosingAuthority: async () => { throw new Error('CAS failed'); }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  await assert.rejects(() => manager.close('test.mesh', spotId), /CAS failed/);
  assert.equal(manager.isSpotClosing('test.mesh', spotId), false);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
  assert.equal(closingCalls, 0);
});

test('User Join membership settles before a later Close checks Ready authority', async () => {
  const spotId = 'join-before-close-lane';
  const leaveEntered = createDeferred();
  const finishLeave = createDeferred();
  let authorityState = 'ready';
  let casCalls = 0;
  let closingCalls = 0;
  class Spot {
    async onActorJoin() { return { accepted: true }; }
    async onJoinedActor() {}
    async onClosing() { closingCalls++; }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [Spot],
    entrySpotCallbacks: {
      async onLeaveActor() {
        leaveEntered.resolve();
        await finishLeave.promise;
      }
    }
  });
  await manager.getOrCreate('test.mesh', Spot, spotId);
  const actor = {
    actorId: 'lane-actor',
    context: {
      actorId: 'lane-actor',
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'lane-actor', generation: 1n },
          actorType: 'player',
          membershipEpoch: 1n
        };
      }
    }
  };
  const request = zlink.Message.from(JSON.stringify('join'));
  try {
    const joining = manager.admitActorJoin(spotId, actor, request, () => undefined);
    await leaveEntered.promise;
    const closing = manager.closeUserWithAuthority('test.mesh', spotId, async (onCommitted) => {
      casCalls++;
      authorityState = 'closing';
      onCommitted();
      return { release: async () => { authorityState = 'missing'; } };
    });
    assert.equal(authorityState, 'ready');
    finishLeave.resolve();
    assert.equal((await joining).accepted, true);
    assert.equal(await closing, false);
    assert.equal(authorityState, 'ready');
    assert.deepEqual([casCalls, closingCalls], [0, 0]);
    assert.notEqual(await manager.find('test.mesh', spotId), null);
  } finally {
    request.close();
  }
});

test('User Close commits before a later Join and returns NotFound', async () => {
  const spotId = 'close-before-join-lane';
  const casEntered = createDeferred();
  const finishCas = createDeferred();
  let authorityState = 'ready';
  let joinCalls = 0;
  class Spot {
    async onActorJoin() { joinCalls++; return { accepted: true }; }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [Spot]
  });
  await manager.getOrCreate('test.mesh', Spot, spotId);
  const closing = manager.closeUserWithAuthority('test.mesh', spotId, async (onCommitted) => {
    authorityState = 'closing';
    casEntered.resolve();
    await finishCas.promise;
    onCommitted();
    return { release: async () => { authorityState = 'missing'; } };
  });
  await casEntered.promise;
  const actor = {
    actorId: 'lane-actor',
    context: {
      actorId: 'lane-actor',
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'lane-actor', generation: 1n },
          actorType: 'player',
          membershipEpoch: 1n
        };
      }
    }
  };
  const request = zlink.Message.from(JSON.stringify('join'));
  try {
    const joining = manager.admitActorJoin(spotId, actor, request, () => undefined);
    finishCas.resolve();
    await assert.rejects(
      () => joining,
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
    );
    assert.equal(await closing, true);
    assert.equal(authorityState, 'missing');
    assert.equal(joinCalls, 0);
  } finally {
    request.close();
  }
});

test('User Close seal returns NotFound for a formal remote Actor Join at Mesh ingress', async () => {
  const closingEntered = createDeferred();
  const finishClosing = createDeferred();
  let joinCalls = 0;
  class RoomSpot {
    async onActorJoin() { joinCalls++; return { accepted: true }; }
    async onClosing() { closingEntered.resolve(); await finishClosing.promise; }
  }
  const spotId = zlink.RoutingId.from('closing-remote-join');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, id) => formalNativeSpot(id)
  });
  await manager.getOrCreate('test.mesh', RoomSpot, spotId);
  const close = manager.closeUserWithAuthority('test.mesh', spotId, async (onCommitted) => {
    onCommitted();
    return { release: async () => undefined };
  });
  const message = zlink.Message.from(JSON.stringify({
    packetName: '__zlink.actor.join_spot.request',
    phase: 'admission',
    transferId: 'closing-remote-transfer',
    actorId: 'remote-player',
    actorType: 'PlayerActor',
    actorNodeRid: 'source-node',
    actorGeneration: '1',
    routerChannelId: 'test.mesh',
    request: Buffer.from('join-room').toString('base64'),
    handoffBacklog: []
  }));
  try {
    await closingEntered.promise;
    await assert.rejects(
      () => manager.dispatchMeshActorJoin('test.mesh', {
        ownerKind: framework.ReadyOwnerKind.Spot,
        spotId,
        actor: null
      }, {
        kind: framework.ReceiveKind.SpotControl,
        kindData: {
          kind: 'actorControl',
          currentActor: {
            nodeRid: zlink.RoutingId.from('source-node'),
            actorId: 'remote-player',
            generation: 1n
          },
          currentSpotGeneration: 1n
        },
        parts: [message],
        replyActorJoin: () => assert.fail('sealed remote Join must not reply as accepted')
      }),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
    );
    assert.equal(joinCalls, 0);
  } finally {
    message.close();
    finishClosing.resolve();
  }
  assert.equal(await close, true);
});

test('Relocation seal prevents Close CAS and preserves admission', async () => {
  const spotId = zlink.RoutingId.from('relocating-close-conflict');
  let authorityCalls = 0;
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', class {}]])]]),
    beginInstanceClosingAuthority: async () => { authorityCalls++; throw new Error('unexpected CAS'); }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  const activation = manager.resolveRelocationActivation('test.mesh', spotId);
  const relocationSeal = activation.sealExecution();
  await assert.rejects(
    () => manager.close('test.mesh', spotId),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(authorityCalls, 0);
  assert.equal(manager.isSpotClosing('test.mesh', spotId), false);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
  activation.abortExecutionSeal(relocationSeal);
});

test('Close invokes OnClosing after a yielded continuation finishes', async () => {
  const spotId = zlink.RoutingId.from('yielded-close-boundary');
  const entered = createDeferred();
  const release = createDeferred();
  let continued = false;
  let closingCalls = 0;
  class Spot { async onClosing() { assert.equal(continued, true); closingCalls++; } }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', Spot]])]]),
    beginInstanceClosingAuthority: async (_meshName, _spotId, onCommitted) => {
      onCommitted();
      return { release: async () => undefined };
    }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  const activation = manager.resolveRelocationActivation('test.mesh', spotId);
  const turn = activation.serial.execute(async () => {
    entered.resolve();
    await activation.serial.yieldPromise(release.promise);
    continued = true;
  });
  await entered.promise;
  const close = manager.close('test.mesh', spotId);
  await waitFor(() => manager.isSpotClosing('test.mesh', spotId));
  assert.equal(closingCalls, 0);
  release.resolve();
  await turn;
  assert.equal(await close, true);
  assert.equal(closingCalls, 1);
});

test('OnClosing receives NotFound for later lifecycle work while Close keeps its lifecycle slot', async () => {
  const spotId = zlink.RoutingId.from('closing-inside-turn');
  const events = [];
  let activation;
  let laterLifecycle;
  class Spot {
    async onClosing() {
      events.push(`onClosing:turn=${activation.serial.isCurrentTurn}`);
      laterLifecycle = activation.serial.executeLifecycleOperation(() => {
        events.push('later-lifecycle');
      }).then(() => undefined, (error) => error);
      await new Promise((resolve) => setImmediate(resolve));
      events.push('onClosing:end');
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', Spot]])]]),
    // Spot messaging §7 step 3: the Close operation releases through its Closing fence.
    beginInstanceClosingAuthority: async (_meshName, _spotId, onCommitted) => {
      onCommitted();
      return { release: async () => { events.push('authority-released'); } };
    }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  activation = manager.resolveRelocationActivation('test.mesh', spotId);
  assert.equal(await manager.close('test.mesh', spotId), true);
  assert.equal((await laterLifecycle).kind, framework.ZLinkFrameworkErrorKind.NotFound);
  assert.deepEqual(events, [
    'onClosing:turn=true',
    'onClosing:end',
    'authority-released'
  ]);
});

test('OnClosing failure is diagnosed while Close finishes cleanup once', async () => {
  const spotId = zlink.RoutingId.from('diagnosed-close-failure');
  const diagnostics = [];
  let closingCalls = 0;
  let releaseCalls = 0;
  class Spot { async onClosing() { closingCalls++; throw new Error('callback failed'); } }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['test', Spot]])]]),
    // Spot messaging §7 step 3: the Close operation releases through its Closing fence.
    beginInstanceClosingAuthority: async (_meshName, _spotId, onCommitted) => {
      onCommitted();
      return { release: async () => { releaseCalls++; } };
    },
    closeErrorSink: { reportRuntimeTaskException: (name, error) => diagnostics.push([name, error]) }
  });
  await manager.materializeInstance('test.mesh', 'test', spotId, 1n);
  assert.equal(await manager.close('test.mesh', spotId), true);
  assert.equal(await manager.close('test.mesh', spotId), false);
  assert.deepEqual([closingCalls, releaseCalls, diagnostics.length], [1, 1, 1]);
  assert.match(diagnostics[0][0], /onClosing/);
  assert.match(diagnostics[0][1].message, /callback failed/);
});

test('ZLinkSpotManager blocks Instance rematerialization while durable close CAS is pending', async () => {
  const releaseClosing = createDeferred();
  let initialized = 0;
  class CasPendingInstanceSpot {
    async onInitialize() {
      initialized++;
    }
  }
  const spotId = zlink.RoutingId.from('explicit-durable-close-pending');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['explicit', CasPendingInstanceSpot]])
    ]]),
    beginInstanceClosingAuthority: async (_meshName, _spotId, onCommitted) => {
      const authority = await releaseClosing.promise;
      onCommitted();
      return authority;
    }
  });

  await manager.materializeInstance('test.mesh', 'explicit', spotId, 1n);
  const close = manager.close('test.mesh', spotId);
  const rematerialize = manager.materializeInstance('test.mesh', 'explicit', spotId, 2n);

  await Promise.resolve();
  assert.equal(initialized, 1);
  assert.equal(manager.isSpotClosing('test.mesh', spotId), false);
  releaseClosing.resolve({
    release: async () => undefined
  });
  assert.equal(await close, true);
  await rematerialize;
  assert.equal(initialized, 2);
  await manager.close('test.mesh', spotId);
});

test('ZLinkSpotManager evicts an idle Instance Spot with the contracted close reason', async () => {
  let closingReason;
  const order = [];
  class IdleInstanceSpot {
    async onClosing(context) {
      order.push('local-close');
      closingReason = context.reason;
    }
  }
  const spotId = zlink.RoutingId.from('idle-instance');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['idle', IdleInstanceSpot]])
    ]]),
    instanceSpotIdleTimeoutMs: new Map([['test.mesh', 5]]),
    async beginInstanceIdleClosingAuthority(meshName, candidateSpotId, onCommitted) {
      assert.equal(meshName, 'test.mesh');
      assert.equal(String(candidateSpotId), String(spotId));
      order.push('durable-closing');
      onCommitted();
      return { release: async () => undefined };
    }
  });

  await manager.materializeInstance('test.mesh', 'idle', spotId, 1n);
  await waitFor(() => closingReason !== undefined, 1000);

  assert.equal(closingReason, framework.ZLinkSpotCloseReason.IdleEvicted);
  assert.deepEqual(order, ['durable-closing', 'local-close']);
  assert.equal(await manager.find('test.mesh', spotId), null);
});

test('ZLinkSpotManager cancels idle eviction when the durable Closing fence loses CAS', async () => {
  let closingCalls = 0;
  class IdleInstanceSpot {
    async onClosing() { closingCalls++; }
  }
  const spotId = zlink.RoutingId.from('idle-instance-cas-loser');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['idle', IdleInstanceSpot]])
    ]]),
    instanceSpotIdleTimeoutMs: new Map([['test.mesh', 5]]),
    beginInstanceIdleClosingAuthority: async () => undefined
  });

  await manager.materializeInstance('test.mesh', 'idle', spotId, 1n);
  await new Promise((resolve) => setTimeout(resolve, 40));

  assert.equal(closingCalls, 0);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
  await manager.close('test.mesh', spotId);
});

test('ZLinkSpotManager cancels idle eviction before CAS when local occupancy appears', async () => {
  let authorityCalls = 0;
  let activation;
  let occupied = false;
  const idleTimeouts = new Map([['test.mesh', 5]]);
  class OccupiedIdleInstanceSpot {}
  const spotId = zlink.RoutingId.from('idle-instance-occupied');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([[
      'test.mesh',
      new Map([['idle', OccupiedIdleInstanceSpot]])
    ]]),
    instanceSpotIdleTimeoutMs: idleTimeouts,
    actorCountProvider: () => {
      // An Actor arrives after the sweep chose the empty Spot.
      if (activation?.isIdleEvicting !== true) return 0;
      occupied = true;
      idleTimeouts.set('test.mesh', 0);
      return 1;
    },
    async beginInstanceIdleClosingAuthority() {
      authorityCalls++;
      throw new Error('idle CAS must not start after occupancy appears');
    }
  });

  await manager.materializeInstance('test.mesh', 'idle', spotId, 1n);
  activation = manager.resolveRelocationActivation('test.mesh', spotId);
  await waitFor(() => occupied, 1000);
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(authorityCalls, 0);
  assert.notEqual(await manager.find('test.mesh', spotId), null);
  assert.equal(await manager.close('test.mesh', spotId), true);
  assert.equal(await manager.find('test.mesh', spotId), null);
});

test('ZLinkSpotManager rejects a public same-Spot operation instead of running it re-entrantly', async () => {
  class SerialSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [SerialSpot]
  });
  const created = await manager.create('test.mesh', SerialSpot);

  await manager.executeOnSpot(SerialSpot, created.spotId, async () => {
    await assert.rejects(
      () => manager.executeOnSpot(SerialSpot, created.spotId, () => undefined),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
    );
  });
  await closeUserSpot(manager, 'test.mesh', created.spotId);
});

test('ZLinkSpotManager shares concurrent close and completes it after onClosing failure', async () => {
  const entered = createDeferred();
  const release = createDeferred();
  let closingCalls = 0;
  let nativeDisposes = 0;
  class FailingCloseSpot {
    async onClosing() {
      closingCalls++;
      entered.resolve();
      await release.promise;
      throw new Error('close lifecycle failed');
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [FailingCloseSpot],
    createNativeSpot: () => ({
      routingId: 'failing-close-room',
      setDispatchHandler() {},
      setSubscription() {},
      subscribe() { return false; },
      recvActorLifecycle() { return null; },
      drainReply() { return 0; },
      drainChannelReply() { return 0; },
      recvRoute() { return false; },
      onSendReady() {},
      async dispose() { nativeDisposes++; }
    })
  });
  await manager.getOrCreate('test.mesh', FailingCloseSpot, 'failing-close-room');

  const first = closeUserSpot(manager, 'test.mesh', 'failing-close-room');
  await entered.promise;
  const second = closeUserSpot(manager, 'test.mesh', 'failing-close-room');
  assert.equal(await manager.find('test.mesh', 'failing-close-room'), null);
  release.resolve();
  assert.deepEqual(await Promise.all([first, second]), [true, true]);

  assert.equal(closingCalls, 1);
  assert.equal(nativeDisposes, 1);
  assert.equal(await manager.find('test.mesh', 'failing-close-room'), null);
  assert.equal(await closeUserSpot(manager, 'test.mesh', 'failing-close-room'), false);
  assert.equal(await manager.find('test.mesh', 'failing-close-room'), null);
});

test('ZLinkSpotManager claims location before activation and releases on close', async () => {
  const store = new framework.ZLinkInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const nodeA = await locationLifecycleNode(store, 'owner-a', 'node-a');
  const nodeB = await locationLifecycleNode(store, 'owner-b', 'node-b');
  let activatedA = 0;
  let constructedB = 0;
  let activatedB = 0;

  class StageSpot {
    async onCreate() {
      activatedA++;
      const row = await store.resolveSpot({ meshName: 'play', spotId: 'room-1' });
      assert.equal(row.ownerId, 'owner-a');
      return { accepted: true };
    }
  }

  class LosingSpot {
    constructor() {
      constructedB++;
    }

    onCreate() {
      activatedB++;
      return { accepted: true };
    }
  }

  const managerA = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    nodeRid: rid('node-a'),
    nodeGenerationProvider: () => 1n,
    locationLifecycle: nodeA.lifecycle,
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId, 11n)
  });
  const managerB = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [LosingSpot],
    nodeRid: rid('node-b'),
    nodeGenerationProvider: () => 1n,
    locationLifecycle: nodeB.lifecycle,
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId, 12n)
  });

  const created = await managerA.getOrCreate('play', StageSpot, 'room-1');
  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);

  const loser = await managerB.getOrCreate('play', LosingSpot, 'room-1');
  assert.equal(loser.state, framework.ZLinkSpotCreateState.Existing);
  assert.equal(activatedA, 1);
  assert.equal(constructedB, 0);
  assert.equal(activatedB, 0);

  await closeUserSpot(managerA, 'play', 'room-1');
  assert.equal(await store.resolveSpot({ meshName: 'play', spotId: 'room-1' }), undefined);
});

test('ZLinkSpotManager scopes identical Spot RIDs and Core Spot creation by MeshName', async () => {
  class StageSpot {
    onCreate() {
      return { accepted: true };
    }
  }

  const createdNativeSpots = [];
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    createNativeSpot: (meshName, spotId) => {
      createdNativeSpots.push(`${meshName}:${spotId}`);
      return formalNativeSpot(spotId);
    }
  });

  assert.equal(
    (await manager.getOrCreate('mesh.a', StageSpot, 'shared-room')).state,
    framework.ZLinkSpotCreateState.Created
  );
  assert.equal(
    (await manager.getOrCreate('mesh.b', StageSpot, 'shared-room')).state,
    framework.ZLinkSpotCreateState.Created
  );
  assert.deepEqual(createdNativeSpots, ['mesh.a:shared-room', 'mesh.b:shared-room']);
  assert.deepEqual(await manager.list('mesh.a'), [{ spotId: 'shared-room' }]);
  assert.deepEqual(await manager.list('mesh.b'), [{ spotId: 'shared-room' }]);

  assert.equal(await closeUserSpot(manager, 'mesh.a', 'shared-room'), true);
  assert.equal(await manager.find('mesh.a', 'shared-room'), null);
  assert.deepEqual(await manager.find('mesh.b', 'shared-room'), { spotId: 'shared-room' });
  assert.equal(await closeUserSpot(manager, 'mesh.b', 'shared-room'), true);
});

test('local User Spot onCreate preserves an empty application exception', async () => {
  class CallbackFailure extends Error {}
  const original = new CallbackFailure();
  class FailingSpot {
    async onCreate() {
      throw original;
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    spotFactories: [FailingSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId)
  });
  await assert.rejects(
    () => manager.getOrCreate('test.mesh', FailingSpot, 'callback-cause'),
    (error) => {
      assert.equal(error, original);
      assert.equal(error.constructor, CallbackFailure);
      assert.equal(error.message, '');
      return true;
    }
  );
});

test('ZLinkSpotManager rolls location claim back when activation fails or rejects', async () => {
  const store = new framework.ZLinkInMemoryLocationStore(() => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)));
  const node = await locationLifecycleNode(store, 'owner-a', 'node-a');

  class FailingSpot {
    async onCreate() {
      throw new Error('spot activation failed');
    }
  }
  class RejectingSpot {
    async onCreate() {
      return { accepted: false };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [FailingSpot, RejectingSpot],
    nodeRid: rid('node-a'),
    nodeGenerationProvider: () => 1n,
    locationLifecycle: node.lifecycle,
    locationMeshName: 'play',
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId, 13n)
  });

  await assert.rejects(
    () => manager.getOrCreate('test.mesh', FailingSpot, 'fail-room'),
    /spot activation failed/
  );
  assert.equal(await store.resolveSpot({ meshName: 'play', spotId: 'fail-room' }), undefined);

  const rejected = await manager.getOrCreate('test.mesh', RejectingSpot, 'reject-room');
  assert.equal(rejected.state, framework.ZLinkSpotCreateState.Rejected);
  assert.equal(await store.resolveSpot({ meshName: 'play', spotId: 'reject-room' }), undefined);
});

test('ZLinkSpotManager passes dotnet-shaped context into spot constructor', async () => {
  let capturedContext;
  class StageSpot {
    constructor(context) {
      capturedContext = context;
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    nodeRid: 'node-a'
  });
  const created = await manager.getOrCreate('test.mesh', StageSpot, 'stage-a');

  assert.equal(capturedContext.spotId, 'stage-a');
  assert.equal(capturedContext.nodeRid, 'node-a');
  assert.equal(typeof capturedContext.addTimer, 'function');
  assert.equal(typeof capturedContext.close, 'function');
  assert.equal(typeof capturedContext.handlers.addPacket, 'function');
  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
});

test('ZLinkSpotManager resolves context nodeRid from the provider once and freezes the snapshot', async () => {
  // ZLinkSpotContext.nodeRid is `readonly` per the formal spec
  // (04-spots.ko.md ZLinkSpotCommonContext) and createSpotContext freezes
  // identity fields via withImmutableSpotIdentity. The provider indirection
  // only lets the manager defer resolution until Spot creation (when the
  // MeshNode routing id is guaranteed to be known); it is not a live getter,
  // so a later provider change must not leak into an already-materialized
  // context.
  let nodeRid = 'node-before-start';
  let capturedContext;
  class StageSpot {
    constructor(context) {
      capturedContext = context;
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    nodeRidProvider: () => nodeRid
  });
  const created = await manager.getOrCreate('test.mesh', StageSpot, 'stage-lazy-node');

  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.equal(capturedContext.nodeRid, 'node-before-start');
  nodeRid = 'node-after-start';
  assert.equal(capturedContext.nodeRid, 'node-before-start');
  assert.equal(Object.getOwnPropertyDescriptor(capturedContext, 'nodeRid').writable, false);
});

test('ZLinkSpotManager passes empty framework message to onCreate without payload', async () => {
  const requests = [];
  class StageSpot {
    async onCreate(request) {
      requests.push(request.decode());
      return { accepted: true };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  const created = await manager.create('test.mesh', StageSpot);

  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.equal(requests.length, 1);
  assert.equal(requests[0], undefined);
});

test('ZLinkSpotManager create request DTOs can be decoded with framework messages', async () => {
  const payloads = [
    { kind: 'json', ready: true },
    { kind: 'messagepack', ready: true },
    { kind: 'protobuf', ready: true }
  ];
  const decoded = [];
  class CodecSpot {
    async onCreate(request) {
      decoded.push(request.decode());
      return { accepted: true };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [CodecSpot]
  });
  for (const payload of payloads) {
    const created = await manager.create('test.mesh', CodecSpot, payload);
    assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  }

  assert.deepEqual(decoded, [
    { kind: 'json', ready: true },
    { kind: 'messagepack', ready: true },
    { kind: 'protobuf', ready: true }
  ]);
  assert.equal(connector.ZlinkStreamCodec.Json, json.toJson({}).codec);
});

test('ZLinkSpotManager create request uses configured custom serializer without raw request code', async () => {
  const decoded = [];
  class CodecSpot {
    async onCreate(request) {
      decoded.push(request.decode());
      return { accepted: true, reply: { text: 'created' } };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [CodecSpot],
    messageSerializers: new Map([['application/x-custom-text', customTextSerializer()]])
  });

  const created = await manager.create('test.mesh', CodecSpot, { text: 'open' });

  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.deepEqual(decoded, [{ text: 'open' }]);
  assert.deepEqual(created.reply, { text: 'created' });
});

test('ZLinkSpotManager create request decodes with a registered application/json serializer', async () => {
  const decoded = [];
  class CodecSpot {
    async onCreate(request) {
      decoded.push(request.decode());
      return { accepted: true };
    }
  }

  const serializer = {
    serialize(value) {
      return framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify({ value })));
    },
    deserialize(payload) {
      return {
        codec: 'registered-json',
        value: JSON.parse(Buffer.from(payload.data()).toString()).value
      };
    }
  };
  const registration = framework.createFrameworkRegistration({
    codecs: { serializers: [{ contentType: 'application/json', serializer }] }
  });
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [CodecSpot],
    messageSerializers: registration.messageSerializers
  });

  const created = await manager.create('test.mesh', CodecSpot, { text: 'open' });

  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.deepEqual(decoded, [{ codec: 'registered-json', value: { text: 'open' } }]);
});

test('ZLinkSpotManager preserves binary serializer content type through onCreate', async () => {
  const decoded = [];
  class CodecSpot {
    async onCreate(request) {
      decoded.push(request.decode());
      return { accepted: true };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [CodecSpot],
    messageSerializers: new Map([['application/x-custom-binary', customBinarySerializer()]])
  });

  const created = await manager.create('test.mesh', CodecSpot, { text: 'open' });

  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.deepEqual(decoded, [{ text: 'open' }]);
});

test('ZLinkSpotManager create request uses binary codec extensions without raw request code', async () => {
  const cases = [
    ['messagepack', msgpack.createMessagePackSerializer()]
  ];

  for (const [name, serializer] of cases) {
    const decoded = [];
    class CodecSpot {
      async onCreate(request) {
        decoded.push(request.decode());
        return { accepted: true, reply: { text: `${name}:created` } };
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner: detachedTaskRunner,
      spotFactories: [CodecSpot],
      messageSerializers: new Map([[`application/x-test-${name}`, serializer]])
    });

    const created = await manager.create('test.mesh', CodecSpot, { text: `${name}:open` });

    assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
    assert.deepEqual(decoded, [{ text: `${name}:open` }]);
    assert.deepEqual(created.reply, { text: `${name}:created` });
  }
});

test('spot handler registry records packet and subscribe registrations from configure', async () => {
  class PacketHandler {}
  class SubscribeHandler {}
  let registry;
  class StageSpot {
    configure() {
      this.context.handlers.addPacket(PacketHandler, 'stage.packet');
      this.context.handlers.addSubscribe(SubscribeHandler, 'stage.channel', 'stage.updated');
      registry = this.context.handlers;
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  await manager.create('test.mesh', StageSpot);

  assert.deepEqual(registry.snapshot(), [
    { kind: 'packet', handlerType: PacketHandler, packetName: 'stage.packet' },
    {
      kind: 'subscribe',
      handlerType: SubscribeHandler,
      channelName: 'stage.channel',
      topic: 'stage.updated'
    }
  ]);
});

test('ZLinkSpotManager reports SPOT subscription dispatch errors to the standard logger provider', async () => {
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records
  ; class StageSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    dispatchErrors: dispatchErrorReporter()
  });

  await manager.getOrCreate('test.mesh', StageSpot, 'stage-subscription');
  await dispatchMeshSubscription(manager, 'stage-subscription', {
    topic: 'unmatched',
    routingId: 'source-node',
    parts: []
  });

  await telemetry.observed();
  assert.equal(dispatchEvents.length, 1);
  assert.equal(dispatchEvents[0].surface, 'spot');
  //  message_kind 허용 값은 send/request/response/error/control 다섯 개로 닫혀 있다 —
  //  Message flow tracing 3.1. Multicast·fanout 전달도 send로 기록한다.
  assert.equal(dispatchEvents[0].messageKind, 'send');
  assert.equal(dispatchEvents[0].outcome, 'failed');
  assert.equal(dispatchEvents[0].reason, 'invalid_frame');
  assert.equal(dispatchEvents[0].action, 'drop');
  assert.equal(dispatchEvents[0].topic, 'unmatched');
  assert.equal(dispatchEvents[0].sourceRid, 'source-node');
});

test('ZLinkSpotManager serializes formal MeshNode subscription records that arrive during dispatch', async () => {
  const events = [];
  const subscriptions = [];
  const entered = createDeferred();
  const release = createDeferred();
  class StageSpot {}
  class SubscribeHandler {
    async handle(_spot, event) {
      events.push(`event:${event.marker}`);
      if (event.marker === 'first') {
        entered.resolve();
        await release.promise;
      }
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId, 1n, subscriptions),
    spotSubscriptionHandlers: [{
      spotType: StageSpot,
      handlerType: SubscribeHandler,
      channelName: 'stage.channel',
      topic: 'stage.updated'
    }]
  });

  await manager.getOrCreate('test.mesh', StageSpot, 'stage-subscription-redrain');
  assert.deepEqual(subscriptions, [{
    channelName: 'stage.channel',
    topic: 'stage.updated'
  }]);
  const firstMessage = subscriptionMessage('stage.updated', 'first');
  const secondMessage = subscriptionMessage('stage.updated', 'second');
  try {
    const first = dispatchMeshSubscription(
      manager,
      'stage-subscription-redrain',
      firstMessage
    );
    await entered.promise;
    const second = dispatchMeshSubscription(
      manager,
      'stage-subscription-redrain',
      secondMessage
    );
    release.resolve();
    await Promise.all([first, second]);

    assert.deepEqual(events, ['event:first', 'event:second']);
  } finally {
    for (const part of [...firstMessage.parts, ...secondMessage.parts]) {
      part.close();
    }
  }
});

test('SPOT subscription dispatch runs the handler and never creates a message-flow event', async () => {
  // 52-message-flow-tracing.ko.md SS3 and SS9 both fix that Logical Multicast
  // and classic fanout publish never create a message-flow event (or a
  // publish-only metric/runtime event). SPOT subscription dispatch delivers
  // a channel Publish record (spot-subscription-dispatch.ts reports it with
  // ZLinkDispatchMessageKind.Publish), so it must stay silent on the happy
  // path the same way ZLinkChannelDispatchPipeline.trace() already skips
  // Publish. This mirrors the BLK-001 precedent for classic fanout publish.
  await telemetry.observed();
  telemetry.reset();
  const flowEvents = telemetry.records
  ; const handled = [];
  class StageSpot {}
  class SubscribeHandler {
    async handle(_spot, event) {
      handled.push(event);
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    spotFactories: [StageSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    dispatchErrors: dispatchErrorReporter('normal'),
    detachedTaskRunner,
    spotSubscriptionHandlers: [{
      spotType: StageSpot,
      handlerType: SubscribeHandler,
      channelName: 'stage.channel',
      topic: 'stage.updated'
    }]
  });

  await manager.getOrCreate('test.mesh', StageSpot, 'stage-subscription-flow');
  const message = flowContext.runWithFlow(
    { flowId: '019f5b07-77ef-7587-8e19-6095ff11603b', flowOrigin: 'Timer' },
    () => subscriptionMessage('stage.updated', 'tick')
  );
  try {
    await dispatchMeshSubscription(manager, 'stage-subscription-flow', message);
    await waitFor(() => handled.length > 0);

    assert.equal(handled.length, 1);
    await telemetry.observed();
    assert.equal(flowEvents.length, 0);
  } finally {
    for (const part of message.parts) {
      part.close();
    }
  }
});

test('ZLinkSpotManager reports SPOT actor dispatch errors to the standard logger provider', async () => {
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records
  ; const badPart = zlink.Message.from('bad-frame');
  class StageSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    dispatchErrors: dispatchErrorReporter()
  });

  try {
    await manager.getOrCreate('test.mesh', StageSpot, 'stage-actor');
    await manager.dispatchMeshActor('remote', 'test.mesh',
      meshActorOwner('stage-actor', 'actor-1'),
      {
        kind: framework.ReceiveKind.ActorSend,
        parts: [badPart]
      }
    );

    await telemetry.observed();
    assert.equal(dispatchEvents.length, 1);
    assert.equal(dispatchEvents[0].surface, 'actor');
    assert.equal(dispatchEvents[0].messageKind, 'send');
    assert.equal(dispatchEvents[0].outcome, 'failed');
    assert.equal(dispatchEvents[0].reason, 'invalid_frame');
    assert.equal(dispatchEvents[0].action, 'drop');
    assert.equal(dispatchEvents[0].spotId, 'stage-actor');
    assert.equal(dispatchEvents[0].actorId, 'actor-1');
  } finally {
    badPart.close();
  }
});

test('ZLinkSpotManager replies routed actor request dispatch errors', async () => {
  await telemetry.observed();
  telemetry.reset();
  const dispatchEvents = telemetry.records;
  const replyParts = [];
  const requestParts = createActorRequestParts('MissingActorPacket', { value: 'payload' }, 1n);
  class StageSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    dispatchErrors: dispatchErrorReporter()
  });
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const permit = await queue.acquire(undefined, 'remote');
  permit.markApplicationQueued(0);
  let releaseCount = 0;
  const release = permit.releaseAfterInternalProcessing.bind(permit);
  permit.releaseAfterInternalProcessing = () => {
    const wasReleased = permit.isReleased;
    release();
    if (!wasReleased && permit.isReleased) releaseCount += 1;
  };

  try {
    await manager.getOrCreate('test.mesh', StageSpot, 'stage-routed-actor');
    await runWithApplicationJobPermit(permit, () =>
      manager.dispatchMeshActor(
        'remote',
        'test.mesh',
        meshActorOwner('stage-routed-actor', 'actor-1'),
        {
          kind: framework.ReceiveKind.ActorRequest,
          parts: requestParts,
          reply(parts) {
            assert.strictEqual(currentApplicationJobPermit(), permit);
            assert.equal(queue.snapshot().permitsInUse, 0n);
            replyParts.push(...parts.map((part) =>
              Buffer.from(typeof part.data === 'function' ? part.data() : part)
            ));
            return zlink.SubmitResult.Ok;
          }
        }
      )
    );
    assert.equal(releaseCount, 1);
    assert.equal(queue.snapshot().permitsInUse, 0n);

    assert.equal(replyParts.length, 1);
    const replyFrame = streamProtocol.decodeStreamFrame(replyParts[0]);
    assert.equal(
      streamProtocol.decodeStreamHeader(replyFrame.header).kind,
      streamProtocol.ZLinkStreamMessageKind.Error
    );
    assert.match(JSON.parse(Buffer.from(replyFrame.payload).toString()).message, /not active|not found|registered/i);
    await telemetry.observed();
    const errorEvents = dispatchEvents.filter((event) => event.outcome === 'failed');
    assert.equal(errorEvents.length, 1);
    assert.equal(errorEvents[0].surface, 'actor');
    assert.equal(errorEvents[0].reason, 'stale_target');
    assert.equal(errorEvents[0].action, 'reply_error');
  } finally {
    for (const part of requestParts) {
      part.close();
    }
  }
});

test('ZLinkSpotManager does not bind formal Mesh actor packets as remote sessions', async () => {
  const replies = [];
  const boundSessions = [];
  const parts = createActorRequestParts('ActorAsk', { value: 'ping' }, 42n, 1);
  const nativeNode = {
    routingId: zlink.RoutingId.from('node-a'),
    bindRemoteActorSession(actor, sourceNodeRid, sourceSessionRid) {
      boundSessions.push({ actor, sourceNodeRid, sourceSessionRid });
    },
    replyActorNoBind() { throw new Error('formal MeshNode dispatch must not use legacy NO_BIND reply'); }
  };
  class ProbeActor {
    constructor() {
      this.actorId = 'actor-1';
      this.context = {
        actorId: this.actorId,
        objectGeneration: 1n,
        meshName: 'test.mesh',
        spotId: 'stage-no-bind'
      };
    }
  }
  class StageSpot {}
  class ProbeRequestHandler {
    async handle(_spot, actor, _context, request) {
      assert.ok(request.value === 'ping' || request.value === 'backend');
      return { value: `${request.value}:${actor.actorId}` };
    }
  }
  class ProbeSendHandler {
    async handle(_spot, actor, _context, message) {
      assert.equal(message.value, 'backend');
      assert.equal(actor.actorId, 'actor-1');
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    nativeSpotNodeProvider: () => nativeNode,
    actorResolver: () => new ProbeActor(),
    spotActorRequestHandlers: [{
      spotType: StageSpot,
      actorType: ProbeActor,
      handlerType: ProbeRequestHandler,
      packetName: 'ActorAsk'
    }],
    spotActorSendHandlers: [{
      spotType: StageSpot,
      actorType: ProbeActor,
      handlerType: ProbeSendHandler,
      packetName: 'ActorAsk'
    }]
  });

  try {
    await manager.getOrCreate('test.mesh', StageSpot, 'stage-no-bind');
    await manager.dispatchMeshActor('remote', 'test.mesh',
      meshActorOwner('stage-no-bind', 'actor-1'),
      {
        kind: framework.ReceiveKind.ActorRequest,
        parts,
        reply(replyParts) {
          replies.push(replyParts.map((part) =>
            Buffer.from(typeof part.data === 'function' ? part.data() : part)
          ));
          return zlink.SubmitResult.Ok;
        }
      }
    );

    assert.equal(boundSessions.length, 0);
    assert.equal(replies.length, 1);
    assert.equal(replies[0].length, 1);
    const replyFrame = streamProtocol.decodeStreamFrame(replies[0][0]);
    assert.equal(
      streamProtocol.decodeStreamHeader(replyFrame.header).kind,
      streamProtocol.ZLinkStreamMessageKind.Response
    );
    assert.deepEqual(JSON.parse(Buffer.from(replyFrame.payload).toString()), { value: 'ping:actor-1' });

    const backendParts = createActorSendParts('ActorAsk', { value: 'backend' });
    try {
      await manager.dispatchMeshActor('remote', 'test.mesh',
        meshActorOwner('stage-no-bind', 'actor-1'),
        {
          kind: framework.ReceiveKind.ActorSend,
          parts: backendParts
        }
      );
    } finally {
      for (const part of backendParts) {
        part.close();
      }
    }
    assert.equal(boundSessions.length, 0);
  } finally {
    for (const part of parts) {
      part.close();
    }
  }
});

test('relocation materialization restores handler registrations for the concrete User Spot type', async () => {
  class BaseSpot {}
  class RecoverySpot extends BaseSpot {}
  class ProbeActor {}
  class ActorSendHandler {}
  class ActorRequestHandler {}
  class PacketHandler {}
  class SubscriptionHandler {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RecoverySpot],
    spotActorSendHandlers: [{
      spotType: RecoverySpot,
      actorType: ProbeActor,
      handlerType: ActorSendHandler,
      packetName: 'ActorSend'
    }],
    spotActorRequestHandlers: [{
      spotType: RecoverySpot,
      actorType: ProbeActor,
      handlerType: ActorRequestHandler,
      packetName: 'ActorRequest'
    }],
    spotPacketHandlers: [{
      spotType: RecoverySpot,
      handlerType: PacketHandler,
      packetName: 'Packet'
    }],
    spotSubscriptionHandlers: [{
      spotType: RecoverySpot,
      handlerType: SubscriptionHandler,
      channelName: 'events',
      topic: 'stage.*'
    }]
  });

  const activation = await manager.prepareRelocationSpot(
    'test.mesh',
    'user_spot',
    'RecoverySpot',
    RecoverySpot,
    'recovery-spot',
    1n,
    1n,
    []
  );

  try {
    assert.deepEqual(
      activation.handlers.snapshot().map((entry) => entry.kind),
      ['actorSend', 'actorRequest', 'packet', 'subscribe']
    );
  } finally {
    await manager.abortRelocationSpot(activation);
  }
});

for (const [mode, fail] of [
  ['synchronous', () => { throw new Error('handler boom'); }],
  ['asynchronous', async () => {
    await Promise.resolve();
    throw new Error('handler boom');
  }]
]) {
  test(`Actor request hides ${mode} application errors and records the original exception`, async () => {
    await telemetry.observed();
    telemetry.reset();
    const dispatchEvents = telemetry.records;
    const replies = [];
    const boundSessions = [];
    const parts = createActorRequestParts('ThrowAsk', { value: 'boom' }, 43n, 1);
    const nativeNode = {
      routingId: zlink.RoutingId.from('node-a'),
      bindRemoteActorSession(actor, sourceNodeRid, sourceSessionRid) {
        boundSessions.push({ actor, sourceNodeRid, sourceSessionRid });
      },
      replyActorNoBind() { throw new Error('formal MeshNode dispatch must not use legacy NO_BIND reply'); }
    };
    class ProbeActor {
      constructor() {
        this.actorId = 'actor-1';
        this.context = {
          actorId: this.actorId,
          objectGeneration: 1n,
          meshName: 'test.mesh',
          spotId: 'stage-no-bind-error'
        };
      }
    }
    class StageSpot {}
    class ThrowRequestHandler {
      handle() {
        return fail();
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner: detachedTaskRunner,
      spotFactories: [StageSpot],
      createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
      nativeSpotNodeProvider: () => nativeNode,
      actorResolver: () => new ProbeActor(),
      spotActorRequestHandlers: [{
        spotType: StageSpot,
        actorType: ProbeActor,
        handlerType: ThrowRequestHandler,
        packetName: 'ThrowAsk'
      }],
      dispatchErrors: dispatchErrorReporter()
    });

    try {
      await manager.getOrCreate('test.mesh', StageSpot, 'stage-no-bind-error');
      await manager.dispatchMeshActor('remote', 'test.mesh',
        meshActorOwner('stage-no-bind-error', 'actor-1'),
        {
          kind: framework.ReceiveKind.ActorRequest,
          parts,
          reply(replyParts) {
            replies.push(replyParts.map((part) =>
              Buffer.from(typeof part.data === 'function' ? part.data() : part)
            ));
            return zlink.SubmitResult.Ok;
          }
        }
      );

      assert.equal(boundSessions.length, 0);
      assert.equal(replies.length, 1);
      assert.equal(replies[0].length, 1);
      const replyFrame = streamProtocol.decodeStreamFrame(replies[0][0]);
      assert.equal(
        streamProtocol.decodeStreamHeader(replyFrame.header).kind,
        streamProtocol.ZLinkStreamMessageKind.Error
      );
      assert.deepEqual(JSON.parse(Buffer.from(replyFrame.payload).toString()), {
        message: 'The request failed.',
        code: 'internal_failure'
      });
      await telemetry.observed();
      const errorEvents = dispatchEvents.filter((event) => event.outcome === 'failed');
      assert.equal(errorEvents.length, 1);
      assert.equal(errorEvents[0].reason, 'handler_exception');
      assert.equal(errorEvents[0].action, 'reply_error');
      assert.equal(errorEvents[0].errorMessage, 'handler boom');
    } finally {
      for (const part of parts) {
        part.close();
      }
    }
  });
}

test('ZLinkSpotManager awaits async configure before onInitialize', async () => {
  const events = [];
  class StageSpot {
    async configure() {
      await Promise.resolve();
      events.push('configure');
    }

    async onInitialize() {
      events.push('initialize');
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  await manager.create('test.mesh', StageSpot);

  assert.deepEqual(events, ['configure', 'initialize']);
});

test('ZLinkSpotManager getOrCreate is keyed by spot type and spotId', async () => {
  class StageSpot {}
  class OtherSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot, OtherSpot]
  });

  assert.deepEqual(await manager.getOrCreate('test.mesh', StageSpot, 'stage-1'), {
    spotId: 'stage-1',
    state: framework.ZLinkSpotCreateState.Created,
    reply: undefined
  });
  assert.deepEqual(await manager.getOrCreate('test.mesh', StageSpot, 'stage-1'), {
    spotId: 'stage-1',
    state: framework.ZLinkSpotCreateState.Existing
  });
  await assert.rejects(
    () => manager.getOrCreate('test.mesh', OtherSpot, 'stage-1'),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.TypeMismatch
  );
});

test('ZLinkSpotManager list returns spot infos ordered by routing id', async () => {
  class StageSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });

  await manager.getOrCreate('test.mesh', StageSpot, 'stage-c');
  await manager.getOrCreate('test.mesh', StageSpot, 'stage-a');
  await manager.getOrCreate('test.mesh', StageSpot, 'stage-b');

  assert.deepEqual(await manager.list('test.mesh'), [
    { spotId: 'stage-a' },
    { spotId: 'stage-b' },
    { spotId: 'stage-c' }
  ]);
});

test('ZLinkSpotManager concurrent getOrCreate initializes once with the first create payload', async () => {
  const payloads = [];
  const entered = createDeferred();
  const release = createDeferred();
  class StageSpot {
    async onCreate(request) {
      payloads.push(request.decode());
      entered.resolve();
      await release.promise;
      return { accepted: true };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });

  const first = manager.getOrCreate('test.mesh', StageSpot, 'payload-room', 'first-a');
  await entered.promise;
  let secondSettled = false;
  const secondResult = manager.getOrCreate('test.mesh', StageSpot, 'payload-room', 'second').finally(() => {
    secondSettled = true;
  });
  await Promise.resolve();

  assert.equal(secondSettled, false);

  release.resolve();

  const results = await Promise.all([first, secondResult]);

  assert.equal(results.filter((result) => result.state === framework.ZLinkSpotCreateState.Created).length, 1);
  assert.equal(results.filter((result) => result.state === framework.ZLinkSpotCreateState.Existing).length, 1);
  assert.deepEqual(results.map((result) => result.spotId), ['payload-room', 'payload-room']);
  assert.deepEqual(payloads, ['first-a']);
});

test('ZLinkSpotManager caller cancellation does not cancel shared getOrCreate activation', async () => {
  class TimerHandler {
    async handle() {}
  }
  class StageSpot {}
  const controller = new AbortController();
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    spotTimerHandlers: [{
      spotType: StageSpot,
      handlerType: TimerHandler,
      name: 'heartbeat',
      periodMs: 60_000
    }]
  });

  const canceledCaller = manager.getOrCreate('test.mesh',
    StageSpot,
    'shared-cancel-room',
    controller.signal
  );
  const waitingCaller = manager.getOrCreate('test.mesh', StageSpot, 'shared-cancel-room');
  controller.abort();

  await assert.rejects(canceledCaller, /aborted/);
  const result = await waitingCaller;
  assert.equal(result.state, framework.ZLinkSpotCreateState.Existing);
  assert.deepEqual(await manager.find('test.mesh', 'shared-cancel-room'), { spotId: 'shared-cancel-room' });
  await closeUserSpot(manager, 'test.mesh', 'shared-cancel-room');
});

test('ZLinkSpotManager reserves same-turn getOrCreate before activation yields', async () => {
  let constructed = 0;
  const release = createDeferred();
  class StageSpot {
    constructor() {
      constructed++;
    }
    async onCreate() {
      await release.promise;
      return { accepted: true };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  const first = manager.getOrCreate('test.mesh', StageSpot, 'same-turn-room');
  const second = manager.getOrCreate('test.mesh', StageSpot, 'same-turn-room');
  release.resolve();

  const results = await Promise.all([first, second]);
  assert.equal(constructed, 1);
  assert.equal(results.filter((result) => result.state === framework.ZLinkSpotCreateState.Created).length, 1);
  assert.equal(results.filter((result) => result.state === framework.ZLinkSpotCreateState.Existing).length, 1);
});

test('ZLinkSpotManager concurrent getOrCreate returns rejected to waiters with independent replies', async () => {
  const payloads = [];
  const entered = createDeferred();
  const release = createDeferred();
  class RejectingConcurrentSpot {
    async onCreate(request) {
      payloads.push(request.decode());
      entered.resolve();
      await release.promise;
      return { accepted: false, reply: 'reject:first' };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RejectingConcurrentSpot]
  });

  const first = manager.getOrCreate('test.mesh', RejectingConcurrentSpot, 'reject-room', 'first');
  await entered.promise;
  const second = manager.getOrCreate('test.mesh', RejectingConcurrentSpot, 'reject-room', 'second');
  release.resolve();

  const [firstResult, secondResult] = await Promise.all([first, second]);

  assert.equal(firstResult.state, framework.ZLinkSpotCreateState.Rejected);
  assert.equal(secondResult.state, framework.ZLinkSpotCreateState.Rejected);
  assert.equal(firstResult.reply, 'reject:first');
  assert.equal(secondResult.reply, 'reject:first');
  assert.deepEqual(payloads, ['first']);
  assert.equal(await manager.find('test.mesh', 'reject-room'), null);
});

test('ZLinkSpotManager create reject returns rejected state reply and does not register spot', async () => {
  class RejectingSpot {
    async onCreate(request) {
      return { accepted: false, reply: `reject:${request.decode()}` };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RejectingSpot]
  });
  const rejected = await manager.create('test.mesh', RejectingSpot, 'closed');

  assert.equal(rejected.state, framework.ZLinkSpotCreateState.Rejected);
  assert.equal(rejected.reply, 'reject:closed');
  assert.equal(await manager.find('test.mesh', rejected.spotId), null);
  assert.deepEqual(await manager.list('test.mesh'), []);
});

test('ZLinkSpotManager rejection disposes native Spot and releases its location exactly once', async () => {
  let nativeDisposes = 0;
  let locationReleases = 0;
  let executionReleases = 0;
  const nativeSpot = {
    routingId: 'rejected-cleanup-room',
    lifecycleGeneration: 1n,
    setDispatchHandler() {},
    setSubscription() {},
    subscribe() {
      return false;
    },
    recvActorLifecycle() {
      return null;
    },
    drainReply() {
      return 0;
    },
    drainChannelReply() {
      return 0;
    },
    recvRoute() {
      return false;
    },
    onSendReady() {},
    async dispose() {
      nativeDisposes++;
    }
  };
  const locationLifecycle = {
    forgetExecution(owner) {
      assert.ok(owner instanceof RejectingSpot);
      executionReleases++;
    },
    async claimSpot() {
      return framework.ZLinkLocationWriteStatus.Stored;
    },
    async releaseSpot() {
      locationReleases++;
    }
  };
  class RejectingSpot {
    async onCreate() {
      return { accepted: false };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RejectingSpot],
    nodeRid: 'node-a',
    nodeGenerationProvider: () => 1n,
    locationMeshName: 'play',
    locationLifecycle,
    createNativeSpot: () => nativeSpot
  });
  const result = await manager.getOrCreate('test.mesh', RejectingSpot, 'rejected-cleanup-room');

  assert.equal(result.state, framework.ZLinkSpotCreateState.Rejected);
  assert.equal(nativeDisposes, 1);
  assert.equal(locationReleases, 1);
  assert.equal(await manager.close('test.mesh', 'rejected-cleanup-room'), false);
  assert.equal(nativeDisposes, 1);
  assert.equal(locationReleases, 1);
  assert.equal(executionReleases, 1);
});

test('ZLinkSpotManager getOrCreate can retry same spotId after create rejection', async () => {
  let accepted = false;
  const payloads = [];
  class RetryCreateSpot {
    async onCreate(request) {
      payloads.push(request.decode());
      return accepted
        ? { accepted: true }
        : { accepted: false, reply: 'try-again' };
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RetryCreateSpot]
  });
  const rejected = await manager.getOrCreate('test.mesh', RetryCreateSpot, 'retry-room', 'first');
  assert.equal(rejected.state, framework.ZLinkSpotCreateState.Rejected);
  assert.equal(rejected.reply, 'try-again');
  assert.equal(await manager.find('test.mesh', 'retry-room'), null);
  assert.deepEqual(await manager.list('test.mesh'), []);

  accepted = true;
  const created = await manager.getOrCreate('test.mesh', RetryCreateSpot, 'retry-room', 'second');
  assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
  assert.deepEqual(await manager.find('test.mesh', 'retry-room'), { spotId: 'retry-room' });
  assert.deepEqual(payloads, ['first', 'second']);
});

test('ZLinkSpotManager getOrCreate can retry same spotId after create lifecycle failure', async () => {
  let createThrows = true;
  let initializeThrows = true;
  const events = [];
  class FailingCreateSpot {
    async onCreate() {
      events.push('create:onCreate');
      if (createThrows) {
        createThrows = false;
        throw new Error('create failed');
      }
      return { accepted: true };
    }
  }
  class FailingInitializeSpot {
    async onCreate() {
      events.push('initialize:onCreate');
      return { accepted: true };
    }
    async onInitialize() {
      events.push('initialize:onInitialize');
      if (initializeThrows) {
        initializeThrows = false;
        throw new Error('initialize failed');
      }
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [FailingCreateSpot, FailingInitializeSpot]
  });

  await assert.rejects(
    () => manager.getOrCreate('test.mesh', FailingCreateSpot, 'create-failure-room'),
    /create failed/
  );
  assert.equal(await manager.find('test.mesh', 'create-failure-room'), null);
  const createRetry = await manager.getOrCreate('test.mesh', FailingCreateSpot, 'create-failure-room');
  assert.equal(createRetry.state, framework.ZLinkSpotCreateState.Created);

  await assert.rejects(
    () => manager.getOrCreate('test.mesh', FailingInitializeSpot, 'initialize-failure-room'),
    /initialize failed/
  );
  assert.equal(await manager.find('test.mesh', 'initialize-failure-room'), null);
  const initializeRetry = await manager.getOrCreate('test.mesh', FailingInitializeSpot, 'initialize-failure-room');
  assert.equal(initializeRetry.state, framework.ZLinkSpotCreateState.Created);

  assert.deepEqual(events, [
    'create:onCreate',
    'create:onCreate',
    'initialize:onCreate',
    'initialize:onInitialize',
    'initialize:onCreate',
    'initialize:onInitialize'
  ]);
});

test('ZLinkSpotManager rejects unregistered spot factories', async () => {
  class StageSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: []
  });

  await assert.rejects(
    () => manager.create('test.mesh', StageSpot),
    framework.ZLinkConfigurationException
  );
});

test('spot manager local actor join commits and runs target lifecycle before one-way source leave', async () => {
  const events = [];
  let finishLeave;
  let leaveEntered;
  const leaveEntry = new Promise(( resolve ) => { leaveEntered = resolve; });
  class StageSpot {
    async onActorJoin(actorId, request) {
      events.push(`join:${actorId}:${request.decode()}`);
      return { accepted: true, reply: 'joined' };
    }
    async onJoinedActor(actor) {
      events.push(`joined:${actor.actorId}`);
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    entrySpotCallbacks: {
      onLeaveActor(actor) {
        events.push(`entry-left:${actor.actorId}`);
        leaveEntered();
        return new Promise((resolve) => {
          finishLeave = resolve;
        });
      }
    }
  });
  await manager.getOrCreate('test.mesh', StageSpot, 'stage-1');
  const actor = {
    actorId: 'alice',
    context: {
      actorId: 'alice',
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'alice', generation: 1n },
          actorType: 'player',
          membershipEpoch: 1n
        };
      }
    }
  };
  const request = zlink.Message.from(JSON.stringify('hello'));
  const pending = manager.admitActorJoin('stage-1', actor, request, () => {
    events.push('commit');
  });
  await leaveEntry;
  assert.deepEqual(events, ['join:alice:hello', 'commit', 'joined:alice', 'entry-left:alice']);
  finishLeave();
  const result = await pending;

  assert.equal(result.accepted, true);
  assert.equal(JSON.parse(result.reply.getString()), 'joined');
  assert.deepEqual(events, [
    'join:alice:hello',
    'commit',
    'joined:alice',
    'entry-left:alice'
  ]);
  request.close();
  result.reply.close();
});

test('formal Entry Spot LEFT control invokes the Entry Spot lifecycle callback', async () => {
  const events = [];
  const actor = { actorId: 'alice' };
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    entryNodeRid: 'entry-a',
    actorResolver(actorId) {
      return actorId === actor.actorId ? actor : undefined;
    },
    entrySpotCallbacks: {
      async onLeaveActor(leftActor) {
        events.push(`entry-left:${leftActor.actorId}`);
      }
    }
  });

  await manager.dispatchMeshSpotControl('test.mesh',
    { spotId: 'entry-a' },
    {
      kindData: {
        kind: 'actorControl',
        lifecycleKind: framework.ActorLifecycleKind.Left,
        previousActor: { actorId: actor.actorId },
        currentActor: null,
        previousSpotId: 'entry-a'
      }
    }
  );

  assert.deepEqual(events, ['entry-left:alice']);
});

test('source leave gate error is reported after target commit without blocking accepted Join', async () => {
  const events = [];
  const errors = [];
  let reportCompleted;
  const reportCompletion = new Promise(( resolve ) => { reportCompleted = resolve; });
  class RoomSpot {
    constructor(context) {
      this.context = context;
    }
    async onActorJoin(actorId) {
      events.push(`admit:${this.context.spotId}:${actorId}`);
      return { accepted: true };
    }
    async onLeaveActor(actor) {
      // entrySpotCallbacks routes the raw ZLinkActor straight into
      // executeOnSpot below, bypassing the admission coordinator's
      // createActorMembership() wrapping (spot-actor-membership.ts:74),
      // so this callback still observes the flat actor shape.
      events.push(`leave:${this.context.spotId}:${actor.actorId}`);
    }
    async onJoinedActor(actor) {
      events.push(`joined:${this.context.spotId}:${actor.actorId}`);
    }
  }
  let manager;
  manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    dispatchErrors: { report(event) { errors.push(event.error); reportCompleted(); } },
    entrySpotCallbacks: {
      onLeaveActor(actor) {
        return manager.executeOnSpot(RoomSpot, actor.sourceSpotId, (source) =>
          source.onLeaveActor(actor));
      }
    }
  });
  await manager.getOrCreate('test.mesh', RoomSpot, 'room-a');
  await manager.getOrCreate('test.mesh', RoomSpot, 'room-b');
  const actor = {
    actorId: 'alice',
    sourceSpotId: 'room-a',
    context: {
      actorId: 'alice',
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'alice', generation: 1n },
          actorType: 'player',
          membershipEpoch: 1n
        };
      }
    }
  };
  const request = zlink.Message.from('move');

  const move = manager.executeOnSpot(RoomSpot, 'room-a', () =>
    manager.admitActorJoin('room-b', actor, request, () => {
      events.push('commit:room-b:alice');
    }));
  const result = await move;
  await reportCompletion;
  assert.equal(result.accepted, true);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
  assert.deepEqual(events, ['admit:room-b:alice', 'commit:room-b:alice', 'joined:room-b:alice']);
  request.close();
});

test('spot manager reports a failed joined callback and keeps the committed Join accepted', async () => {
  const events = [];
  let committed = false;
  const caller = new AbortController();
  class StageSpot {
    async onActorJoin() {
      events.push('admission');
      return { accepted: true };
    }
    async onJoinedActor() {
      events.push('joined');
      // The caller gives up after the commit; the source still learns that the Actor left.
      caller.abort();
      throw new Error('joined failed');
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    closeErrorSink: {
      reportRuntimeTaskException(taskName, error) {
        events.push(`${taskName}: ${error.message}`);
      }
    },
    entrySpotCallbacks: {
      async onLeaveActor(_actor, signal) {
        events.push(signal?.aborted ? 'entry-left: aborted' : 'entry-left');
      }
    }
  });
  await manager.getOrCreate('test.mesh', StageSpot, 'stage-rollback');
  const request = zlink.Message.from('join');
  const actor = {
    actorId: 'alice',
    context: {
      actorId: 'alice',
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: zlink.RoutingId.from('node-a'), actorId: 'alice', generation: 1n },
          actorType: 'player',
          membershipEpoch: 1n
        };
      }
    }
  };
  const response = await manager.admitActorJoin('stage-rollback', actor, request, () => {
    committed = true;
    events.push('commit');
    return () => {
      committed = false;
      events.push('rollback');
    };
  }, caller.signal);

  assert.equal(response.accepted, true);
  assert.equal(committed, true);
  assert.deepEqual(events, [
    'admission',
    'commit',
    'joined',
    'OnJoinedActor alice: joined failed',
    'entry-left'
  ]);
  await closeUserSpot(manager, 'test.mesh', 'stage-rollback');
  request.close();
});

test('routed actor transfer reuses admission for duplicate requests', async () => {
  const events = [];
  const replies = [];
  let admissionGate;
  const target = {
    async onActorJoin(actorId, request) {
      events.push(`admission:${actorId}:${request.decode()}`);
      await admissionGate;
      return { accepted: true, reply: 'admitted' };
    }
  };
  const admission = new ZLinkSpotRoutedActorAdmission({
    serial: new framework.ZLinkSpotSerialTurnExecutor(),
    resolveActor: () => undefined,
    getTarget: () => target,
    defaultAccept: false
  });
  const makeReceived = (payload) => {
    const part = zlink.Message.from(Buffer.from(JSON.stringify(payload)));
    return {
      part,
      received: {
        requestSeq: 1n,
        parts: [part],
        routingId: null,
        spotId: 'room-1',
        reply() {
          return {
            message(message) {
              replies.push(JSON.parse(Buffer.from(message).toString()));
              return this;
            },
            submit() {}
          };
        }
      }
    };
  };
  const common = {
    packetName: '__zlink.actor.join_spot.request',
    actorId: 'alice',
    actorType: 'player',
    actorNodeRid: 'source-node',
    actorGeneration: '1',
    expectedMembershipEpoch: '1',
    request: Buffer.from(JSON.stringify('join')).toString('base64'),
    transferId: 'transfer-1'
  };
  const prepared = makeReceived({ ...common, phase: 'admission' });
  assert.equal(await admission.admit(prepared.received), true);
  prepared.part.close();
  assert.deepEqual(events, ['admission:alice:join']);
  assert.equal(replies[0].accepted, true);
  assert.equal(Buffer.from(replies[0].reply, 'base64').toString(), JSON.stringify('admitted'));

  const duplicateAdmission = makeReceived({ ...common, phase: 'admission' });
  assert.equal(await admission.admit(duplicateAdmission.received), true);
  duplicateAdmission.part.close();
  assert.deepEqual(events, ['admission:alice:join']);
  assert.equal(replies[1].accepted, true);

  let releaseAdmission;
  admissionGate = new Promise((resolve) => { releaseAdmission = resolve; });
  const concurrentAdmissionA = makeReceived({ ...common, transferId: 'transfer-concurrent', phase: 'admission' });
  const concurrentAdmissionB = makeReceived({ ...common, transferId: 'transfer-concurrent', phase: 'admission' });
  const admissionCountBefore = events.filter((event) => event.startsWith('admission:')).length;
  const admissionA = admission.admit(concurrentAdmissionA.received);
  await new Promise((resolve) => setImmediate(resolve));
  const admissionB = admission.admit(concurrentAdmissionB.received);
  releaseAdmission();
  await Promise.all([admissionA, admissionB]);
  concurrentAdmissionA.part.close();
  concurrentAdmissionB.part.close();
  assert.equal(events.filter((event) => event.startsWith('admission:')).length, admissionCountBefore + 1);


});

test('spot manager rejects one-phase native remote join without materializing a target actor', async () => {
  let materialized = false;
  const replies = [];
  const nativeJoinMessage = zlink.Message.from(JSON.stringify({
    packetName: '__zlink.actor.join_spot.request',
    actorType: 'PlayerActor',
    actorNodeRid: 'play-b',
    actorGeneration: '4',
    request: Buffer.from('join-room').toString('base64')
  }));
  class RoomSpot {
    async onActorJoin() {
      return { accepted: true };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    actorTransferRuntime: {
      async materializeRoutedActor() {
        materialized = true;
        throw new Error('one-phase join must not materialize an actor');
      }
    }
  });

  await manager.getOrCreate('test.mesh', RoomSpot, 'room-1');
  await manager.dispatchMeshActorJoin('test.mesh',
    {
      ownerKind: framework.ReadyOwnerKind.Spot,
      spotId: zlink.RoutingId.from('room-1'),
      actor: null
    },
    {
      kind: framework.ReceiveKind.SpotControl,
      kindData: {
        kind: 'actorControl',
        currentActor: {
          nodeRid: zlink.RoutingId.from('play-a'),
          actorId: 'player-2',
          generation: 5n
        }
      },
      parts: [nativeJoinMessage],
      replyActorJoin(code) {
        replies.push(code);
        return zlink.SubmitResult.Ok;
      }
    }
  );

  assert.equal(materialized, false);
  assert.equal(replies[0], 1);
  await closeUserSpot(manager, 'test.mesh', 'room-1');
  nativeJoinMessage.close();
});

test('Mesh actor join skips the target callback after the source operation is terminal', async () => {
  let callbackCalls = 0;
  let replyCalls = 0;
  const actor = { context: { actorId: 'player-1' } };
  class RoomSpot {
    async onActorJoin() {
      callbackCalls += 1;
      return { accepted: true };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    actorResolver: () => actor
  });
  await manager.getOrCreate('test.mesh', RoomSpot, 'room-1');
  const request = zlink.Message.from('join');
  try {
    await manager.dispatchMeshActorJoin('test.mesh', {
      ownerKind: framework.ReadyOwnerKind.Spot,
      spotId: zlink.RoutingId.from('room-1'),
      actor: null
    }, {
      kind: framework.ReceiveKind.SpotControl,
      kindData: {
        kind: 'actorControl',
        currentActor: {
          nodeRid: zlink.RoutingId.from('node-a'),
          actorId: actor.context.actorId,
          generation: 1n
        }
      },
      parts: [request],
      isPending: () => false,
      replyActorJoin() {
        replyCalls += 1;
        return zlink.SubmitResult.Ok;
      }
    });
  } finally {
    request.close();
    await closeUserSpot(manager, 'test.mesh', 'room-1');
  }
  assert.equal(callbackCalls, 0);
  assert.equal(replyCalls, 0);
});

test('Mesh actor join drops a callback result when the source ends before target commit', async () => {
  let pending = true;
  let callbackCalls = 0;
  let replyCalls = 0;
  const actor = { context: { actorId: 'player-1' } };
  class RoomSpot {
    async onActorJoin() {
      callbackCalls += 1;
      pending = false;
      return { accepted: true };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    actorResolver: () => actor
  });
  await manager.getOrCreate('test.mesh', RoomSpot, 'room-1');
  const request = zlink.Message.from('join');
  try {
    await manager.dispatchMeshActorJoin('test.mesh', {
      ownerKind: framework.ReadyOwnerKind.Spot,
      spotId: zlink.RoutingId.from('room-1'),
      actor: null
    }, {
      kind: framework.ReceiveKind.SpotControl,
      kindData: {
        kind: 'actorControl',
        currentActor: {
          nodeRid: zlink.RoutingId.from('node-a'),
          actorId: actor.context.actorId,
          generation: 1n
        }
      },
      parts: [request],
      isPending: () => pending,
      deadlineUnixMs: BigInt(Date.now() + 1_000),
      replyActorJoin() {
        replyCalls += 1;
        return zlink.SubmitResult.Ok;
      }
    });
  } finally {
    request.close();
    await closeUserSpot(manager, 'test.mesh', 'room-1');
  }
  assert.equal(callbackCalls, 1);
  assert.equal(replyCalls, 0);
});

test('Mesh actor return to Entry Spot commits before the lifecycle callback', async () => {
  const entryNodeRid = zlink.RoutingId.from('entry-node');
  const actor = { actorId: 'player-1' };
  const replies = [];
  const events = [];
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    entryNodeRidProvider: () => entryNodeRid,
    actorResolver(actorId) {
      return actorId === actor.actorId ? actor : undefined;
    },
    async dispatchEntryActorJoin(meshName, joinedActor) {
      events.push('lifecycle');
      events.push([meshName, joinedActor]);
    }
  });

  await manager.dispatchMeshActorJoin('test.mesh', {
    spotId: entryNodeRid,
    actor: null
  }, {
    kind: framework.ReceiveKind.SpotControl,
    kindData: {
      kind: 'actorControl',
      currentActor: {
        nodeRid: entryNodeRid,
        actorId: actor.actorId,
        generation: 1n
      },
      currentMembershipEpoch: 2n
    },
    parts: [],
    replyActorJoin(code) {
      events.push('reply');
      replies.push(code);
      return zlink.SubmitResult.Ok;
    }
  });

  assert.deepEqual(replies, [0]);
  assert.deepEqual(events, ['reply', 'lifecycle', ['test.mesh', actor]]);
});

test('Mesh actor return to Entry Spot commits admission before a gated lifecycle callback', async () => {
  const entryNodeRid = zlink.RoutingId.from('entry-node');
  const actor = { actorId: 'player-1' };
  const replies = [];
  let releaseLifecycle;
  const lifecycleGate = new Promise((resolve) => {
    releaseLifecycle = resolve;
  });
  let lifecycleStarted = false;
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    entryNodeRidProvider: () => entryNodeRid,
    actorResolver(actorId) {
      return actorId === actor.actorId ? actor : undefined;
    },
    async dispatchEntryActorJoin() {
      lifecycleStarted = true;
      await lifecycleGate;
    }
  });

  const pending = manager.dispatchMeshActorJoin('test.mesh', {
    spotId: entryNodeRid,
    actor: null
  }, {
    kind: framework.ReceiveKind.SpotControl,
    kindData: {
      kind: 'actorControl',
      currentActor: {
        nodeRid: entryNodeRid,
        actorId: actor.actorId,
        generation: 1n
      },
      currentMembershipEpoch: 2n
    },
    parts: [],
    replyActorJoin(code) {
      replies.push(code);
      return zlink.SubmitResult.Ok;
    }
  });

  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(lifecycleStarted, true);
    assert.deepEqual(replies, [0]);
  } finally {
    releaseLifecycle();
    await pending;
  }
});

test('Mesh actor return to Entry Spot resolves a moving actor through the lifecycle resolver', async () => {
  const entryNodeRid = zlink.RoutingId.from('entry-node');
  const actor = { actorId: 'player-1' };
  const replies = [];
  const events = [];
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    entryNodeRidProvider: () => entryNodeRid,
    actorResolver: () => undefined,
    actorLifecycleResolver(actorId) {
      return actorId === actor.actorId ? actor : undefined;
    },
    async dispatchEntryActorJoin(meshName, joinedActor) {
      events.push([meshName, joinedActor]);
    }
  });

  await manager.dispatchMeshActorJoin('test.mesh', {
    spotId: entryNodeRid,
    actor: null
  }, {
    kind: framework.ReceiveKind.SpotControl,
    kindData: {
      kind: 'actorControl',
      currentActor: {
        nodeRid: entryNodeRid,
        actorId: actor.actorId,
        generation: 1n
      },
      currentMembershipEpoch: 3n
    },
    parts: [],
    replyActorJoin(code) {
      replies.push(code);
      return zlink.SubmitResult.Ok;
    }
  });

  assert.deepEqual(replies, [0]);
  assert.deepEqual(events, [['test.mesh', actor]]);
});

test('formal remote Actor transfer admits without reading or materializing state', async () => {
  const events = [];
  const actor = { context: { actorId: 'player-1' } };
  const commonTransfer = {
    packetName: '__zlink.actor.join_spot.request',
    actorId: 'player-1',
    actorType: 'PlayerActor',
    actorNodeRid: 'source-node',
    actorGeneration: '1',
    routerChannelId: 'test.mesh',
    transferId: 'formal-user-transfer',
    request: Buffer.from('join-room').toString('base64'),
    handoffBacklog: []
  };
  const admissionMessage = zlink.Message.from(JSON.stringify({
    ...commonTransfer,
    phase: 'admission'
  }));
  class RoomSpot {
    async onActorJoin() {
      events.push('admission');
      return { accepted: true };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    actorTransferRuntime: {
      async readPreparedTransferState(reference, checksum) {
        events.push(['read', reference, checksum]);
        return Buffer.from('player-state');
      },
      async materializeRoutedActor(_actorId, _actorType, _adapterKey, transferState) {
        events.push(['materialize', transferState.getString('utf8')]);
        return { actor, actorRef: { actorId: actor.context.actorId, nodeRid: 'target-node', generation: 2n } };
      },
      async commitRoutedActorAuthority() {},
      async rollbackRoutedActor() {}
    }
  });

  await manager.getOrCreate('test.mesh', RoomSpot, 'room-1');
  try {
    await manager.dispatchMeshActorJoin('test.mesh', {
      spotId: zlink.RoutingId.from('room-1'),
      actor: null
    }, {
      kind: framework.ReceiveKind.SpotControl,
      kindData: {
        kind: 'actorControl',
        currentActor: {
          nodeRid: zlink.RoutingId.from('source-node'),
          actorId: actor.context.actorId,
          generation: 1n
        },
        currentSpotGeneration: 1n
      },
      parts: [admissionMessage],
      replyActorJoin() {
        return zlink.SubmitResult.Ok;
      }
    });

    assert.deepEqual(events, ['admission']);
  } finally {
    admissionMessage.close();
  }
});

test('formal Actor Join admission stages the deferred result before replying', async () => {
  const actorId = 'player-1';
  const events = [];
  class RoomSpot {
    async onActorJoin(id, request) {
      assert.equal(id, actorId);
      assert.equal(request.decode(), 'join-room');
      events.push('admission-callback-completed');
      return { accepted: true };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    actorTransferRuntime: {
      prepareDeferredJoinAccepted(id, operationId, actorRef, reply) {
        assert.equal(id, actorId);
        assert.deepEqual(operationId, { high: 7n, low: 9n });
        assert.equal(actorRef.actorId, actorId);
        assert.equal(reply.length, 0);
        events.push('deferred-completion-staged');
        return { operation: 'public-join' };
      }
    }
  });
  const spotId = zlink.RoutingId.from('room-1');
  const sourceNodeRid = zlink.RoutingId.from('source-node');
  await manager.getOrCreate('test.mesh', RoomSpot, spotId);
  const message = zlink.Message.from(JSON.stringify({
    packetName: '__zlink.actor.join_spot.request',
    actorId,
    actorType: 'PlayerActor',
    actorNodeRid: String(sourceNodeRid),
    actorGeneration: '1',
    routerChannelId: 'test.mesh',
    transferId: 'completed-source-transfer',
    request: Buffer.from(JSON.stringify('join-room')).toString('base64'),
    phase: 'admission',
    completionOperationHigh: '7',
    completionOperationLow: '9'
  }));
  try {
    await manager.dispatchMeshActorJoin('test.mesh', { spotId, actor: null }, {
      kind: framework.ReceiveKind.SpotControl,
      kindData: {
        kind: 'actorControl',
        currentActor: { nodeRid: sourceNodeRid, actorId, generation: 1n },
        currentSpotGeneration: 1n
      },
      parts: [message],
      replyActorJoin(code) {
        assert.equal(code, 0);
        events.push('admission-replied');
        return zlink.SubmitResult.Ok;
      }
    });
    assert.deepEqual(events, [
      'admission-callback-completed',
      'deferred-completion-staged',
      'admission-replied'
    ]);
  } finally {
    message.close();
    await closeUserSpot(manager, 'test.mesh', spotId);
  }
});

test('formal remote Actor admission retries are idempotent', async () => {
  const events = [];
  const actor = { context: { actorId: 'player-1' } };
  const commonTransfer = {
    packetName: '__zlink.actor.join_spot.request',
    actorId: 'player-1',
    actorType: 'PlayerActor',
    actorNodeRid: 'source-node',
    actorGeneration: '1',
    routerChannelId: 'test.mesh',
    transferId: 'formal-idempotent-transfer',
    request: Buffer.from('join-room').toString('base64'),
    handoffBacklog: []
  };
  const makeRecord = (message) => ({
    kind: framework.ReceiveKind.SpotControl,
    kindData: {
      kind: 'actorControl',
      currentActor: {
        nodeRid: zlink.RoutingId.from('source-node'),
        actorId: actor.context.actorId,
        generation: 1n
      },
      currentSpotGeneration: 1n
    },
    parts: [message],
    replyActorJoin() {
      return zlink.SubmitResult.Ok;
    }
  });
  const admission = zlink.Message.from(JSON.stringify({ ...commonTransfer, phase: 'admission' }));
  const duplicateAdmission = zlink.Message.from(JSON.stringify({ ...commonTransfer, phase: 'admission' }));
  class RoomSpot {
    async onActorJoin() {
      events.push('admission');
      return { accepted: true, reply: 'accepted' };
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    createNativeSpot: (_meshName, spotId) => formalNativeSpot(spotId),
    actorTransferRuntime: {
      async materializeRoutedActor(_actorId, _actorType, _adapterKey, transferState) {
        events.push(`materialize:${transferState.getString('utf8')}`);
        return { actor, actorRef: { actorId: actor.context.actorId, nodeRid: 'target-node', generation: 2n } };
      },
      async commitRoutedActorAuthority() {},
      async rollbackRoutedActor() {}
    }
  });

  await manager.getOrCreate('test.mesh', RoomSpot, 'room-1');
  try {
    await manager.dispatchMeshActorJoin('test.mesh', { spotId: zlink.RoutingId.from('room-1'), actor: null }, makeRecord(admission));
    await manager.dispatchMeshActorJoin('test.mesh', { spotId: zlink.RoutingId.from('room-1'), actor: null }, makeRecord(duplicateAdmission));
    assert.deepEqual(events, ['admission']);
  } finally {
    admission.close();
    duplicateAdmission.close();
  }
});

test('spot outbound requestToChannel completion runs on the spot serial executor', async () => {
  const events = [];
  class StageSpot {}
  const channelClient = {
    requestToChannel(channelName, request) {
      return {
        packetName() { return this; },
        timeout() { return this; },
        submit() {
          events.push(`request:${channelName}:${request}`);
          return Object.assign(Promise.resolve('reply'), { admitted: Promise.resolve() });
        }
      };
    },
    sendToChannel() {
      throw new Error('not used');
    },
    request() {
      throw new Error('not used');
    },
    send() {
      throw new Error('not used');
    }
  };
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    channelClient
  });
  const created = await manager.create('test.mesh', StageSpot);
  let outbound;
  await manager.executeOnSpot(StageSpot, created.spotId, (spot) => {
    outbound = spot.context.outbound;
  });

  const first = manager.executeOnSpot(StageSpot, created.spotId, async () => {
    events.push('spot:start');
    await new Promise((resolve) => setTimeout(resolve, 5));
    events.push('spot:end');
  });
  const reply = await outbound.requestToChannel('api', 'ping').submit();
  await first;

  assert.equal(reply, 'reply');
  assert.deepEqual(events, ['spot:start', 'spot:end', 'request:api:ping']);
});

test('spot outbound routed send and request use SpotRef targets inside serial executor', async () => {
  const events = [];
  class StageSpot {}
  const targetSpotRef = {
    meshName: 'play.route',
    nodeRid: 'node-b',
    spotId: 'stage-b',
    spotKind: framework.ZLinkSpotKind.User,
    spotGeneration: 9n
  };
  const targetSpot = framework.createSpotHandle(
    targetSpotRef.spotId,
    async () => targetSpotRef
  );
  let resolveSendTarget;
  const sendTargetResolution = new Promise(( resolve ) => { resolveSendTarget = resolve; });
  const sendTargetSpot = framework.createSpotHandle(targetSpotRef.spotId, async () => {
    const resolved = await sendTargetResolution;
    assert.deepEqual(resolved, targetSpotRef);
    return resolved;
  });
  const routedTransport = {
    async sendToSpot(address, message, options) {
      events.push(
        `send:${address.targetNodeRid}:${address.spotId}:${address.spotKind}:` +
        `${address.targetSpotGeneration}:${options.packetName}:${message}`
      );
      return { status: ZLinkSubmitStatus.Submitted };
    },
    requestToSpot(address, request, options) { return prepareZLinkRequestReply((async () => {
      events.push(
        `request:${address.routerChannelId}:${address.targetNodeRid}:${address.spotId}:${address.spotKind}:` +
        `${address.targetSpotGeneration}:${options.timeoutMs}:${request}`
      );
      resolveSendTarget(targetSpotRef);
      return 'routed-reply';
    })(), identityRequestReply); }
  };
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot],
    routedTransport
  });
  const created = await manager.create('test.mesh', StageSpot);
  let outbound;
  await manager.executeOnSpot(StageSpot, created.spotId, (spot) => {
    outbound = spot.context.outbound;
  });

  let releaseFirst;
  let firstStarted;
  const firstGate = new Promise((resolve) => { releaseFirst = resolve; });
  const firstStart = new Promise((resolve) => { firstStarted = resolve; });
  const first = manager.executeOnSpot(StageSpot, created.spotId, async () => {
    events.push('spot:start');
    firstStarted();
    await firstGate;
    events.push('spot:end');
  });
  await firstStart;
  class Notice extends String {}
  class Ping extends String {}
  const send = outbound.sendToSpot(sendTargetSpot, new Notice('notice')).submit();
  const request = outbound.requestToSpot(targetSpot, new Ping('ping')).timeout(250).submit();
  releaseFirst();
  const reply = await request;
  await send;
  await first;

  assert.equal(reply, 'routed-reply');
  assert.deepEqual(events, [
    'spot:start',
    'spot:end',
    `request:play.route:node-b:stage-b:${framework.ZLinkSpotKind.User}:9:250:ping`,
    `send:node-b:stage-b:${framework.ZLinkSpotKind.User}:9:Notice:notice`
  ]);
});

test('spot outbound one-way admission does not hold the serial executor during transport wait', async () => {
  const events = [];
  let releaseSend;
  let sendStarted;
  const sendGate = new Promise((resolve) => { releaseSend = resolve; });
  const sendReady = new Promise((resolve) => { sendStarted = resolve; });
  const targetSpot = framework.createSpotHandle('stage-b', async () => ({
    meshName: 'play.route',
    nodeRid: 'node-b',
    spotId: 'stage-b',
    spotKind: framework.ZLinkSpotKind.User,
    spotGeneration: 9n
  }));
  const routedTransport = {
    async sendToSpot() {
      events.push('send:start');
      sendStarted();
      await sendGate;
      events.push('send:end');
      return { status: ZLinkSubmitStatus.Submitted };
    },
    requestToSpot() { return prepareZLinkRequestReply((async () => {
      events.push('request');
      return 'reply';
    })(), identityRequestReply); }
  };
  const outbound = new framework.DefaultZLinkSpotOutbound({
    serial: new framework.ZLinkSpotSerialTurnExecutor(),
    routedTransport
  });

  class Notice {}
  class Ping {}
  const send = outbound.sendToSpot(targetSpot, new Notice()).submit();
  await sendReady;
  const request = outbound.requestToSpot(targetSpot, new Ping()).submit();
  const requestResult = await Promise.race([
    request,
    new Promise((resolve) => setTimeout(() => resolve('serial-blocked'), 50))
  ]);
  assert.equal(requestResult, 'reply');
  releaseSend();
  await send;
  assert.deepEqual(events, ['send:start', 'request', 'send:end']);
});

test('spot outbound routed calls require runtime transport', async () => {
  class StageSpot {}
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  const created = await manager.create('test.mesh', StageSpot);
  let outbound;
  await manager.executeOnSpot(StageSpot, created.spotId, (spot) => {
    outbound = spot.context.outbound;
  });

  assert.throws(
    () => outbound.sendToSpot({
      meshName: 'play.route',
      nodeRid: 'node-b',
      spotId: 'stage-b'
    }, 'notice'),
    framework.ZLinkConfigurationException
  );
});

test('SpotId outbound keeps Missing Instance placement intent behind the public call builder', async () => {
  const calls = [];
  const addressTransport = {
    async sendToSpotAddress(spotId, message, options) {
      calls.push({ kind: 'send', spotId, message, options });
      return { status: ZLinkSubmitStatus.Submitted };
    },
    async requestToSpotAddress(spotId, request, options) {
      calls.push({ kind: 'request', spotId, request, options });
      return 'ready-reply';
    }
  };
  const outbound = new framework.DefaultZLinkSpotOutbound({
    serial: new framework.ZLinkSpotSerialTurnExecutor(),
    meshName: 'source.mesh',
    addressTransport
  });

  await outbound.sendToSpot('instance-42', { value: 1 })
    .metadata('trace', 'abc')
    .instanceSpot('chat-room')
    .inMesh('target.mesh')
    .submit();
  const reply = await outbound.requestToSpot('instance-42', { value: 2 })
    .instanceSpot()
    .timeout(1500)
    .submit();

  assert.equal(reply, 'ready-reply');
  assert.equal(calls[0].spotId, 'instance-42');
  assert.equal(calls[0].options.instanceSpotType, 'chat-room');
  assert.equal(calls[0].options.initialMeshName, 'target.mesh');
  assert.equal(calls[0].options.metadata.get('trace'), 'abc');
  assert.equal(calls[1].options.instanceSpot, true);
  assert.equal(calls[1].options.instanceSpotType, undefined);
  assert.equal(calls[1].options.timeoutMs, 1500);

  const reused = outbound.sendToSpot('instance-43', 'payload').instanceSpot();
  await reused.submit();
  await assert.rejects(() => reused.submit(), (error) => {
    assert.equal(error instanceof framework.ZLinkFrameworkException, true);
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
    return true;
  });
});

test('spot timer dispatches handler on the spot serial executor with dotnet tick metadata', async () => {
  const events = [];
  let firstTick;
  const tickReceived = new Promise((resolve) => {
    firstTick = resolve;
  });
  class HeartbeatHandler {
    async handle(spot, tick) {
      events.push(`origin:${flowContext.currentOrCreateFlow().flowOrigin}`);
      events.push(`tick:${tick.deliveryIndex}:${spot.context.spotId}`);
      firstTick(tick);
    }
  }
  class StageSpot {
    async onInitialize() {
      this.timer = await this.context.addTimer(
        'heartbeat',
        1,
        HeartbeatHandler,
        { overrunPolicy: framework.ZLinkTimerOverrunPolicy.DelayNextTick }
      );
    }
    async onClosing() {
      events.push(`closing:${this.timer.isDisposed}`);
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  const created = await manager.create('test.mesh', StageSpot);
  const blockingTurn = manager.executeOnSpot(StageSpot, created.spotId, async () => {
    events.push('spot:start');
    await new Promise((resolve) => setTimeout(resolve, 5));
    events.push('spot:end');
  });

  const tick = await tickReceived;
  await blockingTurn;
  await closeUserSpot(manager, 'test.mesh', created.spotId);

  assert.equal(tick.name, 'heartbeat');
  assert.equal(tick.deliveryIndex, 1n);
  assert.equal(tick.scheduledIndex, 1n);
  assert.equal(tick.periodMs, 1);
  assert.equal(tick.skippedTicks, 0n);
  assert.equal(tick.scheduledAt instanceof Date, true);
  assert.equal(tick.startedAt instanceof Date, true);
  assert.deepEqual(events, ['spot:start', 'spot:end', 'origin:Timer', 'tick:1:spot-1', 'closing:false']);
});

test('Instance Spot context close finishes after its timer callback returns', async () => {
  const events = [];
  const requested = createDeferred();
  const finishHandler = createDeferred();
  const closed = createDeferred();
  let closeResult;
  class SelfCloseHandler {
    async handle(spot) {
      events.push('tick');
      closeResult = spot.context.close();
      requested.resolve();
      await finishHandler.promise;
      events.push('after-close-request');
      closed.resolve();
    }
  }
  class SelfClosingSpot {
    async onInitialize() {
      await this.context.addTimer('self-close', 1, SelfCloseHandler);
    }
    async onClosing() {
      events.push('closing');
    }
  }

  const spotId = zlink.RoutingId.from('self-closing-instance');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['self-close', SelfClosingSpot]])]])
  });
  await manager.materializeInstance('test.mesh', 'self-close', spotId, 1n);
  await requested.promise;
  assert.deepEqual(events, ['tick']);
  finishHandler.resolve();
  await closed.promise;
  assert.equal(await closeResult, true);
  assert.equal(await manager.find('test.mesh', spotId), null);

  assert.deepEqual(events, ['tick', 'after-close-request', 'closing']);
});

test('ZLinkSpotManager close rejects user spot while joined actors remain', async () => {
  let actorCount = 1;
  const events = [];
  class OccupiedSpot {
    async onClosing() {
      events.push('closing');
    }
  }

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [OccupiedSpot],
    actorCountProvider: () => actorCount
  });
  const created = await manager.create('test.mesh', OccupiedSpot);

  assert.equal(await closeUserSpot(manager, 'test.mesh', created.spotId), false);
  assert.deepEqual(await manager.find('test.mesh', created.spotId), { spotId: created.spotId });
  assert.deepEqual(events, []);

  actorCount = 0;
  assert.equal(await closeUserSpot(manager, 'test.mesh', created.spotId), true);
  assert.equal(await manager.find('test.mesh', created.spotId), null);
  assert.deepEqual(events, ['closing']);
});

test('ZLinkSpotManager close rechecks actor occupancy after earlier serial work', async () => {
  let actorCount = 0;
  const turnStarted = createDeferred();
  const releaseTurn = createDeferred();
  class OccupiedSpot {}

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [OccupiedSpot],
    actorCountProvider: () => actorCount
  });
  const created = await manager.create('test.mesh', OccupiedSpot);
  const blockingTurn = manager.executeOnSpot(OccupiedSpot, created.spotId, async () => {
    turnStarted.resolve();
    await releaseTurn.promise;
  });
  await turnStarted.promise;
  const actorJoin = manager.executeOnSpot(OccupiedSpot, created.spotId, () => {
    actorCount = 1;
  });
  const closing = closeUserSpot(manager, 'test.mesh', created.spotId);

  releaseTurn.resolve();
  await blockingTurn;
  await actorJoin;

  // Spot messaging §7 step 1: the earlier application turn had not started when Close
  // began, so it stays behind Close and Close observes no member Actor.
  assert.equal(await closing, true);
  assert.equal(await manager.find('test.mesh', created.spotId), null);
});

test('spot timer rejects invalid options', async () => {
  class Handler {
    async handle() {}
  }
  class StageSpot {}

  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [StageSpot]
  });
  const created = await manager.create('test.mesh', StageSpot);

  await assert.rejects(
    () => manager.executeOnSpot(StageSpot, created.spotId, (spot) => spot.context.addTimer('', 1, Handler)),
    framework.ZLinkConfigurationException
  );
  await assert.rejects(
    () => manager.executeOnSpot(StageSpot, created.spotId, (spot) => spot.context.addTimer('bad-period', 0, Handler)),
    framework.ZLinkConfigurationException
  );
  await assert.rejects(
    () => manager.executeOnSpot(StageSpot, created.spotId, (spot) =>
      spot.context.addTimer('bad-policy', 1, Handler, { overrunPolicy: 'unsupported' })
    ),
    framework.ZLinkConfigurationException
  );
  await assert.rejects(
    () => manager.executeOnSpot(StageSpot, created.spotId, (spot) =>
      spot.context.addTimer('bad-catchup', 1, Handler, {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.CatchUpBounded,
        maxCatchUpTicks: 0
      })
    ),
    framework.ZLinkConfigurationException
  );
});

test('Spot timer callbacks advance nominal ticks when platform delays truncate fractional milliseconds', async () => {
  await withFakeTimerClock(async (clock) => {
    const ticks = [];
    class BotTickHandler {
      async handle(_spot, tick) {
        ticks.push(tick);
        if (ticks.length === 1) clock.advanceBy(0.25);
      }
    }
    class BotSpot {
      async onInitialize() {
        await this.context.addTimer('bot-tick', 500, BotTickHandler);
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner: detachedTaskRunner,
      spotFactories: [BotSpot]
    }, clock);
    const created = await manager.create('test.mesh', BotSpot);
    try {
      await clock.runNext();
      await clock.runNext();
      await clock.runNext();
      assert.deepEqual(ticks.map(( tick ) => tick.deliveryIndex), [1n, 2n, 3n]);
      assert.deepEqual(ticks.map(( tick ) => tick.scheduledIndex), [1n, 2n, 3n]);
      assert.deepEqual(ticks.map(( tick ) => tick.skippedTicks), [0n, 0n, 0n]);
      assert.ok(ticks.every(( tick ) => tick.scheduledIndex >= tick.deliveryIndex));
    } finally {
      await closeUserSpot(manager, 'test.mesh', created.spotId);
    }
  }, ( delay ) => Math.max(1, Math.trunc(delay)));
});

test('spot managed timer keeps elapsed scheduling monotonic and relocation cursors in Unix milliseconds', async () => {
  await withFakeTimerClock(async (clock) => {
    const wallStart = 1_800_000_000_000;
    clock.setUtcNow(wallStart);
    const ticks = [];
    const options = {
      overrunPolicy: framework.ZLinkTimerOverrunPolicy.SkipLateTicks,
      maxCatchUpTicks: 1,
      stopOnUnhandledException: false
    };
    const timer = new framework.ZLinkManagedTimer(
      'monotonic', 10, options, async (tick) => ticks.push(tick), undefined, undefined, clock
    );
    try {
      clock.setUtcNow(wallStart + 10_000);
      await clock.runNext();
      clock.setUtcNow(wallStart - 10_000);
      await clock.runNext();
      assert.deepEqual(ticks.map((tick) => tick.scheduledIndex), [1n, 2n]);
      assert.deepEqual(ticks.map((tick) => tick.startedElapsedMs), [10, 20]);
      assert.deepEqual(ticks.map((tick) => tick.scheduledAt.getTime()), [wallStart + 10, wallStart + 20]);
      const state = await timer.captureRelocation();
      assert.equal(state.startedAtUnixMs, wallStart);
      assert.equal(state.nextDueAtUnixMs, wallStart + 30);
      await timer.cancel();
      clock.setUtcNow(wallStart + 20);
      const restored = new framework.ZLinkManagedTimer(
        'monotonic', 10, options, async (tick) => ticks.push(tick), undefined, undefined, clock,
        { cursor: state }
      );
      try {
        await clock.runNext(10);
        assert.equal(ticks.at(-1).scheduledIndex, 3n);
        assert.equal(ticks.at(-1).startedElapsedMs, 30);
      } finally {
        await restored.cancel();
      }
    } finally {
      await timer.cancel();
    }
  });
});

test('concurrent timer cancel callers share completion after the running callback drains', async () => {
  const clock = createManualSpotTimerClock();
  const started = createDeferred();
  const callbackRelease = createDeferred();
  class BlockingTimerHandler {
    async handle() {
      started.resolve();
      await callbackRelease.promise;
    }
  }
  const serial = new framework.ZLinkSpotSerialTurnExecutor(true, 'timer-cancel-drain');
  const registry = new framework.ZLinkSpotTimerRegistry(
    undefined, undefined, undefined, undefined, undefined, undefined, clock
  );
  const spot = { context: {} };
  const timer = await registry.add(
    'shared-cancel', 1, undefined, BlockingTimerHandler, serial, spot
  );

  clock.fireNext();
  await started.promise;
  const first = timer.cancel();
  const second = timer.cancel();
  assert.strictEqual(first, second);
  let completed = false;
  void first.then(() => { completed = true; });
  await Promise.resolve();
  assert.equal(completed, false);

  callbackRelease.resolve();
  await Promise.all([first, second]);
  assert.equal(completed, true);
  await registry.dispose();
});

test('concurrent timer cancel callers observe the same resource cleanup failure', async () => {
  const cleanupFailure = new Error('timer resource cleanup failed');
  const clock = createManualSpotTimerClock(cleanupFailure);
  class TimerHandler { async handle() {} }
  const serial = new framework.ZLinkSpotSerialTurnExecutor(true, 'timer-cancel-failure');
  const registry = new framework.ZLinkSpotTimerRegistry(
    undefined, undefined, undefined, undefined, undefined, undefined, clock
  );
  const timer = await registry.add(
    'failing-cancel', 1, undefined, TimerHandler, serial, {}
  );

  const first = timer.cancel();
  const second = timer.cancel();
  assert.strictEqual(first, second);
  const [firstResult, secondResult] = await Promise.all([
    first.then(() => undefined, ( failure ) => failure),
    second.then(() => undefined, ( failure ) => failure)
  ]);
  assert.strictEqual(firstResult, cleanupFailure);
  assert.strictEqual(secondResult, firstResult);
  assert.equal(clock.clearCount, 1);
  await registry.dispose();
});

test('timer cancel preserves a running timer task failure for every caller', async () => {
  const clock = createManualSpotTimerClock();
  const taskFailure = new Error('timer failure reporting failed');
  const failureStarted = createDeferred();
  const failureRelease = createDeferred();
  class FailingTimerHandler {
    async handle() {
      throw new Error('timer handler failed');
    }
  }
  const serial = new framework.ZLinkSpotSerialTurnExecutor(true, 'timer-cancel-task-failure');
  const registry = new framework.ZLinkSpotTimerRegistry(
    undefined, undefined, undefined, undefined, undefined, undefined, clock
  );
  const timer = await registry.add(
    'running-failure',
    1,
    undefined,
    FailingTimerHandler,
    serial,
    {},
    undefined,
    undefined,
    async () => {
      failureStarted.resolve();
      await failureRelease.promise;
      throw taskFailure;
    }
  );

  clock.fireNext();
  await failureStarted.promise;
  const first = timer.cancel();
  const second = timer.cancel();
  assert.strictEqual(first, second);
  failureRelease.resolve();
  const [firstResult, secondResult] = await Promise.all([
    first.then(() => undefined, ( failure ) => failure),
    second.then(() => undefined, ( failure ) => failure)
  ]);
  assert.strictEqual(firstResult, taskFailure);
  assert.strictEqual(secondResult, firstResult);
  await registry.dispose();
});

test('spot timer clock observes only its registry while an Instance Spot schedules idle sweeps', async () => {
  const originalNow = performance.now;
  const originalSetTimeout = global.setTimeout;
  const originalClearTimeout = global.clearTimeout;
  class IdleInstanceSpot {}
  const spotId = zlink.RoutingId.from('timer-clock-isolation');
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['test.mesh', new Map([['idle', IdleInstanceSpot]])]]),
    instanceSpotIdleTimeoutMs: new Map([['test.mesh', 5]]),
    beginInstanceIdleClosingAuthority: async () => undefined
  });
  await withFakeTimerClock(async (clock) => {
    let ticks = 0;
    class TickHandler {
      async handle() { ticks++; }
    }
    const serial = new framework.ZLinkSpotSerialTurnExecutor(true, 'timer-clock-owner');
    const registry = new framework.ZLinkSpotTimerRegistry(
      undefined, undefined, undefined, undefined, undefined, undefined, clock
    );
    try {
      await registry.add('isolated', 10, {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.DelayNextTick
      }, TickHandler, serial, { context: {} });
      await manager.materializeInstance('test.mesh', 'idle', spotId, 1n);
      await clock.runNext();

      assert.equal(ticks, 1);
      assert.deepEqual(clock.pendingDelays(), [10]);
      assert.equal(performance.now, originalNow);
      assert.equal(global.setTimeout, originalSetTimeout);
      assert.equal(global.clearTimeout, originalClearTimeout);
    } finally {
      await registry.dispose();
      assert.equal(await manager.close('test.mesh', spotId), true);
    }
    assert.equal(await manager.find('test.mesh', spotId), null);
    assert.deepEqual(clock.pendingDelays(), []);
  });
});

test('spot managed timer overrun policies follow dotnet skip catch-up and fixed-delay semantics', async () => {
  await withFakeTimerClock(async (clock) => {
    const skipLateTicks = [];
    const skipLateTimer = new framework.ZLinkManagedTimer(
      'skip-late',
      10,
      {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.SkipLateTicks,
        maxCatchUpTicks: 1,
        stopOnUnhandledException: false
      },
      async (tick) => {
        skipLateTicks.push(tick);
        if (skipLateTicks.length === 1) {
          clock.advanceBy(35);
        }
      },
      undefined,
      undefined,
      clock
    );

    await clock.runNext();
    await clock.runNext();
    await skipLateTimer.cancel();

    assert.deepEqual(skipLateTicks.map((tick) => tick.scheduledIndex), [1n, 4n]);
    assert.equal(skipLateTicks[1].skippedTicks, 2n);
  });

  await withFakeTimerClock(async (clock) => {
    const catchUpTicks = [];
    const catchUpTimer = new framework.ZLinkManagedTimer(
      'catch-up',
      10,
      {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.CatchUpBounded,
        maxCatchUpTicks: 2,
        stopOnUnhandledException: false
      },
      async (tick) => {
        catchUpTicks.push(tick);
        if (catchUpTicks.length === 1) {
          clock.advanceBy(35);
        }
      },
      undefined,
      undefined,
      clock
    );

    await clock.runNext();
    await clock.runNext();
    await clock.runNext();
    await catchUpTimer.cancel();

    assert.deepEqual(catchUpTicks.map((tick) => tick.scheduledIndex), [1n, 3n, 4n]);
    assert.equal(catchUpTicks[1].skippedTicks, 1n);
    assert.equal(catchUpTicks[2].skippedTicks, 0n);
  });

  await withFakeTimerClock(async (clock) => {
    const delayNextTicks = [];
    const delayNextTimer = new framework.ZLinkManagedTimer(
      'delay-next',
      10,
      {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.DelayNextTick,
        maxCatchUpTicks: 1,
        stopOnUnhandledException: false
      },
      async (tick) => {
        delayNextTicks.push(tick);
        if (delayNextTicks.length === 1) {
          clock.advanceBy(35);
        }
      },
      undefined,
      undefined,
      clock
    );

    await clock.runNext();
    assert.deepEqual(clock.pendingDelays(), [10]);
    await clock.runNext();
    await delayNextTimer.cancel();

    assert.deepEqual(delayNextTicks.map((tick) => tick.scheduledIndex), [1n, 2n]);
    assert.equal(delayNextTicks[1].skippedTicks, 0n);
  });
});

test('spot managed timer stopOnUnhandledException stops after handler failure', async () => {
  await withFakeTimerClock(async (clock) => {
    let attempts = 0;
    const timer = new framework.ZLinkManagedTimer(
      'failing',
      10,
      {
        overrunPolicy: framework.ZLinkTimerOverrunPolicy.SkipLateTicks,
        maxCatchUpTicks: 1,
        stopOnUnhandledException: true
      },
      async () => {
        attempts += 1;
        throw new Error('timer failed');
      },
      undefined,
      undefined,
      clock
    );

    await clock.runNext();

    assert.equal(attempts, 1);
    assert.equal(timer.isDisposed, true);
    assert.equal(clock.pendingDelays().includes(10), false);
  });
});

test('spot timer registry replaces the same key and suppresses the queued old generation', async () => {
  await withFakeTimerClock(async (clock) => {
    const ticks = [];
    const queued = [];
    const serial = {
      isExecuting: true,
      execute(work) {
        return new Promise((resolve, reject) => queued.push({ work, resolve, reject }));
      }
    };
    class FirstHandler {
      async handle() {
        ticks.push('first');
      }
    }
    class SecondHandler {
      async handle() {
        ticks.push('second');
      }
    }
    const registry = new framework.ZLinkSpotTimerRegistry(
      undefined, undefined, undefined, undefined, undefined, undefined, clock
    );
    const spot = { context: {} };
    const first = await registry.add('heartbeat', 10, undefined, FirstHandler, serial, spot);
    await clock.runNext(10);
    assert.equal(queued.length, 1);

    const second = await registry.add('heartbeat', 10, undefined, SecondHandler, serial, spot);
    assert.equal(first.isDisposed, true);
    const stale = queued.shift();
    await Promise.resolve(stale.work()).then(stale.resolve, stale.reject);
    assert.deepEqual(ticks, []);

    await clock.runNext(10);
    const current = queued.shift();
    await Promise.resolve(current.work()).then(current.resolve, current.reject);
    assert.deepEqual(ticks, ['second']);

    await second.cancel();
    assert.equal(second.isDisposed, true);
    await registry.dispose();
  });
});

test('spot timer handlers retain one instance for the Spot activation', async () => {
  let creates = 0;
  let singletonGets = 0;
  let disposes = 0;
  class TimerHandler {
    constructor() {
      creates += 1;
    }

    async handle() {}

    dispose() {
      disposes += 1;
    }
  }
  const singleton = new TimerHandler();
  creates = 0;
  const spot = {};
  const serial = {
    isExecuting: false,
    execute(operation) {
      return Promise.resolve().then(operation);
    }
  };
  const registry = new framework.ZLinkSpotTimerRegistry();
  const resolver = {
    get() {
      singletonGets += 1;
      return singleton;
    },
    create(type) {
      return new type();
    }
  };

  await registry.add('first', 60_000, undefined, TimerHandler, serial, spot, resolver);
  await registry.add('second', 60_000, undefined, TimerHandler, serial, spot, resolver);
  await registry.dispose();
  await disposeLifecycleHandlers(spot, detachedTaskRunner);

  assert.equal(creates, 1);
  assert.equal(singletonGets, 0);
  assert.equal(disposes, 1);
});

async function withFakeTimerClock(run, platformDelay = ( delay ) => delay) {
  let now = 0;
  let utcNow = Date.now();
  let nextId = 1;
  const timers = [];

  const clock = {
    now: () => now,
    utcNow: () => utcNow,
    setUtcNow(value) {
      utcNow = value;
    },
    setTimeout(callback, delay) {
      const timer = {
        id: nextId++,
        callback,
        delay: platformDelay(Number(delay) || 0),
        cleared: false
      };
      timers.push(timer);
      return timer;
    },
    clearTimeout(timer) {
      timer.cleared = true;
    },
    advanceBy(ms) {
      now += ms;
    },
    async runNext(preferredDelay) {
      const index = preferredDelay === undefined
        ? 0
        : timers.findIndex((timer) => !timer.cleared && timer.delay === preferredDelay);
      const timer = index < 0 ? undefined : timers.splice(index, 1)[0];
      assert.ok(timer, 'expected a scheduled timer callback');
      if (timer.cleared) {
        return;
      }
      now += timer.delay;
      timer.callback();
      await new Promise((resolve) => setImmediate(resolve));
    },
    pendingDelays() {
      return timers
        .filter((timer) => !timer.cleared)
        .map((timer) => timer.delay);
    }
  };

  await run(clock);
}

function createManualSpotTimerClock(clearFailure) {
  const callbacks = new Map();
  let nextHandle = 1;
  return {
    clearCount: 0,
    now: () => 1,
    utcNow: () => 1,
    setTimeout(callback) {
      const handle = nextHandle++;
      callbacks.set(handle, callback);
      return handle;
    },
    clearTimeout(handle) {
      this.clearCount += 1;
      callbacks.delete(handle);
      if (clearFailure !== undefined) throw clearFailure;
    },
    fireNext() {
      const next = callbacks.entries().next().value;
      assert.ok(next, 'expected a scheduled timer callback');
      callbacks.delete(next[0]);
      next[1]();
    }
  };
}

function createDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

function createLengthPrefixedJsonType() {
  return {
    encode(value) {
      const jsonBytes = new TextEncoder().encode(JSON.stringify(value));
      return {
        finish() {
          const bytes = new Uint8Array(4 + jsonBytes.length);
          bytes[0] = (jsonBytes.length >>> 24) & 0xff;
          bytes[1] = (jsonBytes.length >>> 16) & 0xff;
          bytes[2] = (jsonBytes.length >>> 8) & 0xff;
          bytes[3] = jsonBytes.length & 0xff;
          bytes.set(jsonBytes, 4);
          return bytes;
        }
      };
    },
    decode(bytes) {
      const length = (bytes[0] << 24) | (bytes[1] << 16) | (bytes[2] << 8) | bytes[3];
      return JSON.parse(Buffer.from(bytes.slice(4, 4 + length)).toString());
    },
    toObject(value) {
      return value;
    }
  };
}

async function locationLifecycleNode(store, ownerId, nodeRid) {
  const runtime = new framework.ZLinkLocationRuntime({
    stores: {
      locationStore: store,
      peerStore: store,
      spotStore: store,
      actorStore: store,
      routeStore: store,
      ownerLeaseStore: store
    },
    ownerId,
    now: () => new Date(Date.UTC(2026, 6, 3, 0, 0, 0)),
    setTimer() {
      return 0;
    },
    clearTimer() {}
  });
  await runtime.start(rid(nodeRid));
  return {
    runtime,
    lifecycle: new framework.ZLinkLocationLifecycle(runtime, store)
  };
}

function rid(value) {
  return zlink.RoutingId.from(value);
}

function formalNativeSpot(spotId, lifecycleGeneration = 1n, subscriptions = []) {
  return {
    routingId: spotId,
    lifecycleGeneration,
    setDispatchHandler() {},
    setSubscription(channelName, topic) { subscriptions.push({ channelName, topic }); },
    subscribe() { return false; },
    recvActorLifecycle() { return null; },
    drainReply() { return 0; },
    drainChannelReply() { return 0; },
    recvRoute() { return false; },
    onSendReady() {},
    async dispose() {}
  };
}

function meshActorOwner(spotId, actorId) {
  return {
    ownerKind: framework.ReadyOwnerKind.Actor,
    spotId: zlink.RoutingId.from(spotId),
    actor: {
      nodeRid: zlink.RoutingId.from('node-a'),
      actorId,
      generation: 1n
    }
  };
}

async function dispatchMeshSubscription(manager, spotId, message) {
  await manager.dispatchMeshSpot('test.mesh',
    {
      ownerKind: framework.ReadyOwnerKind.Spot,
      spotId: zlink.RoutingId.from(spotId),
      actor: null
    },
    {
      kind: framework.ReceiveKind.SpotMulticast,
      topic: message.topic,
      sourceNodeRid: message.routingId === null
        ? null
        : zlink.RoutingId.from(message.routingId),
      parts: message.parts
    }
  );
}

function subscriptionMessage(topic, marker, channelName = 'stage.channel') {
  return {
    topic,
    routingId: 'publisher',
    parts: channelProtocol.encodeChannelPublishEnvelopeParts(
      channelName,
      topic,
      'SpotMsg',
      { marker }
    ).map((part) => zlink.Message.from(part))
  };
}

async function waitFor(predicate, timeoutMs = 1000, message) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail(message?.() ?? 'timed out waiting for condition');
}

function dispatchErrorReporter(mode = 'errors') {
  return new framework.ZLinkDispatchErrorReporter({
      diagnostics: {
        messageFlow: mode,
        sampleRate: 1,
        includeMessageSizes: false
      },
      liveMode: { mode }
    });
}

test('HostShutdown closes occupied User and Instance scopes with membership visible to callbacks', async () => {
  const actor = { context: { actorId: 'shutdown-member' } };
  const closed = [];
  const activations = new Map();
  class OccupiedSpot {
    async onClosing(context) {
      assert.equal(context.reason, framework.ZLinkSpotCloseReason.HostShutdown);
      assert.equal(activations.get(String(this.context.spotId)).resolveJoinedActor('shutdown-member'), actor);
      closed.push(String(this.context.spotId));
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [OccupiedSpot],
    instanceSpotFactories: new Map([['test.mesh', new Map([['occupied', OccupiedSpot]])]]),
    actorCountProvider: () => 1
  });
  await manager.create('test.mesh', OccupiedSpot);
  await manager.materializeInstance('test.mesh', 'occupied', zlink.RoutingId.from('occupied-instance'));
  for (const activation of manager.relocationActivations('test.mesh')) {
    activation.commitActorJoin(actor);
    activations.set(String(activation.spotId), activation);
    const close =
      activation.domain.kind === 'user'
        ? closeUserSpot(manager, 'test.mesh', activation.spotId)
        : manager.close('test.mesh', activation.spotId);
    assert.equal(await close, false);
  }
  await manager.drainForShutdown('test.mesh');
  assert.deepEqual(closed.sort(), [...activations.keys()].sort());
  assert.deepEqual(await manager.list('test.mesh'), []);
});

test('HostShutdown observes callback errors only after all Spot cleanup terminals', async () => {
  const failure = new Error('shutdown callback failed');
  let finishClosing;
  let otherClosing;
  const started = new Promise(( resolve ) => { otherClosing = resolve; });
  class FailingSpot { async onClosing() { throw failure; } }
  class PendingSpot {
    async onClosing() {
      otherClosing();
      await new Promise(( resolve ) => { finishClosing = resolve; });
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [FailingSpot, PendingSpot]
  });
  await manager.create('test.mesh', FailingSpot);
  await manager.create('test.mesh', PendingSpot);
  let settled = false;
  const draining = manager.drainForShutdown('test.mesh');
  const observed = assert.rejects(draining, (error) => error === failure).then(() => {
    settled = true;
  });
  await started;
  await new Promise(( resolve ) => setImmediate(resolve));
  assert.equal(settled, false);
  finishClosing();
  await observed;
  assert.deepEqual(await manager.list('test.mesh'), []);
});

// Provider bootstrap is test setup; message handling itself never waits for it.
test.beforeEach(async () => telemetry.observed());
test.after(() => telemetry.close());

test('Host relocation section 14 closing order', { timeout: 10000 }, async () => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const other = Promise.withResolvers();
  const deadline = new AbortController();
  let calls = 0;
  class First {
    async onClosing() {
      calls++;
      entered.resolve();
      await release.promise;
    }
  }
  class Second {
    async onClosing() {
      other.resolve();
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner,
    spotFactories: [First, Second]
  });
  await manager.create('test.mesh', First);
  await manager.create('test.mesh', Second);
  const drain = manager.drainForShutdown('test.mesh', deadline.signal, {
    signal: deadline.signal,
    wallTime: new Date(Date.now() + 60000)
  });
  const settled = drain.then(() => true, () => true);
  try {
    await Promise.all([entered.promise, other.promise]);
    deadline.abort();
    assert.equal(await Promise.race([settled, new Promise(resolve => setImmediate(resolve, false))]), false);
  } finally {
    release.resolve();
  }
  await drain;
  assert.equal(calls, 1);
  assert.deepEqual(await manager.list('test.mesh'), []);
});
