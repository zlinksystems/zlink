require('reflect-metadata');

const { createRelayHost, createRelayMeshHost } = require('./fixtures/relay-host');
const assert = require('node:assert/strict');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const test = require('node:test');

const zlink = require('@zlink-systems/zlink');
const nestjs = require('../../packages/nestjs/dist');
const publicFramework = require('../../packages/framework/dist');
const { encodeChannelHeader } = require('./helpers/protobuf-channel-header');
const framework = require('../../packages/framework/dist/internal');
const spots = require('../../packages/framework/dist/runtime/spots');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const { ZLinkSubmitStatus } = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

async function waitFor(condition, label, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (condition()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error(`${label} timed out`);
}

function entryActorRuntime(resolveActor) {
  return {
    resolveActor,
    async commitActorTransaction(_actor, onJoined) { await onJoined(); },
    async destroyActor() {},
  };
}

function boundSessionRuntime(overrides = {}) {
  return {
    async receiveRoutedBoundSession() {},
    async receiveRoutedBoundSessionResponse() {},
    async receiveRoutedBoundSessionError() {},
    async receiveRemoteBoundSessionOwnership() {},
    async receiveRemoteBoundSessionSeal() {},
    resolveRemoteBoundSessionTarget() {
      return undefined;
    },
    actorPacketTargetForState() {
      return undefined;
    },
    async sendActorResponse() {},
    async sendActorError() {},
    ...overrides
  };
}

test('Entry Spot native actor request dispatches to registered handler and replies through actor response sender', async () => {
  const calls = [];
  let dispatchHandler;
  let dispatchError;
  let response;

  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }

  class EntrySpot {}

  class MatchHandler {
    async handle(spot, actor, context, request) {
      assert.equal(spot instanceof EntrySpot, true);
      assert.equal(actor.actorId, 'player-1');
      assert.equal(context.packetName, 'Match');
      assert.deepEqual(request, { value: 'ping' });
      assert.equal('reply' in context, false);
      calls.push('handler');
      return { value: 'pong' };
    }
  }

  const actor = new PlayerActor('player-1');
  const nativeSpot = {
    routingId: 'entry-rid',
    setDispatchHandler(handler) {
      dispatchHandler = handler;
    },
    recvRoute() {
      return false;
    },
    async dispose() {}
  };
  const activation = new spots.ZLinkEntrySpotActivation({
    entrySpotType: EntrySpot,
    actorRequestHandlers: [{
      entrySpotType: EntrySpot,
      actorType: PlayerActor,
      handlerType: MatchHandler,
      packetName: 'Match'
    }],
    nativeSpot,
    nativeNode: { routingId: 'node-a' },
    nodeRid: 'node-a',
    spotNodeName: 'entry-node',
    detachedTaskRunner: {
      runDetached(_taskName, callback) {
        void callback().catch((error) => {
          dispatchError = error;
        });
      }
    },
    entryActorRuntime: entryActorRuntime((actorId) => actorId === actor.actorId ? actor : undefined),
    boundSessionRuntime: boundSessionRuntime({
      async sendActorResponse(targetActor, packetName, requestSeq, payload, replyOptions) {
        response = {
          actorId: targetActor.actorId,
          packetName,
          requestSeq,
          payload,
          metadata: [...replyOptions.metadata.entries()],
          compressPayload: replyOptions.compressPayload
        };
        calls.push('response');
      }
    })
  });

  await activation.create();
  await activation.configure();
  await activation.initialize();

  const header = zlink.Message.from(Buffer.from(protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 7n,
    name: 'Match',
    metadata: new Map()
  })));
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));
  const actorRef = {
    nodeRid: zlink.RoutingId.from('node-a'),
    actorId: actor.actorId,
    generation: 1n
  };
  const parts = [
    { info: { actor: actorRef }, message: header, more: true },
    { info: { actor: actorRef }, message: payload, more: false }
  ];

  assert.equal(typeof dispatchHandler, 'function');
  dispatchHandler({
    event: 5,
    recvActorPart() {
      return parts.shift() ?? null;
    }
  });

  await waitFor(() => calls.includes('response') || dispatchError !== undefined, 'Entry Spot actor response');
  if (dispatchError !== undefined) throw dispatchError;
  assert.deepEqual(calls, ['handler', 'response']);
  assert.deepEqual(response, {
    actorId: 'player-1',
    packetName: 'Match',
    requestSeq: 7n,
    payload: { value: 'pong' },
    metadata: [],
    compressPayload: false
  });
});

test('Entry Spot routed actor packet replies with its current actor packet target', async () => {
  const replies = [];
  let dispatchHandler;

  class PlayerActor {
    constructor(actorId) {
      this.actorId = actorId;
    }
  }

  class EntrySpot {}
  class MatchHandler {
    async handle(_spot, actor, _context, request) {
      assert.equal(actor.actorId, 'player-1');
      assert.deepEqual(request, { value: 'ping' });
      return { value: 'pong' };
    }
  }

  const actor = new PlayerActor('player-1');
  const nativeSpot = {
    routingId: 'play-node',
    setDispatchHandler(handler) {
      dispatchHandler = handler;
    },
    recvRoute() {
      return false;
    },
    async dispose() {}
  };
  const activation = new spots.ZLinkEntrySpotActivation({
    detachedTaskRunner: detachedTaskRunner,
    entrySpotType: EntrySpot,
    actorRequestHandlers: [{
      entrySpotType: EntrySpot,
      actorType: PlayerActor,
      handlerType: MatchHandler,
      packetName: 'Match'
    }],
    nativeSpot,
    nativeNode: { routingId: 'play-node', bindRemoteActorSession() {} },
    nodeRid: 'play-node',
    spotNodeName: 'room',
    entryActorRuntime: entryActorRuntime((actorId) => actorId === actor.actorId ? actor : undefined),
    boundSessionRuntime: boundSessionRuntime({
      actorPacketTargetForState(actorId) {
        assert.equal(actorId, 'player-1');
        return {
          routerChannelId: 'bingo.room.route',
          targetNodeRid: zlink.RoutingId.from('play-node-a'),
          spotId: zlink.RoutingId.from('room-1'),
          spotKind: framework.ZLinkSpotKind.User
        };
      }
    })
  });

  await activation.create();
  await activation.configure();
  await activation.initialize();

  const header = zlink.Message.from(Buffer.from(protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 9n,
    name: 'Match',
    metadata: new Map()
  })));
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));
  const relay = zlink.Message.from(Buffer.from(JSON.stringify({
    packetName: '__zlink.actor.packet.relay',
    actorId: 'player-1',
    routerChannelId: 'bingo.room.route',
    boundSessionTargetNodeRid: 'session-node',
    boundSessionSpotId: 'session-entry',
    header: Buffer.from(header.data()).toString('base64'),
    payload: Buffer.from(payload.data()).toString('base64')
  })));

  dispatchHandler({
    event: 2,
    routed: {
      parts: [relay],
      routingId: 'play-node',
      spotId: 'play-entry',
      requestSeq: 1n,
      reply() {
        return {
          message(message) {
            replies.push(message);
            return this;
          },
          submit() {}
        };
      },
      close() {}
    }
  });

  await waitFor(() => replies.length === 1, 'routed actor packet reply');
  const reply = JSON.parse(Buffer.from(replies[0]).toString('utf8'));
  assert.deepEqual(reply.actorPacketTarget, {
    routerChannelId: 'bingo.room.route',
    targetNodeRid: 'play-node-a',
    targetNodeRidHex: zlink.RoutingId.from('play-node-a').toHex(),
    spotId: 'room-1',
    spotKind: framework.ZLinkSpotKind.User
  });

  const backendRelay = zlink.Message.from(Buffer.from(JSON.stringify({
    packetName: '__zlink.actor.packet.relay',
    actorId: 'player-1',
    routerChannelId: 'bingo.room.route',
    header: Buffer.from(header.data()).toString('base64'),
    payload: Buffer.from(payload.data()).toString('base64')
  })));
  dispatchHandler({
    event: 2,
    routed: {
      parts: [backendRelay],
      routingId: 'backend-node',
      spotId: 'backend-spot',
      requestSeq: 2n,
      reply() {
        return {
          message(message) {
            replies.push(message);
            return this;
          },
          submit() {}
        };
      },
      close() {}
    }
  });
  await waitFor(() => replies.length === 2, 'backend actor packet reply');
  backendRelay.close();
  header.close();
  payload.close();
  relay.close();
});

test('Entry Spot accepts routed admission for a remotely returning actor', async () => {
  let dispatchHandler;
  const replies = [];
  const originalEntryNodeRid = zlink.RoutingId.from('play-node-b');
  class EntrySpot {}
  const activation = new spots.ZLinkEntrySpotActivation({
    detachedTaskRunner: detachedTaskRunner,
    entrySpotType: EntrySpot,
    nativeSpot: {
      routingId: 'play-node-b-entry',
      setDispatchHandler(handler) {
        dispatchHandler = handler;
      },
      recvRoute() {
        return false;
      },
      async dispose() {}
    },
    nativeNode: { routingId: originalEntryNodeRid, bindRemoteActorSession() {} },
    nodeRid: originalEntryNodeRid,
    spotNodeName: 'play-b'
  });

  await activation.create();
  await activation.configure();
  await activation.initialize();

  const common = {
    packetName: '__zlink.actor.join_spot.request',
    actorId: 'player-2',
    actorType: 'PlayerActor',
    actorNodeRid: 'play-node-a',
    actorGeneration: '1',
    request: Buffer.from(JSON.stringify({ returnHome: true })).toString('base64'),
    transferId: 'return-player-2'
  };
  const route = (payload) => {
    const part = zlink.Message.from(Buffer.from(JSON.stringify(payload)));
    dispatchHandler({
      event: 2,
      routed: {
        parts: [part],
        routingId: 'play-node-a',
        spotId: 'play-node-b-entry',
        requestSeq: 1n,
        reply() {
          return {
            message(message) {
              replies.push(JSON.parse(Buffer.from(message).toString('utf8')));
              return this;
            },
            submit() {}
          };
        },
        close() {
          part.close();
        }
      }
    });
  };

  route({ ...common, phase: 'admission' });
  await waitFor(() => replies.length === 1, 'Entry Spot remote admission reply');
  assert.equal(replies[0].accepted, true);

  await activation.dispose();
});

test('Entry Spot routed bound session command decodes registered channel serializer', async () => {
  let dispatchHandler;
  let received;
  const contentType = 'application/x-bound-session-test';
  const streamRuntime = new framework.ZLinkStreamBindingRuntime();
  const frame = streamRuntime.createJsonFrameMessage(
    protocol.ZLinkStreamMessageKind.Send,
    'Notify',
    new Map([['trace', 'yes']]),
    false,
    undefined,
    { hello: 'world' }
  );
  const frameBytes = Buffer.from(frame.data());
  frame.close();
  const serializer = {
    deserialize(payload) {
      assert.equal(Buffer.from(payload.data()).toString('utf8'), 'encoded-bound-session');
      return {
        actorId: 'player-1',
        frame: frameBytes.toString('base64')
      };
    }
  };

  class EntrySpot {}

  const nativeSpot = {
    routingId: 'session-entry',
    setDispatchHandler(handler) {
      dispatchHandler = handler;
    },
    recvRoute() {
      return false;
    },
    async dispose() {}
  };
  const activation = new spots.ZLinkEntrySpotActivation({
    detachedTaskRunner: detachedTaskRunner,
    entrySpotType: EntrySpot,
    nativeSpot,
    nativeNode: { routingId: 'session-node' },
    nodeRid: 'session-node',
    spotNodeName: 'session',
    messageSerializers: new Map([[contentType, serializer]]),
    boundSessionRuntime: boundSessionRuntime({
      async receiveRoutedBoundSession(actorId, bytes) {
        received = { actorId, bytes };
      }
    })
  });

  await activation.create();
  await activation.configure();
  await activation.initialize();

  const header = zlink.Message.from(encodeChannelHeader({
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 1,
    kind: 3,
    channelName: 'bingo.room.route',
    messageName: '__zlink.actor.bound_session.send',
    contentType,
    correlationId: null,
    deadline: null,
    topic: null,
    errorCode: null,
    errorMessage: null
  }));
  const payload = zlink.Message.from(Buffer.from('encoded-bound-session'));

  dispatchHandler({
    event: 2,
    routed: {
      parts: [header, payload],
      routingId: 'play-node',
      spotId: 'session-entry',
      requestSeq: null,
      reply() {
        throw new Error('send command is not replyable');
      },
      close() {}
    }
  });

  await waitFor(() => received !== undefined, 'routed bound session command');
  assert.equal(received.actorId, 'player-1');
  assert.deepEqual(received.bytes, frameBytes);
  const delivered = protocol.decodeStreamFrame(received.bytes);
  const deliveredHeader = protocol.decodeStreamHeader(delivered.header);
  assert.equal(deliveredHeader.name, 'Notify');
  assert.deepEqual([...deliveredHeader.metadata], [['trace', 'yes']]);
  assert.deepEqual(JSON.parse(delivered.payload), { hello: 'world' });
  header.close();
  payload.close();
});

test(
  'Entry Spot handler sends and requests a User Spot by string ID through address outbound',
  { timeout: 30000 },
  async (t) => {
    const hostClock = fixedRidHostClock(t);
    const meshName = `entry-address-${process.pid}-${Date.now()}`;
    const notices = [];

    class ForwardToRoom {
      constructor(spotId, value) {
        this.spotId = spotId;
        this.value = value;
      }
    }
    class RoomQuery {
      constructor(value) {
        this.value = value;
      }
    }
    class RoomNotice {
      constructor(value) {
        this.value = value;
      }
    }
    publicFramework.ZLinkPacket('entry.forward-to-room')(ForwardToRoom);
    publicFramework.ZLinkPacket('room.query')(RoomQuery);
    publicFramework.ZLinkPacket('room.notice')(RoomNotice);

    class Player {
      constructor(context) {
        this.actorId = context.actorId;
        this.context = context;
      }
    }
    class PlayerFactory {
      async create(context) {
        return new Player(context);
      }
    }
    class EntryOutboundHandler {
      async handle(entrySpot, _actor, _context, request) {
        const reply = await entrySpot.context.outbound
          .requestToSpot(request.spotId, new RoomQuery(request.value))
          .timeout(5000)
          .submit();
        await entrySpot.context.outbound
          .sendToSpot(request.spotId, new RoomNotice(request.value))
          .submit();
        return reply;
      }
    }
    class EntrySpot {
      async onCreateActor() {
        return { accepted: true };
      }
    }
    class RoomQueryHandler {
      handle(_spot, request) {
        return { value: `reply:${request.value}` };
      }
    }
    class RoomNoticeHandler {
      handle(_spot, message) {
        notices.push(message.value);
      }
    }
    class RoomSpot {
      async onActorJoin() {
        return { accepted: true };
      }
    }

    nestjs.zlinkEntrySpotActorRequestHandler({
      entrySpot: EntrySpot,
      actor: Player,
      packetName: 'entry.forward-to-room'
    })(EntryOutboundHandler);
    nestjs.zlinkSpotPacketHandler({ spot: RoomSpot, packetName: 'room.query' })(RoomQueryHandler);
    nestjs.zlinkSpotPacketHandler({ spot: RoomSpot, packetName: 'room.notice' })(RoomNoticeHandler);

    const builder = nestjs
      .zlinkFramework()
      .addLocationStore(new ZLinkInMemoryProviderLocationStore());
    builder.configureLocations().ownerLeaseFencingMarginMs(1);
    builder
      .addRouteMesh(meshName)
      .listen('tcp://127.0.0.1:0')
      .objects()
      .server()
      .addEntrySpot(EntrySpot, 'Player')
      .addSpotFactory('Room', RoomSpot, (factory) => factory.disableRelocation())
      .addActorFactory('Player', PlayerFactory, (factory) => factory.disableRelocation());

    class App {}
    Module({
      imports: [nestjs.ZLinkModule.forRoot(builder.build())],
      providers: [
        EntrySpot,
        EntryOutboundHandler,
        RoomSpot,
        RoomQueryHandler,
        RoomNoticeHandler,
        PlayerFactory
      ]
    })(App);

    let app;
    try {
      app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      await finishFixedRidHostStartup(
        app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
        hostClock,
        publicFramework.ZLinkFrameworkRuntimeState.Preparing
      );

      await app
        .get(nestjs.ZLINK_SPOT_MANAGER)
        .getOrCreate('target-room', 'Room')
        .inMesh(meshName)
        .timeout(5000)
        .submit();
      await app
        .get(nestjs.ZLINK_ACTOR_MANAGER)
        .getOrCreate('entry-actor', 'Player')
        .inMesh(meshName)
        .timeout(5000)
        .submit();

      const reply = await app
        .get(nestjs.ZLINK_ACTOR_CLIENT)
        .requestToActor('entry-actor', new ForwardToRoom('target-room', 'ping'))
        .submit();
      assert.deepEqual(reply, { value: 'reply:ping' });
      await waitFor(() => notices.length === 1, 'Entry Spot User Spot send delivery', 5000);
      assert.deepEqual(notices, ['ping']);
    } finally {
      if (app !== undefined) await app.close();
    }
  }
);

test('runtime host reports joined Spot route before stale remote actor packet target', () => {
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  runtime.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'player-2');
      return {
        spotId: 'bingo-room-1',
        nativeActorRef: {
          nodeRid: 'play-node-1',
          actorId: 'player-2',
          generation: 1n
        },
        remoteActorPacketTarget: {
          routerChannelId: 'bingo.room.route',
          targetNodeRid: 'play-node-1',
          spotId: 'play-entry-spot'
        }
      };
    }
  });

  //  캐시된 packet target이 가리키는 Spot과 Actor의 현재 membership이 다르면 hint를
  //  내지 않는다. stale target의 node에 새 Spot ID를 붙이면 authority fence가 없는
  //  route가 만들어지고 다음 direct request가 fence 검증에서 실패한다 — Spot·Actor
  //  routing의 "stale route 결과 … entry를 제거한다"와 "찾은 object·owner generation과
  //  lease fence를 검증하며 새 incarnation으로 다시 지정하지 않는다". caller는 hint 없이
  //  owner를 다시 조회한다.
  assert.equal(
    runtimeRelay.actorPackets.actorPacketTargetForState('player-2'),
    undefined
  );
});

test('runtime host publishes only the resolved authority route for User membership', () => {
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  const state = {
    spotId: 'bingo-room-1',
    spotGeneration: 7n,
    nativeActorRef: { nodeRid: 'play-node-1', actorId: 'player-2', generation: 1n }
  };
  runtime.setActorManager({ getState() { return state; } });

  assert.equal(
    runtimeRelay.actorPackets.actorPacketTargetForState('player-2'),
    undefined
  );
  const readyRoute = {
    routerChannelId: 'bingo.room.route',
    targetNodeRid: 'play-node-1',
    spotId: state.spotId,
    spotKind: framework.ZLinkSpotKind.User,
    targetSpotGeneration: 7n,
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    targetOwnerId: 'play-owner',
    ownerLeaseGeneration: 17n,
    authorityStoreVersion: 'room-ready'
  };
  state.remoteActorPacketTarget = readyRoute;
  assert.strictEqual(
    runtimeRelay.actorPackets.actorPacketTargetForState('player-2'),
    readyRoute
  );
});

test('runtime host legacy remote actor join admits the actor', async () => {
  const actor = { actorId: 'player-1' };
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({})
  });
  runtime.setActorManager({
    async getOrCreateActor(actorId) {
      assert.equal(actorId, 'player-1');
      return actor;
    },
    getState(actorId) {
      assert.equal(actorId, 'player-1');
      return {
        setNativeActorRef() {},
        setJoinedSpot() {}
      };
    }
  });
  runtime.setSpotManager({
    async admitActorJoin(_spotId, joinedActor, request, commit) {
      assert.equal(joinedActor, actor);
      assert.equal(request.data().toString(), 'join-request');
      commit({});
      return { accepted: true };
    }
  });

  const result = await runtimeRelay.actorJoins.receive({
    packetName: '__zlink.actor.join_spot.request',
    spotId: 'room-1',
    actorId: 'player-1',
    actorType: 'PlayerActor',
    actorNodeRid: 'play-node',
    actorGeneration: '1',
    routerChannelId: 'bingo.room.route',
    request: Buffer.from('join-request').toString('base64')
  });

  assert.equal(result.accepted, true);
});

test('remote Entry Spot Actor send reports the node submit failure kind', async (t) => {
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  const actor = {
    actorId: 'player-2',
    ref: {
      nodeRid: 'play-node-1',
      actorId: 'player-2',
      objectGeneration: 1n,
      meshName: 'bingo.room.route'
    }
  };
  const header = {
    kind: protocol.ZLinkStreamMessageKind.Send,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    name: 'Match',
    metadata: { values: new Map() }
  };
  const { ZLinkFrameworkException, ZLinkFrameworkErrorKind } = publicFramework;
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));
  t.after(() => payload.close());

  for (const [status, kind] of [
    [ZLinkSubmitStatus.RouteNotConnected, ZLinkFrameworkErrorKind.Unavailable],
    [ZLinkSubmitStatus.Backpressured, ZLinkFrameworkErrorKind.Unavailable],
    [ZLinkSubmitStatus.TargetNotFound, ZLinkFrameworkErrorKind.NotFound],
    [ZLinkSubmitStatus.Shutdown, ZLinkFrameworkErrorKind.ShuttingDown]
  ]) {
    await t.test(status, async () => {
      runtime.routeTransport.submit = async (channel, nodeRid) => {
        assert.equal(channel, actor.ref.meshName);
        assert.equal(nodeRid, actor.ref.nodeRid);
        return { status };
      };

      await assert.rejects(
        runtimeRelay.actorPackets.relayRemoteActorPacket(actor, header, payload),
        (error) => {
          assert.ok(error instanceof ZLinkFrameworkException, String(error));
          assert.equal(error.kind, kind);
          return true;
        }
      );
    });
  }
});

test('remote User Spot Actor send reports the direct Spot submit outcome', async (t) => {
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  const actor = {
    actorId: 'player-2',
    ref: {
      nodeRid: 'play-node-1',
      actorId: 'player-2',
      objectGeneration: 1n,
      meshName: 'bingo.room.route'
    }
  };
  const state = new framework.ZLinkActorRuntimeState(actor.actorId);
  state.setRemoteActorPacketTarget({
    routerChannelId: actor.ref.meshName,
    targetNodeRid: actor.ref.nodeRid,
    spotId: 'bingo-room-1',
    spotKind: framework.ZLinkSpotKind.User
  });
  runtime.setActorManager({
    getState(actorId) {
      assert.equal(actorId, actor.actorId);
      return state;
    }
  });
  runtime.routeTransport.submit = async () => {
    assert.fail('User Spot relay must use direct Spot submission');
  };
  const header = {
    kind: protocol.ZLinkStreamMessageKind.Send,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    name: 'Match',
    metadata: { values: new Map() }
  };
  const { ZLinkFrameworkException, ZLinkFrameworkErrorKind } = publicFramework;
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));
  t.after(() => payload.close());

  for (const [status, kind] of [
    [ZLinkSubmitStatus.Submitted, undefined],
    [ZLinkSubmitStatus.RouteNotConnected, ZLinkFrameworkErrorKind.Unavailable],
    [ZLinkSubmitStatus.Backpressured, ZLinkFrameworkErrorKind.Unavailable],
    [ZLinkSubmitStatus.TargetNotFound, ZLinkFrameworkErrorKind.NotFound],
    [ZLinkSubmitStatus.Shutdown, ZLinkFrameworkErrorKind.ShuttingDown]
  ]) {
    await t.test(status, async () => {
      runtime.routeTransport.sendToSpot = async (target) => {
        assert.equal(target.routerChannelId, actor.ref.meshName);
        assert.equal(target.targetNodeRid, actor.ref.nodeRid);
        assert.equal(target.spotId, 'bingo-room-1');
        assert.equal(target.spotKind, framework.ZLinkSpotKind.User);
        return { status };
      };

      const relay = runtimeRelay.actorPackets.relayRemoteActorPacket(actor, header, payload);
      if (kind === undefined) {
        assert.equal(await relay, true);
      } else {
        await assert.rejects(relay, (error) => {
          assert.ok(error instanceof ZLinkFrameworkException, String(error));
          assert.equal(error.kind, kind);
          return true;
        });
      }
    });
  }
});

test('runtime host remembers routed packet target for stream-bound actors without actor manager', async () => {
  const routedTargets = [];
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  runtime.routeTransport.requestRawToSpot = async (remoteAddress) => {
    routedTargets.push(`${remoteAddress.routerChannelId}:${remoteAddress.targetNodeRid}`);
    return [zlink.Message.from(Buffer.from(JSON.stringify({
      ok: true,
      response: { accepted: true },
      actorPacketTarget: {
        routerChannelId: 'bingo.room.route',
        targetNodeRid: 'play-node-1',
        spotId: 'bingo-room-1'
      }
    })))];
  };
  runtime.streamBindingRuntime.sendLocalBoundSessionResponse = () => true;

  const actor = {
    actorId: 'player-2',
    ref: {
      nodeRid: 'play-node-1',
      actorId: 'player-2',
      objectGeneration: 1n,
      meshName: 'bingo.room.route'
    }
  };
  const header = {
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 1n,
    name: 'Match',
    metadata: { values: new Map() }
  };
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));

  await runtimeRelay.actorPackets.relayRemoteActorPacket(actor, header, payload);
  await runtimeRelay.actorPackets.relayRemoteActorPacket(actor, { ...header, requestSeq: 2n, name: 'Submit' }, payload);

  payload.close();
  assert.deepEqual(routedTargets, ['bingo.room.route:play-node-1', 'bingo.room.route:play-node-1']);
});

test('runtime host keeps routed packet target across stream actor wrappers', async () => {
  const routedTargets = [];
  const { host: runtime, relay: runtimeRelay } = createRelayHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  runtime.routeTransport.requestRawToSpot = async (remoteAddress) => {
    routedTargets.push(`${remoteAddress.routerChannelId}:${remoteAddress.targetNodeRid}:${remoteAddress.spotId}`);
    return [zlink.Message.from(Buffer.from(JSON.stringify({
      ok: true,
      response: { accepted: true },
      actorPacketTarget: {
        routerChannelId: 'bingo.room.route',
        targetNodeRid: 'play-node-a',
        spotId: 'room-1',
        spotKind: framework.ZLinkSpotKind.User
      }
    })))];
  };
  runtime.streamBindingRuntime.sendLocalBoundSessionResponse = () => true;

  const actorRef = {
    nodeRid: 'play-node-b',
    actorId: 'player-2',
    objectGeneration: 1n,
    meshName: 'bingo.room.route'
  };
  const header = {
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 1n,
    name: 'Match',
    metadata: { values: new Map() }
  };
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));

  await runtimeRelay.actorPackets.relayRemoteActorPacket({ actorId: 'player-2', ref: actorRef }, header, payload);
  await runtimeRelay.actorPackets.relayRemoteActorPacket(
    { actorId: 'player-2', ref: actorRef },
    { ...header, requestSeq: 2n, name: 'Submit' },
    payload
  );

  payload.close();
  assert.deepEqual(routedTargets, [
    'bingo.room.route:play-node-b:play-node-b',
    'bingo.room.route:play-node-a:room-1'
  ]);
});

test('runtime host raw actor relay reply updates actor packet target for the next request', async () => {
  const routedTargets = [];
  const { host: runtime, relay: runtimeRelay, meshRuntime } = createRelayMeshHost({
    registration: framework.createFrameworkRegistration({
      locations: { useInMemoryStores: true },
      routeChannels: ['bingo.room.route']
    })
  });
  Object.assign(meshRuntime, {
    primaryNode: {
      routingId: 'bingo-session-node-b'
    }
  });
  const state = new framework.ZLinkActorRuntimeState('player-2');
  state.setRemoteActorPacketTarget({
    routerChannelId: 'bingo.room.route',
    targetNodeRid: 'bingo-play-node-b',
    spotId: 'bingo-play-node-b',
    spotKind: framework.ZLinkSpotKind.Entry
  });
  runtime.setActorManager({
    getState(actorId) {
      assert.equal(actorId, 'player-2');
      return state;
    }
  });
  runtime.routeTransport.requestRawToSpot = async (remoteAddress) => {
    routedTargets.push(`${remoteAddress.routerChannelId}:${remoteAddress.targetNodeRid}:${remoteAddress.spotId}`);
    return [zlink.Message.from(Buffer.from(JSON.stringify({
      ok: true,
      response: { accepted: true },
      actorPacketTarget: {
        routerChannelId: 'bingo.room.route',
        targetNodeRid: 'bingo-play-node-a',
        spotId: 'bingo-room-1',
        spotKind: framework.ZLinkSpotKind.User
      }
    })))];
  };
  runtime.streamBindingRuntime.sendLocalBoundSessionResponse = () => true;

  const actor = {
    actorId: 'player-2',
    ref: {
      nodeRid: 'bingo-play-node-b',
      actorId: 'player-2',
      objectGeneration: 1n,
      meshName: 'bingo.room.route'
    }
  };
  const header = {
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 1n,
    name: 'MatchBingoReq',
    metadata: { values: new Map() }
  };
  const payload = zlink.Message.from(Buffer.from(JSON.stringify({ value: 'ping' })));

  await runtimeRelay.actorPackets.relayRemoteActorPacket(actor, header, payload);
  await runtimeRelay.actorPackets.relayRemoteActorPacket(
    actor,
    { ...header, requestSeq: 2n, name: 'SubmitBingoCardReq' },
    payload
  );

  payload.close();
  assert.deepEqual(routedTargets, [
    'bingo.room.route:bingo-play-node-b:bingo-play-node-b',
    'bingo.room.route:bingo-play-node-a:bingo-room-1'
  ]);
  assert.deepEqual({
    routerChannelId: state.remoteActorPacketTarget.routerChannelId,
    targetNodeRid: String(state.remoteActorPacketTarget.targetNodeRid),
    spotId: String(state.remoteActorPacketTarget.spotId),
    spotKind: state.remoteActorPacketTarget.spotKind
  }, {
    routerChannelId: 'bingo.room.route',
    targetNodeRid: 'bingo-play-node-a',
    spotId: 'bingo-room-1',
    spotKind: framework.ZLinkSpotKind.User
  });
});
