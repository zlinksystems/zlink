'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const telemetry = require('./helpers/telemetry-log-capture');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const protobuf = require('protobufjs');
const framework = require('../../packages/framework/dist/internal');
const nestjs = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const {
  ZLinkChannelDispatchServices
} = require('../../packages/framework/dist/runtime/channels/channel-dispatch-services');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const {
  ZLinkSourceSpotRouter
} = require('../../packages/framework/dist/runtime/channels/source-spot-router');
const {
  ZLinkSpotRouteDispatchStrategy
} = require('../../packages/framework/dist/runtime/channels/spot-route-dispatch-strategy');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const { waitForClientServerStatus } = require('./helpers/client-server-readiness');

const Kept = protobuf
  .parse('syntax = "proto3"; message Kept { repeated uint32 ids = 1; }')
  .root.lookupType('Kept').ctor;
const refusal = /does not accept Protobuf message 'Kept'/;
const NORMAL = { messageFlow: 'normal', sampleRate: 1, includeMessageSizes: false };
// What a packet's receiver records. An outbound failure may leave none of the others.
const INBOUND_PHASES = new Set(['received', 'admitted', 'dispatched', 'completed', 'replied']);

/** A value whose class names the packet and whose field JSON refuses. */
function refused(packetName) {
  const Type = {
    [packetName]: class {
      constructor() {
        this.body = new Kept({ ids: [1] });
      }
    }
  }[packetName];
  return new Type();
}

async function failureOf(call) {
  try {
    await call();
  } catch (error) {
    return error;
  }
  return assert.fail('the call must fail');
}

async function until(read, description) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (await read()) return;
    await wait(5);
  }
  assert.fail(description);
}

async function recorded(packetName) {
  await telemetry.observed();
  return {
    failures: telemetry.records.filter((record) => record.eventId === 'zlink.dispatch_error'),
    outboundPhases: telemetry.records
      .filter((record) => record.packetName === packetName)
      .map((record) => record.phase)
      .filter((phase) => phase !== undefined && !INBOUND_PHASES.has(phase))
  };
}

test.after(() => telemetry.close());

let rowNumber = 0;

/** One failed call: the caller's own failure, one `encode_error` and no message-flow record. */
async function assertRecordedOnce(row) {
  const packetName = row.packetName ?? `Refused${++rowNumber}`;
  await telemetry.observed();
  telemetry.reset();
  const error = await failureOf(() => row.call(refused(packetName)));
  assert.ok(error instanceof TypeError, String(error));
  assert.match(error.message, refusal);

  const { failures, outboundPhases } = await recorded(packetName);
  assert.equal(failures.length, 1, JSON.stringify(failures));
  const [failure] = failures;
  assert.deepEqual(
    [failure.reason, failure.action, failure.outcome, failure.packetName],
    ['encode_error', 'fail_caller', 'failed', packetName]
  );
  assert.equal(failure.phase, undefined);
  assert.match(failure.errorMessage, refusal);
  assert.ok(failure.flowId, 'the record carries the flow of the message');
  for (const [name, value] of Object.entries(row.expected)) {
    assert.equal(failure[name], value, name);
  }
  if (row.correlated) assert.ok(failure.correlationId, 'correlationId');
  assert.deepEqual(outboundPhases, []);
}

/** A reply that cannot be encoded is the handler's failure, not an `encode_error`. */
async function assertHandlerFailure(request) {
  await telemetry.observed();
  telemetry.reset();
  await failureOf(request);
  await telemetry.observed();
  const failures = telemetry.records.filter((record) => record.eventId === 'zlink.dispatch_error');
  assert.ok(
    failures.some((record) => refusal.test(record.errorMessage)),
    JSON.stringify(failures)
  );
  for (const record of failures) assert.equal(record.reason, 'handler_exception');
}

async function startHost(t) {
  const mesh = `encode-failure-${randomUUID()}`;
  const actions = new Map();
  const services = {};

  /** Runs the row inside a handler and hands its failure back to the test. */
  async function runAction(key, owner) {
    const action = actions.get(key);
    actions.delete(key);
    action.settle(await failureOf(() => action.run(owner)));
  }
  function inside(trigger) {
    return (run) => async (message) => {
      const key = randomUUID();
      const outcome = new Promise((settle) => {
        actions.set(key, { settle, run: (owner) => run(owner, message) });
      });
      await trigger(key);
      throw await outcome;
    };
  }

  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      return new Player(context);
    }
  }
  class Entry {
    onCreateActor() {
      return { accepted: true };
    }
  }
  class Room {}
  class InstanceRoom {}
  class RunOnActorHandler {
    async handle(_entry, actor, _context, message) {
      await runAction(message.key, actor);
      return { done: true };
    }
  }
  class ActorReplyHandler {
    handle() {
      return refused('ActorReplyBody');
    }
  }
  class SpotReplyHandler {
    handle() {
      return refused('SpotReplyBody');
    }
  }
  class ForwardHandler {
    async handle() {
      await services.route.sendToNode(mesh, services.nodeRid, refused('Forwarded')).submit();
    }
  }
  class TouchHandler {
    handle() {}
  }
  class SessionFactory {
    create(context) {
      return {
        context,
        async onDispatch(dispatch, payload) {
          const message = payload.decode();
          if (dispatch.packetName === 'Bind') {
            await context.actors.bind(await services.actors.find('alice'));
          } else if (dispatch.packetName === 'SessionReply') {
            await context.client.reply(refused('SessionReplyBody')).submit();
            return;
          } else {
            await runAction(message.key, { context, dispatch });
          }
          if (dispatch.canReply) await context.client.reply({ done: true }).submit();
        }
      };
    }
  }
  const actorTarget = { entrySpot: () => Entry, actor: () => Player };
  nestjs.zlinkEntrySpotActorRequestHandler({ ...actorTarget, packetName: 'RunOnActor' })(
    RunOnActorHandler
  );
  nestjs.zlinkEntrySpotActorRequestHandler({ ...actorTarget, packetName: 'ActorReply' })(
    ActorReplyHandler
  );
  nestjs.zlinkSpotPacketHandler({ spot: Room, packetName: 'SpotReply' })(SpotReplyHandler);
  nestjs.zlinkSpotPacketHandler({ spot: Room, packetName: 'Forward' })(ForwardHandler);
  nestjs.zlinkSpotPacketHandler({ spot: InstanceRoom, packetName: 'Touch' })(TouchHandler);
  const providers = [
    PlayerFactory,
    Entry,
    Room,
    InstanceRoom,
    RunOnActorHandler,
    ActorReplyHandler,
    SpotReplyHandler,
    ForwardHandler,
    TouchHandler,
    SessionFactory
  ];
  for (const type of providers) Injectable()(type);

  const builder = nestjs
    .zlinkFramework()
    .addLocationStore(createEmptyInMemoryLocationStoreForTesting())
    ;
  builder.configureLocations().pollingIntervalMs(20);
  builder.configureDispatch().messageFlow('normal');
  const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
  route.channel('orders').server();
  route.channel('events').server();
  route
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', PlayerFactory, (factory) => factory.disableRelocation())
    .addSpotFactory('room', Room, (factory) => factory.disableRelocation())
    .addInstanceSpotFactory('instance-room', InstanceRoom, (factory) =>
      factory.disableRelocation()
    );
  builder.addFanoutChannel('news').enablePublisher('tcp://127.0.0.1:0').routingId('news-publisher');
  builder
    .addStreamNode('clients')
    .bind('ws://127.0.0.1:0')
    .enableActorDispatch()
    .registerSession(SessionFactory);

  class App {}
  Module({ imports: [nestjs.ZLinkModule.forRoot(builder.build())], providers })(App);
  const app = await NestFactory.createApplicationContext(App, {
    logger: false,
    abortOnError: false
  });
  let client;
  t.after(async () => {
    await client?.close();
    await app.close();
  });
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  await until(() => runtime.status.isReady, 'the host is not ready');

  services.actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
  services.spots = app.get(nestjs.ZLINK_SPOT_MANAGER);
  services.actor = app.get(nestjs.ZLINK_ACTOR_CLIENT);
  services.spot = app.get(nestjs.ZLINK_SPOT_OUTBOUND);
  services.route = app.get(nestjs.ZLINK_ROUTE_CLIENT);
  services.fanout = app.get(nestjs.ZLINK_FANOUT_CLIENT);
  services.publisher = app.get(nestjs.ZLINK_SPOT_PUBLISHER_CLIENT);
  await services.actors.getOrCreate('alice', 'player').inMesh(mesh).submit();
  await services.spots.getOrCreate('room-1', 'room').inMesh(mesh).submit();
  class Touch {}
  await services.spot
    .requestToSpot('instance-1', new Touch())
    .instanceSpot('instance-room')
    .inMesh(mesh)
    .submit();
  services.nodeRid = String((await services.actors.find('alice')).nodeRid);

  client = connector.zlinkStreamConnectorFactory.create({
    endpoint: runtime.getListenerStatus('stream', 'clients').endpoint,
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  await client.connect();
  await client.request({}).packetName('Bind').submit();
  const boundActor = client.actor('alice');
  class RunOnActor {
    constructor(key) {
      this.key = key;
    }
  }
  return {
    ...services,
    mesh,
    client,
    boundActor,
    insideActor: inside((key) =>
      services.actor.requestToActor('alice', new RunOnActor(key)).submit()
    ),
    insideSession: inside((key) => client.request({ key }).packetName('RunOnSession').submit()),
    insideRelayedSend: inside((key) =>
      boundActor.send({ key }).packetName('RelayedSend').submit()
    ),
    insideRelayedRequest: inside((key) =>
      boundActor.request({ key }).packetName('RelayedRequest').submit()
    )
  };
}

test('each send path of a host records a payload it cannot encode once', async (t) => {
  const host = await startHost(t);
  const { mesh, nodeRid } = host;
  const node = { surface: 'node', meshName: mesh, targetRid: nodeRid };
  const meshChannel = {
    surface: 'channel',
    channelRouteKind: 'route_mesh',
    meshName: mesh,
    channelName: 'orders'
  };
  const userSpot = { surface: 'spot', meshName: mesh, targetRid: nodeRid, spotId: 'room-1' };
  const instanceSpot = {
    surface: 'instance_spot',
    meshName: mesh,
    targetRid: nodeRid,
    instanceSpotType: 'instance-room'
  };
  const actor = { surface: 'actor', meshName: mesh, actorId: 'alice' };
  const routedActor = { ...actor, targetRid: nodeRid };
  const toInstance = (call) => call.instanceSpot('instance-room').inMesh(mesh).submit();
  const encodedLater = (message) => framework.ZLinkMessage.from(message);
  let stream;

  const rows = {
    'RouteMesh node send': {
      call: (message) => host.route.sendToNode(mesh, nodeRid, message).submit(),
      expected: { ...node, messageKind: 'send' }
    },
    'RouteMesh node request': {
      call: (message) => host.route.requestToNode(mesh, nodeRid, message).submit(),
      expected: { ...node, messageKind: 'request' },
      correlated: true
    },
    'RouteMesh channel send': {
      call: (message) => host.route.sendToChannel('orders', message).submit(),
      expected: { ...meshChannel, messageKind: 'send' }
    },
    'RouteMesh channel request': {
      call: (message) => host.route.requestToChannel('orders', message).submit(),
      expected: { ...meshChannel, messageKind: 'request' }
    },
    'Classic fanout publish': {
      call: (message) => host.fanout.publish('news', 'daily', message).submit(),
      expected: {
        surface: 'classic_fanout',
        messageKind: 'send',
        channelName: 'news',
        channelRouteKind: undefined,
        topic: 'daily'
      }
    },
    'Logical Multicast publish': {
      call: (message) => host.publisher.publish(mesh, 'events', 'changed', message).submit(),
      expected: {
        surface: 'spot',
        messageKind: 'send',
        meshName: mesh,
        channelName: 'events',
        channelRouteKind: undefined,
        topic: 'changed'
      }
    },
    'User Spot send': {
      call: (message) => host.spot.sendToSpot('room-1', message).submit(),
      expected: { ...userSpot, messageKind: 'send' }
    },
    'User Spot request': {
      call: (message) => host.spot.requestToSpot('room-1', message).submit(),
      expected: { ...userSpot, messageKind: 'request' }
    },
    'Ready Instance Spot send': {
      call: (message) => toInstance(host.spot.sendToSpot('instance-1', message)),
      expected: { ...instanceSpot, messageKind: 'send', spotId: 'instance-1' }
    },
    'Ready Instance Spot request': {
      call: (message) => toInstance(host.spot.requestToSpot('instance-1', message)),
      expected: { ...instanceSpot, messageKind: 'request', spotId: 'instance-1' }
    },
    'new Instance Spot send': {
      call: (message) => toInstance(host.spot.sendToSpot('instance-2', message)),
      expected: { ...instanceSpot, messageKind: 'send', spotId: 'instance-2' }
    },
    'new Instance Spot request': {
      call: (message) => toInstance(host.spot.requestToSpot('instance-3', message)),
      expected: { ...instanceSpot, messageKind: 'request', spotId: 'instance-3' }
    },
    'Actor send': {
      call: (message) => host.actor.sendToActor('alice', message).submit(),
      expected: { ...routedActor, messageKind: 'send' }
    },
    'Actor request': {
      call: (message) => host.actor.requestToActor('alice', message).submit(),
      expected: { ...routedActor, messageKind: 'request' },
      correlated: true
    },
    'User Spot creation request': {
      call: (message) =>
        host.spots.getOrCreate('room-2', 'room').inMesh(mesh).request(message).submit(),
      expected: { surface: 'spot', messageKind: 'request', meshName: mesh, spotId: 'room-2' }
    },
    'Actor creation request': {
      call: (message) =>
        host.actors.getOrCreate('bob', 'player').inMesh(mesh).request(message).submit(),
      expected: { surface: 'actor', messageKind: 'request', meshName: mesh, actorId: 'bob' }
    },
    'Actor join request': {
      call: host.insideActor((player, message) => player.context.joinSpot('room-1', message).defer()),
      expected: { ...actor, messageKind: 'request', spotId: 'room-1' }
    },
    'Actor entry join request': {
      call: host.insideActor((player, message) => player.context.joinEntrySpot(message).defer()),
      expected: { ...actor, messageKind: 'request' }
    },
    'bound session push': {
      call: host.insideActor((player, message) =>
        player.context.boundSession.send(message).submit()
      ),
      expected: { surface: 'stream', messageKind: 'send', actorId: 'alice' }
    },
    'unreliable bound session push': {
      call: host.insideActor((player, message) =>
        player.context.boundSession.send(message).unreliable(1).submit()
      ),
      expected: { surface: 'stream', messageKind: 'send', actorId: 'alice' }
    },
    'session push': {
      call: host.insideSession(({ context }, message) => {
        stream = context.stream;
        return context.client.send(message).submit();
      }),
      expected: { surface: 'stream', messageKind: 'send' },
      session: true
    },
    'unreliable session push': {
      call: host.insideSession(({ context }, message) =>
        context.client.send(message).unreliable(1).submit()
      ),
      expected: { surface: 'stream', messageKind: 'send' }
    },
    'session push outside a dispatch': {
      call: async (message) => stream.write(encodedLater(message)),
      expected: { surface: 'stream', messageKind: 'send' },
      session: true
    },
    'Session to Actor relay of a new send payload': {
      packetName: 'RelayedSend',
      call: host.insideRelayedSend(({ dispatch }, message) =>
        dispatch.actor.relay(encodedLater(message))
      ),
      expected: { ...routedActor, surface: 'stream', messageKind: 'send' },
      session: true
    },
    'Session to Actor relay of a new request payload': {
      packetName: 'RelayedRequest',
      call: host.insideRelayedRequest(({ dispatch }, message) =>
        dispatch.actor.relay(encodedLater(message))
      ),
      expected: { ...routedActor, surface: 'stream', messageKind: 'request' },
      session: true
    }
  };
  for (const [name, row] of Object.entries(rows)) {
    await t.test(name, async () => {
      if (row.session && stream !== undefined) row.expected.streamSessionId = stream.sessionId;
      await assertRecordedOnce(row);
    });
  }

  await t.test('a handler that lets the failure out keeps its own record', async () => {
    class Forward {}
    await telemetry.observed();
    telemetry.reset();
    await assert.rejects(
      async () => host.spot.requestToSpot('room-1', new Forward()).submit(),
      (error) => error.message === 'The request failed.'
    );
    const { failures } = await recorded('Forwarded');
    assert.deepEqual(
      failures.map((record) => [record.packetName, record.reason]),
      [
        ['Forwarded', 'encode_error'],
        ['Forward', 'handler_exception'],
        // The caller's own terminal record of the refused request.
        ...failures.slice(2).map(() => ['Forward', 'handler_exception'])
      ]
    );
    assert.equal(failures[0].flowId, failures[1].flowId);
  });

  for (const [name, request] of Object.entries({
    'Spot reply': () => host.spot.requestToSpot('room-1', new (class SpotReply {})()).submit(),
    'Actor reply': () => host.actor.requestToActor('alice', new (class ActorReply {})()).submit(),
    'session reply': () => host.client.request({}).packetName('SessionReply').submit()
  })) {
    await t.test(`${name} that cannot be encoded ends as a handler failure`, () =>
      assertHandlerFailure(request)
    );
  }
});

test('ClientServer records a payload that its client cannot encode once', async () => {
  const server = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration({
      channels: {
        work: {
          server: { bind: 'tcp://127.0.0.1:0' },
          requestHandlers: [
            { packetName: 'ChannelReply', handler: { handle: () => refused('ChannelReplyBody') } }
          ]
        }
      }
    })
  });
  await server.start();
  const registration = framework.createFrameworkRegistration({
    dispatch: { diagnostics: NORMAL },
    channels: {
      work: {
        client: { manualConnections: [server.getListenerStatus('clientServer', 'work').endpoint] }
      }
    }
  });
  const client = new framework.ZLinkFrameworkRuntimeHost({ registration });
  try {
    await client.start();
    await waitForClientServerStatus(
      client.clientServerRuntime,
      'work',
      (status) => status.readyTargetCount === 1
    );
    const channel = new framework.DefaultZLinkChannelClient(registration, client.channelTransport);
    const expected = {
      surface: 'channel',
      channelRouteKind: 'client_server',
      channelName: 'work'
    };
    await assertRecordedOnce({
      call: (message) => channel.sendToChannel('work', message).submit(),
      expected: { ...expected, messageKind: 'send' }
    });
    await assertRecordedOnce({
      call: (message) => channel.requestToChannel('work', message).submit(),
      expected: { ...expected, messageKind: 'request' },
      correlated: true
    });
    await assertHandlerFailure(() =>
      channel.requestToChannel('work', new (class ChannelReply {})()).submit()
    );
  } finally {
    await client.stop();
    await server.stop();
  }
});

function reporter(mode) {
  return new ZLinkDispatchErrorReporter({
    diagnostics: { ...NORMAL, messageFlow: mode },
    liveMode: { mode },
    sourceMeshGeneration: 0n
  });
}

test('sends through a router socket record a payload they cannot encode once', async (t) => {
  const registration = framework.createFrameworkRegistration({
    dispatch: { diagnostics: NORMAL }
  });
  const codecs = { serializers: new Map() };
  const sockets = {
    routeRouter: () => ({
      send: () => assert.fail('nothing may be submitted'),
      request: () => assert.fail('nothing may be submitted')
    }),
    routeMemberStatus: () => 'connected'
  };
  const outbound = new ZLinkChannelOutboundOperations(
    sockets,
    codecs,
    new ZLinkChannelDispatchServices(registration)
  );
  const dispatchErrors = reporter('normal');
  const requests = new RequestRuntime();
  t.after(() => requests.close());
  const spotRoutes = new ZLinkSpotRouteDispatchStrategy({
    requests,
    registration,
    sockets,
    codecs,
    spotRouteBridges: new Map(),
    dispatchErrors: () => dispatchErrors
  });
  const sourceRouter = new ZLinkSourceSpotRouter(1000, requests, () => dispatchErrors);
  const target = {
    routerChannelId: 'mesh',
    targetNodeRid: 'peer',
    spotId: 'room',
    spotKind: framework.ZLinkSpotKind.User
  };
  const member = { surface: 'channel', channelName: 'mesh', targetRid: 'peer' };
  const spot = { surface: 'spot', meshName: 'mesh', targetRid: 'peer', spotId: 'room' };
  const rows = {
    'route member send': {
      call: (message) => outbound.routeSubmit('mesh', 'peer', undefined, message),
      expected: { ...member, messageKind: 'send' }
    },
    'route member request': {
      call: (message) => outbound.routeRequest('mesh', 'peer', undefined, message, 1000),
      expected: { ...member, messageKind: 'request' },
      correlated: true
    },
    'routed Spot send': {
      call: (message) => spotRoutes.routeSendToSpot(target, undefined, message),
      expected: { ...spot, messageKind: 'send' }
    },
    'routed Spot request': {
      call: (message) => spotRoutes.routeRequestToSpot(target, undefined, message, 1000),
      expected: { ...spot, messageKind: 'request' }
    },
    'source Spot send': {
      call: (message) => sourceRouter.send({}, target, undefined, message),
      expected: { ...spot, messageKind: 'send' }
    },
    'source Spot request': {
      call: (message) => sourceRouter.request({}, target, undefined, message, 1000),
      expected: { ...spot, messageKind: 'request' }
    }
  };
  for (const [name, row] of Object.entries(rows)) {
    await t.test(name, () => assertRecordedOnce(row));
  }
});

test('a codec error that the Spot path wraps for its caller is recorded once', async (t) => {
  const thrown = new Error('codec refused the value');
  const codecs = {
    serializers: new Map([
      [
        'application/x-refusing',
        {
          serialize() {
            throw thrown;
          },
          deserialize() {}
        }
      ]
    ])
  };
  const dispatchErrors = reporter('normal');
  const target = {
    routerChannelId: 'mesh',
    targetNodeRid: 'peer',
    spotId: 'room',
    spotKind: framework.ZLinkSpotKind.User
  };
  const node = { entrySpot: () => assert.fail('nothing may be submitted') };
  const requests = new RequestRuntime();
  t.after(() => requests.close());
  const routed = new framework.ZLinkRuntimeRouteTransport(
    () => undefined,
    undefined,
    () => ({ meshNode: () => node, meshCompletionTable: () => undefined }),
    codecs,
    undefined,
    undefined,
    undefined,
    () => true,
    () => dispatchErrors,
    requests
  );
  const address = new framework.ZLinkHostSpotAddressTransport({
    requests,
    resolver: () => ({ resolve: async () => target }),
    routed,
    meshNames: () => ['mesh'],
    meshNode: () => node,
    completions: () => undefined,
    defaultRequestTimeoutMs: 1000,
    dispatchErrors
  });
  class Order {}
  for (const operation of ['sendToSpotAddress', 'requestToSpotAddress']) {
    await telemetry.observed();
    telemetry.reset();
    const error = await failureOf(() => address[operation]('room', new Order(), {}));
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.InternalFailure);
    assert.equal(error.cause, thrown);
    const { failures, outboundPhases } = await recorded('Order');
    assert.deepEqual(
      failures.map((record) => [record.reason, record.surface, record.errorMessage]),
      [['encode_error', 'spot', thrown.message]]
    );
    assert.deepEqual(outboundPhases, []);
  }
});

/** Requests over peers that never answer, by the path that records their `sent`. */
function heldPaths(t, codecs) {
  const requests = new RequestRuntime();
  t.after(() => requests.close());
  const dispatchErrors = reporter('normal');
  const registration = framework.createFrameworkRegistration({
    dispatch: { diagnostics: NORMAL }
  });
  const sockets = {
    clientDealerForOutbound: () => ({
      submitRequest: () => ({ result: SubmitResult.Ok, reply: new Promise(() => {}) })
    }),
    routeRouter: () => ({ send() {}, request() {} }),
    routeMemberStatus: () => 'connected'
  };
  const outbound = new ZLinkChannelOutboundOperations(
    sockets,
    codecs,
    new ZLinkChannelDispatchServices(registration)
  );
  const spotRoutes = new ZLinkSpotRouteDispatchStrategy({
    requests,
    registration,
    sockets,
    codecs,
    spotRouteBridges: new Map(),
    dispatchErrors: () => dispatchErrors
  });
  const node = { requestToNode: () => 1n, requestInstanceSpot: () => 1n };
  const completions = { submit: (start) => void start({}) };
  const route = (meshNode) =>
    new framework.ZLinkRuntimeRouteTransport(
      () => spotRoutes,
      undefined,
      () => ({ meshNode, meshCompletionTable: () => completions }),
      codecs,
      undefined,
      undefined,
      undefined,
      () => true,
      () => dispatchErrors,
      requests
    );
  const target = {
    routerChannelId: 'mesh',
    targetNodeRid: 'peer',
    targetNodeGeneration: 1n,
    targetSpotGeneration: 1n,
    targetOwnerId: 'owner',
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    authorityStoreVersion: '1'
  };
  const addressed = (routed, spot) =>
    new framework.ZLinkHostSpotAddressTransport({
      requests,
      resolver: () => ({ resolve: async () => ({ ...target, ...spot }) }),
      routed,
      meshNames: () => ['mesh'],
      meshNode: () => node,
      completions: () => completions,
      defaultRequestTimeoutMs: 5000,
      dispatchErrors
    });
  const nodes = route(() => node);
  const instances = addressed(nodes, {
    spotId: 'instance',
    spotKind: framework.ZLinkSpotKind.Instance,
    stableType: 'instance-room'
  });
  const instanceCall = { instanceSpot: true, instanceSpotType: 'instance-room' };
  const routedSpots = addressed(
    route(() => undefined),
    { spotId: 'room', spotKind: framework.ZLinkSpotKind.User }
  );
  return {
    clientServer: (message, signal) =>
      outbound.requestResult('work', 'Held', message, 5000, signal).pending,
    routeMember: (message, signal) =>
      outbound.routeRequest('mesh', 'peer', 'Held', message, 5000, signal),
    node: (message, signal) => nodes.request('mesh', 'peer', 'Held', message, 5000, signal).pending,
    instance: (message, signal) =>
      instances.requestToSpotAddress('instance', message, { ...instanceCall, signal }),
    instanceSend: (message) => instances.sendToSpotAddress('instance', message, instanceCall),
    routedSpot: (message, signal) => routedSpots.requestToSpotAddress('room', message, { signal }),
    routedSpotSend: (message) => routedSpots.sendToSpotAddress('room', message, {})
  };
}

class Held {}

test('an encode error reused as an abort reason hides no other record', async (t) => {
  const paths = heldPaths(t, { serializers: new Map() });
  async function recordsOf(path, reason, beforeStart) {
    await telemetry.observed();
    telemetry.reset();
    const controller = new AbortController();
    if (beforeStart) controller.abort(reason);
    const failure = failureOf(() => paths[path](new Held(), controller.signal));
    if (!beforeStart) {
      await until(async () => {
        await telemetry.observed();
        return telemetry.records.some((record) => record.phase === 'sent');
      }, `${path} sent nothing`);
      controller.abort(reason);
    }
    await failure;
    await wait(5);
    await telemetry.observed();
    return telemetry.records.map((record) =>
      [record.eventId, record.phase, record.outcome, record.reason, record.action].join(' ')
    );
  }
  for (const [path, afterSent, beforeStart] of [
    ['clientServer', 2, 1],
    ['routeMember', 2, 1],
    ['node', 2, 0],
    ['instance', 2, undefined]
  ]) {
    await t.test(path, async () => {
      const encodeError = await failureOf(() => paths[path](refused('Earlier')));
      assert.match(encodeError.message, refusal);
      for (const [started, count] of [
        [false, afterSent],
        [true, beforeStart]
      ]) {
        const expected = await recordsOf(path, new TypeError('no longer needed'), started);
        if (count !== undefined) assert.equal(expected.length, count, JSON.stringify(expected));
        assert.deepEqual(await recordsOf(path, encodeError, started), expected);
      }
    });
  }
});

test('a codec that throws a value other than an object is recorded once', async (t) => {
  const thrown = 'codec refused the value';
  const paths = heldPaths(t, {
    serializers: new Map([
      [
        'application/x-refusing',
        {
          serialize() {
            throw thrown;
          },
          deserialize() {}
        }
      ]
    ])
  });
  for (const [path, call] of Object.entries(paths)) {
    await t.test(path, async () => {
      await telemetry.observed();
      telemetry.reset();
      const error = await failureOf(() => call(new Held()));
      assert.ok(error === thrown || error.cause === thrown, String(error));
      await telemetry.observed();
      assert.deepEqual(
        telemetry.records.map((record) => [record.eventId, record.reason, record.packetName]),
        [['zlink.dispatch_error', 'encode_error', 'Held']]
      );
    });
  }
});

test('the diagnostics mode decides what an encode failure records', async () => {
  for (const [mode, count] of [
    ['off', 0],
    ['errors', 1],
    ['normal', 1]
  ]) {
    await telemetry.observed();
    telemetry.reset();
    const router = new ZLinkSourceSpotRouter(1000, new RequestRuntime(), () => reporter(mode));
    const target = { routerChannelId: 'mesh', targetNodeRid: 'peer', spotId: 'room' };
    const error = await failureOf(() => router.send({}, target, undefined, refused('Quiet')));
    assert.match(error.message, refusal);
    const { failures } = await recorded('Quiet');
    assert.equal(failures.length, count, mode);
    if (mode === 'errors') assert.equal(failures[0].flowId, undefined);
  }
});
