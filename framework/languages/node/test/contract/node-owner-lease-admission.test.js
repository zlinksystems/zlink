const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const { createRelayMeshHost } = require('./fixtures/relay-host');
'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { channelErrorCodeName } = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const { ZLinkSpotActivation } = require('../../packages/framework/dist/runtime/spots/spot-activation-state');
const { ZLinkSubmitStatus } = require('../../packages/framework/dist/runtime/messaging/submission-result');

function scenario(t, ownerUsable) {
  const registration = framework.createFrameworkRegistrationWithBuilder(builder => {
    builder.addLocationStore(createEmptyInMemoryLocationStoreForTesting());
    builder.addRouteMesh('mesh').objects().server();
  });
  const { host, admission, relay, meshRuntime } = createRelayMeshHost({ registration });
  admission.register('mesh');
  let ownerReads = 0;
  let dispatched = 0;
  const wakes = new Set();
  host.locationOwner.runtime = {
    get ownerAdmissionOpen() { ownerReads++; return ownerUsable; },
    get boundExecutionUsable() { return ownerUsable; },
    executionAllowed() { ownerReads++; return ownerUsable; },
    executionDecision(_owner, wake) {
      if (ownerUsable) return 'allowed';
      if (wake !== undefined) wakes.add(wake);
      return 'paused';
    },
    executionFailure() { return framework.createInternalFrameworkException(framework.ZLinkFrameworkInternalErrorKind.RequestTargetNotFound, 'Actor execution was lost.'); }
  };
  const dispatch = () => { dispatched++; };
  const dispatchAdmitted = (...args) => args.at(-1)(dispatch);
  host.channelRuntime = {
    dispatchMeshRoute: dispatchAdmitted,
    dispatchMeshChannel: dispatchAdmitted,
    canDispatchLocalMeshRoute: () => true,
    dispatchLocalMeshRoute: dispatch
  };
  const spotManager = { dispatchMeshActor: dispatchAdmitted, dispatchMeshInstance: dispatchAdmitted };
  host.setSpotManager(spotManager);
  t.mock.method(host.serviceRelocation, 'tryHandleControl', () => false);
  t.mock.method(host, 'dispatchMeshSpotRecord', dispatchAdmitted);
  return { host, admission, relay, meshRuntime, spotManager, ownerReads: () => ownerReads, dispatched: () => dispatched, setOwnerUsable: value => { ownerUsable = value; if (value) { const pending = [...wakes]; wakes.clear(); pending.forEach(wake => wake()); } } };
}

const directKinds = ['NodeSend', 'NodeRequest', 'ChannelSend', 'ChannelRequest'];
for (const kind of directKinds) {
  for (const ownerUsable of [true, false]) {
    test(`${kind} dispatch does not query Location owner (usable=${ownerUsable})`, async t => {
      const s = scenario(t, ownerUsable);
      for (let index = 0; index < 4; index++) {
        await s.host.dispatchMeshRecord(() => 'remote', 'mesh', {}, {
          kind: framework.ReceiveKind[kind], domain: framework.ReadyDomain.Application, parts: []
        });
      }
      assert.equal(s.dispatched(), 4);
      assert.equal(s.ownerReads(), 0);
      assert.equal(s.admission.pending('mesh'), 0);
      s.admission.seal('mesh');
      await assert.rejects(s.host.dispatchMeshRecord(() => 'remote', 'mesh', {}, {
        kind: framework.ReceiveKind[kind], domain: framework.ReadyDomain.Application, parts: []
      }), /admission is closed/u);
      assert.equal(s.dispatched(), 4);
      assert.equal(s.ownerReads(), 0);
    });
  }
}

for (const kind of ['ActorSend', 'ActorRequest', 'SpotSend', 'SpotRequest', 'SpotMulticast', 'InstanceSpotActivation']) {
  test(`${kind} dispatch still requires Location owner`, async t => {
    const s = scenario(t, false);
    await assert.rejects(s.host.dispatchMeshRecord(() => 'remote', 'mesh', {}, {
      kind: framework.ReceiveKind[kind], domain: framework.ReadyDomain.Application, parts: []
    }), /admission is closed/u);
    assert.equal(s.dispatched(), 0);
    if (kind === 'InstanceSpotActivation') assert(s.ownerReads() > 0);
    else assert.equal(s.ownerReads(), 0);
    assert.equal(s.admission.pending('mesh'), 0);
  });
}

test('infrastructure Node dispatch remains independent of owner admission and mesh seal', async t => {
  const s = scenario(t, false);
  s.admission.seal('mesh');
  await s.host.dispatchMeshRecord(() => 'remote', 'mesh', {}, {
    kind: framework.ReceiveKind.NodeSend, domain: framework.ReadyDomain.Infrastructure, parts: []
  });
  assert.equal(s.dispatched(), 1);
  assert.equal(s.ownerReads(), 0);
});

test('local Node submit skips Location owner and still obeys mesh seal', async t => {
  const s = scenario(t, false);
  const tasks = [];
  s.host.executionState = {
    abortController: new AbortController(),
    taskRunner: { runDetached: (_name, task) => tasks.push(task) }
  };
  let released = 0;
  t.mock.method(s.host.applicationJobQueue, 'acquire', async () => ({
    markApplicationQueued() {},
    releaseAfterInternalProcessing() { released++; }
  }));
  assert.equal(s.host.submitLocalMeshRoute('mesh', 'source', []).status,
    ZLinkSubmitStatus.Submitted);
  assert.equal(s.admission.pending('mesh'), 1);
  await tasks.shift()();
  assert.equal(s.dispatched(), 1);
  assert.equal(released, 1);
  assert.equal(s.admission.pending('mesh'), 0);
  assert.equal(s.ownerReads(), 0);
  s.admission.seal('mesh');
  assert.equal(s.host.submitLocalMeshRoute('mesh', 'source', []).status,
    ZLinkSubmitStatus.Shutdown);
  assert.equal(tasks.length, 0);
  assert.equal(s.ownerReads(), 0);
});

const relayWire = require('../../packages/framework/dist/runtime/actors/actor-packet-relay-wire');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');

const { ZLinkActorPacketKind, ZLinkSpotActorHandlerRegistryRuntime } = require('../../packages/framework/dist/runtime/actors/spot-actor-dispatch');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');

async function actorEndpoint(t, s, entry) {
  let actorCalls = 0;
  class Actor { constructor() { this.context = { actorId: 'actor' }; } }
  class Spot {}
  class Handler { async handle() { actorCalls++; return 'reply'; } }
  const actor = new Actor();
  let activation;
  let dispatch;
  let execute;
  let observeAdmission;
  let admissionExecutor;
  let admissionMethod;
  if (entry) {
    const options = s.host.createSpotNodeRuntimeOptions(undefined,
      s.host.createDispatchErrorReporter(s.host.runtimeOrPreStartErrorSink));
    const manager = new framework.ZLinkSpotNodeRuntimeManager({
      ...options,
      entryActorRuntime: { resolveActor: () => actor }
    });
    const nativeSpot = { routingId: 'entry', setDispatchHandler() {}, async dispose() {} };
    await manager.initializeEntrySpot('mesh', {
      entrySpot: () => nativeSpot,
      status: () => ({ routingId: 'node', lifecycleGeneration: 1n })
    }, {
      entrySpotType: Spot,
      entrySpotActorRequestHandlers: [{ entrySpotType: Spot, actorType: Actor, handlerType: Handler, packetName: 'Probe' }]
    });
    activation = manager.entryActivations.get('mesh');
    t.after(() => activation.dispose());
    dispatch = (origin, _actorId, parts, returnResponse) => activation.dispatchActorPacket({ origin, actorId: 'actor', parts, returnResponse });
    execute = operation => activation.executeActor('actor', operation);
    admissionExecutor = activation.spotSerialExecutor;
    admissionMethod = 'executeActor';
  } else {
    const registry = new ZLinkSpotActorHandlerRegistryRuntime();
    registry.addPacket({ kind: ZLinkActorPacketKind.Request, packetName: 'Probe', actorType: Actor, handlerType: Handler });
    const serial = new framework.ZLinkSpotSerialTurnExecutor(true, 'actor');
    const barrier = new framework.ZLinkExecutionBarrier();
    barrier.setExecutionPolicy(() => s.host.locationOwner.runtime);
    t.after(async () => { serial.closeAdmission(); await serial.whenIdle(); });
    activation = new ZLinkSpotActivation({
      meshName: 'mesh',
      spotId: 'room',
      domain: {
        kind: 'user',
        executionMode: framework.ZLinkUserSpotExecutionMode.SpotWide,
        relocationCoordinationMode: framework.ZLinkSpotRelocationCoordinationMode.FrameworkManaged
      },
      spotType: Spot,
      spot: { context: { meshName: 'mesh' } },
      serial,
      executionBarrier: barrier,
      timers: {},
      actorHandlers: registry,
      handlers: {}
    });
    activation.commitActorJoin(actor);
    const coordinator = new framework.ZLinkSpotActorAdmissionCoordinator({ admission: s.admission });
    dispatch = (...args) => coordinator.dispatchActorPacketDirect(args[0], activation, ...args.slice(1));
    execute = operation => activation.executeActor('actor', operation);
    admissionExecutor = activation;
    admissionMethod = 'executeActor';
  }
  const admit = admissionExecutor[admissionMethod].bind(admissionExecutor);
  t.mock.method(admissionExecutor, admissionMethod, (...args) => {
    const pending = admit(...args);
    observeAdmission?.();
    observeAdmission = undefined;
    return pending;
  });
  return { activation, dispatch, execute, actorCalls: () => actorCalls,
    nextAdmission: () => new Promise(resolve => { observeAdmission = resolve; }) };
}

function actorParts() {
  return [new ZLinkBufferMessage(protocol.encodeStreamHeader({
    kind: protocol.ZLinkStreamMessageKind.Request,
    codec: protocol.ZLinkStreamCodec.Json,
    flags: protocol.ZLinkStreamHeaderFlags.HasRequestSeq,
    requestSeq: 1n,
    name: 'Probe',
    metadata: new Map()
  })), new ZLinkBufferMessage(Buffer.from('{}'))];
}

for (const entry of [true, false]) {
  for (const ownerUsable of [true, false]) {
    test(`Node Actor relay checks owner at actual callback (entry=${entry}, usable=${ownerUsable})`, async t => {
      const s = scenario(t, ownerUsable);
      const endpoint = await actorEndpoint(t, s, entry);
      const spotManager = new DefaultZLinkSpotManager({
        admission: s.admission,
        detachedTaskRunner: {},
        dispatchEntryActorDelivery: ({ origin, actorId, parts, returnResponse }) =>
          endpoint.dispatch(origin, actorId, parts, returnResponse)
      });
      if (!entry) spotManager.activations.register(endpoint.activation);
      s.host.setSpotManager(spotManager);
      const parts = actorParts();
      let reply;
      let replies = 0;
      try {
        await s.host.dispatchMeshRecord(() => 'remote', 'mesh', {
          spotId: entry ? null : 'room',
          actor: { actorId: 'actor', nodeRid: 'node', generation: 1n }
        }, {
          kind: framework.ReceiveKind.ActorRequest,
          domain: framework.ReadyDomain.Application,
          sourceNodeRid: 'source',
          sourceBindingGeneration: 0n,
          parts,
          reply(parts) {
            replies++;
            reply = protocol.tryDecodeStreamFrame(parts[0]);
            return SubmitResult.Ok;
          }
        });
      } finally {
        parts.forEach(part => part.close());
      }
      assert.equal(replies, 1);
      assert.equal(
        protocol.decodeStreamHeader(reply.header).kind,
        ownerUsable ? protocol.ZLinkStreamMessageKind.Response : protocol.ZLinkStreamMessageKind.Error
      );
      assert.equal(endpoint.actorCalls(), ownerUsable ? 1 : 0);
      assert.equal(s.ownerReads(), ownerUsable ? 1 : 0);
      if (!ownerUsable) {
        assert.equal(
          JSON.parse(Buffer.from(reply.payload).toString()).code,
          channelErrorCodeName(require('../../packages/framework/dist').ZLinkFrameworkErrorKind.ShuttingDown)
        );
      }
      assert.equal(s.admission.pending('mesh'), 0);
    });
  }
  for (const closeOwner of [true, false]) {
    test(`accepted Actor callback rechecks owner without reopening mesh admission (entry=${entry}, closeOwner=${closeOwner})`, async t => {
      const s = scenario(t, true);
      const endpoint = await actorEndpoint(t, s, entry);
      let release;
      let entered;
      const started = new Promise(resolve => { entered = resolve; });
      const held = new Promise(resolve => { release = resolve; });
      const holding = endpoint.execute(async () => { entered(); await held; });
      let parts;
      let pending;
      try {
        await started;
        parts = actorParts();
        const queued = endpoint.nextAdmission();
        pending = endpoint.dispatch('local', 'actor', parts, true);
        await queued;
        assert.equal(endpoint.actorCalls(), 0);
        if (closeOwner) s.setOwnerUsable(false);
        else s.admission.seal('mesh');
        release();
        if (closeOwner) {
          await new Promise(resolve => setImmediate(resolve));
          assert.equal(endpoint.actorCalls(), 0);
          s.setOwnerUsable(true);
        }
        assert.equal(await pending, 'reply');
        assert.equal(endpoint.actorCalls(), 1);
        assert.equal(s.ownerReads(), 1);
      } finally {
        release();
        await holding;
        if (pending !== undefined) await Promise.allSettled([pending]);
        parts?.forEach(part => part.close());
      }
    });
  }
}

test('ActorBinding acknowledgement stays independent of owner lease', async t => {
  const s = scenario(t, false);
  const actor = { actorId: 'actor', nodeRid: 'node', generation: 1n };
  const state = {
    nativeActorRef: actor,
    meshName: 'mesh',
    locationGeneration: 3n,
    installBoundSessionBinding(binding) { this.boundSession = binding; }
  };
  s.host.setActorManager({ getState: () => state });
  s.meshRuntime.meshNode = () => ({ status: () => ({ routingId: 'node', lifecycleGeneration: 2n }) });
  t.mock.method(s.relay.boundSessions, 'resolveRemoteBoundSessionTarget', () => ({
    routerChannelId: 'mesh', targetNodeRid: 'source', spotId: 'entry'
  }));
  let acknowledgements = 0;
  await s.host.dispatchMeshRecord(() => 'remote', 'mesh', {}, {
    kind: framework.ReceiveKind.ActorBinding,
    kindData: {
      kind: 'actorBinding',
      transition: 'active',
      actor,
      actorNodeGeneration: 2n,
      authorityOwnerGeneration: 3n,
      ownerLeaseGeneration: 4n,
      sessionNodeRid: 'source',
      sessionRid: 'session',
      sessionOwnerNodeGeneration: 5n,
      sessionOwnerId: 'owner',
      sessionOwnerLeaseGeneration: 6n,
      bindingGeneration: 7n
    },
    reply(parts) {
      assert.equal(parts.length, 0);
      acknowledgements++;
      return SubmitResult.Ok;
    },
    replyFailure() {
      assert.fail('ActorBinding acknowledgement failed');
    }
  });
  assert.equal(acknowledgements, 1);
  assert.equal(state.boundSession.bindingGeneration, 7n);
  assert.equal(s.ownerReads(), 0);
});

test('ActorSend disconnect cleanup survives expired owner and mesh seal', async t => {
  const s = scenario(t, false);
  s.admission.seal('mesh');
  let disconnects = 0;
  s.host.setSpotManager(new DefaultZLinkSpotManager({
    detachedTaskRunner: {},
    dispatchEntryActorDelivery: async () => { disconnects++; }
  }));
  const parts = [
    new ZLinkBufferMessage(protocol.encodeStreamHeader({
      kind: protocol.ZLinkStreamMessageKind.Send,
      codec: protocol.ZLinkStreamCodec.Raw,
      flags: protocol.ZLinkStreamHeaderFlags.None,
      name: relayWire.ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET,
      metadata: new Map()
    })),
    new ZLinkBufferMessage(Buffer.alloc(0))
  ];
  try {
    await s.host.dispatchMeshRecord(() => 'remote', 'mesh', {
      spotId: null,
      actor: { actorId: 'actor', nodeRid: 'node', generation: 1n }
    }, {
      kind: framework.ReceiveKind.ActorSend,
      domain: framework.ReadyDomain.Application,
      sourceNodeRid: 'source',
      sourceBindingGeneration: 0n,
      parts,
      reply() { assert.fail('ActorSend disconnect emitted a reply'); }
    });
    assert.equal(disconnects, 1);
    assert.equal(s.ownerReads(), 0);
  } finally {
    parts.forEach(part => part.close());
  }
});
