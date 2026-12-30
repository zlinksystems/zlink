'use strict';

// Relocation flow §4.4: a message that reaches the target around its commit runs once at the target.

const assert = require('node:assert/strict');
const { inspect } = require('node:util');
const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait, setImmediate: turn } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  encodeChannelEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  encodeInstanceSpotHeader,
  encodeSpotHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  instanceRouteFromAuthority
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  encodeStreamHeader,
  streamCodecForContentType,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const deferred = require('./helpers/deferred.cjs');
const telemetry = require('./helpers/telemetry-log-capture');

const { PerActor, SpotWide } = framework.ZLinkUserSpotExecutionMode;
const units = {
  SpotWide: { kind: 'user_spot', mode: SpotWide },
  PerActor: { kind: 'user_spot', mode: PerActor },
  Instance: { kind: 'instance_spot' },
  EntryActor: { kind: 'actor' },
  SpotWideMember: { kind: 'actor', mode: SpotWide },
  PerActorMember: { kind: 'actor', mode: PerActor }
};
const loadRounds = Number(process.env.ZLINK_RELOCATION_LOAD_ROUNDS ?? '1');
const loadStoreReplyMs = Number(process.env.ZLINK_RELOCATION_LOAD_STORE_REPLY_MS ?? '5');

class Step {
  constructor(value) {
    this.value = value;
  }
}
class StepRequest extends Step {}
class Join {}

async function until(read, label, timeoutMs = 15_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const value = await read();
    if (value) return value;
    await wait(2);
  }
  assert.fail(label);
}

const objectMessage = /^(spot|actor|instanceSpot)(Send|Request|Follow)?$/u;
const commandName = (command) =>
  Object.entries(ServiceWireCommand).find(([, value]) => value === command)?.[0] ?? String(command);

/** One relocation from a source host to a target host, an optional next one, and one caller. */
async function startMove(
  t,
  name,
  {
    gated = true,
    holdSeal = false,
    afterRound,
    followMs,
    storeReplyMs = 0,
    onStep,
    deadlineMs = 20_000
  } = {}
) {
  const unit = units[name];
  const mesh = `commit-ingress-${randomUUID()}`;
  const spotId = `room-${randomUUID()}`;
  const actorId = `player-${randomUUID()}`;
  const locationStore = new ZLinkInMemoryProviderLocationStore();
  const steps = [];
  const joined = deferred();
  const committing = deferred();
  const allowCommit = deferred();
  const committed = deferred();
  const publish = deferred();
  const opening = deferred();
  const open = deferred();
  const sealed = deferred();
  const leaveSeal = deferred();
  const running = [];
  let moving;
  const close = async () => {
    for (const gate of [allowCommit, publish, open, leaveSeal]) gate.resolve();
    await moving?.catch(() => {});
    for (const { app } of running.splice(0).reverse()) await app.close();
  };
  if (afterRound === undefined) t.after(close);
  if (!gated) for (const gate of [allowCommit, publish, open]) gate.resolve();

  function serverTypes(host) {
    const record = (value) => {
      if (value === 'throw') throw new Error('handler failed');
      if (value !== '') steps.push(`${host}:${value}`);
      return { host };
    };
    class Player {
      constructor(context) {
        this.context = context;
      }
      onJoinCompleted(result) {
        joined.resolve(result.status);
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
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class Room {
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class InstanceRoom {}
    class SpotStep {
      handle(_spot, packet) {
        record(packet.value);
        return onStep?.(packet.value);
      }
    }
    class SpotStepRequest {
      handle(_spot, packet) {
        return record(packet.value);
      }
    }
    class InstanceStep extends SpotStep {}
    class InstanceStepRequest extends SpotStepRequest {}
    class MemberStep {
      handle(_spot, _actor, _context, packet) {
        record(packet.value);
        return onStep?.(packet.value);
      }
    }
    class MemberStepRequest {
      handle(_spot, _actor, _context, packet) {
        return record(packet.value);
      }
    }
    class EntryStep extends MemberStep {}
    class EntryStepRequest extends MemberStepRequest {}
    class EntryJoin {
      handle(_spot, actor) {
        actor.context.joinSpot(spotId).defer();
        return {};
      }
    }
    const providers = [
      PlayerFactory,
      Entry,
      Room,
      InstanceRoom,
      SpotStep,
      SpotStepRequest,
      InstanceStep,
      InstanceStepRequest,
      MemberStep,
      MemberStepRequest,
      EntryStep,
      EntryStepRequest,
      EntryJoin
    ];
    for (const type of providers) Injectable()(type);
    const spot = () => Room;
    const actor = () => Player;
    const entrySpot = () => Entry;
    nest.zlinkSpotPacketHandler({ spot, packetName: 'Step' })(SpotStep);
    nest.zlinkSpotPacketHandler({ spot, packetName: 'StepRequest' })(SpotStepRequest);
    const instance = () => InstanceRoom;
    nest.zlinkSpotPacketHandler({ spot: instance, packetName: 'Step' })(InstanceStep);
    nest.zlinkSpotPacketHandler({ spot: instance, packetName: 'StepRequest' })(InstanceStepRequest);
    nest.zlinkSpotActorSendHandler({ spot, actor, packetName: 'Step' })(MemberStep);
    nest.zlinkSpotActorRequestHandler({ spot, actor, packetName: 'StepRequest' })(
      MemberStepRequest
    );
    nest.zlinkEntrySpotActorSendHandler({ entrySpot, actor, packetName: 'Step' })(EntryStep);
    nest.zlinkEntrySpotActorRequestHandler({ entrySpot, actor, packetName: 'StepRequest' })(
      EntryStepRequest
    );
    nest.zlinkEntrySpotActorRequestHandler({ entrySpot, actor, packetName: 'Join' })(EntryJoin);
    return { providers, PlayerFactory, Entry, Room, InstanceRoom };
  }

  async function start(host) {
    const builder = nest.zlinkFramework().addLocationStore(locationStore);
    builder.configureDispatch().messageFlow('normal');
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(200)
      .ownerLeaseTtlMs(15_000)
      .ownerLeaseFencingMarginMs(1_100)
      .ownerLeaseRenewTimeoutMs(500);
    if (followMs !== undefined)
      builder.configureLocations().routeCacheMaxAgeMs(0).messageFollowDurationMs(followMs);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').setRoutingIdPrefix(host);
    route.channel(mesh).server();
    let providers = [];
    if (host === 'caller') route.objects().client();
    else {
      const types = serverTypes(host);
      providers = types.providers;
      route
        .objects()
        .server()
        .addEntrySpot(types.Entry, 'player')
        .addActorFactory('player', types.PlayerFactory, (factory) => factory.recreateOnRelocation())
        .addInstanceSpotFactory('instance-room', types.InstanceRoom, (factory) =>
          factory.recreateOnRelocation()
        )
        .addSpotFactory('room', types.Room, (factory) =>
          factory.executionMode(unit.mode ?? SpotWide).recreateOnRelocation()
        );
    }
    class App {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    }).catch((error) => {
      t.diagnostic(`${host} startup: ${inspect(error, { depth: null })}`);
      throw error;
    });
    const runtime = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    running.push({ app });
    const location = runtime.locationOwner.runtime;
    const events = [];
    const detach = location.onOwnerAdmissionChanged((open) => {
      const snapshot = location[inspectRuntime]();
      const right = location.executionRight;
      const reason = open
        ? 'open'
        : snapshot.confirmation
          ? 'rule 4'
          : right.aloneSince !== undefined
            ? 'rule 3'
            : right.lease?.published === false
              ? 'descriptor pending'
              : 'lease unavailable';
      events.push({ at: Date.now(), open, reason, ...snapshot, lastError: location.lastError });
      if (events.length > 8) events.shift();
    });
    t.after(() => {
      detach();
      if (!t.passed) t.diagnostic(`${host} ${inspect(events, { depth: null })}`);
    });
    await until(
      () => framework.ZLinkFrameworkRuntimeState[runtime.status.state] === 'Serving',
      `${host} did not reach Serving`
    );
    const node = runtime.spotNodeRuntime.meshNode(mesh);
    const started = { app, host: runtime, node, rid: String(node.status().routingId), log: [] };
    const ingress = node.stateful.ingress.bind(node.stateful);
    node.stateful.ingress = async (record) => {
      const command = commandName(record.command);
      let result;
      try {
        result = await ingress(record);
      } catch (error) {
        result = String(error);
      }
      started.log.push({ from: record.sourceRoutingId, command, result });
      return result;
    };
    return started;
  }

  const isActor = unit.kind === 'actor';
  const key = encodeAuthorityKey(unit.kind, isActor ? actorId : spotId);
  const source = await start('source');
  if (unit.mode !== undefined)
    await source.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, 'room').inMesh(mesh).submit();
  if (unit.kind === 'instance_spot')
    await source.app
      .get(nest.ZLINK_SPOT_OUTBOUND)
      .requestToSpot(spotId, new StepRequest(''))
      .instanceSpot('instance-room')
      .inMesh(mesh)
      .submit();
  if (isActor) {
    await source.app
      .get(nest.ZLINK_ACTOR_MANAGER)
      .getOrCreate(actorId, 'player')
      .inMesh(mesh)
      .submit();
    if (unit.mode !== undefined) {
      await source.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, new Join())
        .timeout(10_000)
        .submit();
      assert.equal(await joined.promise, 'accepted');
    }
  }
  const target = await start('target');
  const caller = await start('caller');
  const connected = (...hosts) =>
    until(
      () =>
        hosts.every((from) =>
          hosts.every(
            (to) => from === to || from.node.stateful.raw.isPeerRouteReady(to.rid) === true
          )
        ),
      'the hosts are not connected'
    );
  await connected(source, target, caller);

  const targetRuntime = target.host.serviceRelocation;
  const store = targetRuntime.options.locationStore();
  let held = !gated;
  let operations = 7n;
  const holdCommit = async (commit) => {
    if (!held) {
      committing.resolve();
      await allowCommit.promise;
    }
    const result = await commit();
    if (storeReplyMs > 0) await wait(storeReplyMs);
    const current = await store.readAuthority(key);
    if (!held && String(current.allocation.descriptor.rid) === target.rid) {
      held = true;
      const stage = [...targetRuntime.targetStages.values()].find((candidate) =>
        candidate.staging.hidden.has(key.value)
      );
      const openAdmission = stage.owner.openAdmission.bind(stage.owner);
      stage.owner.openAdmission = async (...openArgs) => {
        opening.resolve();
        await open.promise;
        return openAdmission(...openArgs);
      };
      committed.resolve(current);
      await publish.promise;
    }
    return result;
  };
  const commitAggregate = store.commitAggregate.bind(store);
  store.commitAggregate = (...args) => holdCommit(() => commitAggregate(...args));
  const compareExchangeAuthority = store.compareExchangeAuthority.bind(store);
  store.compareExchangeAuthority = (...args) => {
    const exchange = () => compareExchangeAuthority(...args);
    return args[2].kind === 'newOwner' ? holdCommit(exchange) : exchange();
  };

  if (holdSeal) {
    const activation = source.host.spotManager.activations.resolve(mesh, spotId);
    const captureRelocation = activation.captureRelocation.bind(activation);
    activation.captureRelocation = async (signal) => {
      const capture = await captureRelocation(signal);
      sealed.resolve();
      await leaveSeal.promise;
      return capture;
    };
  }

  const move = {
    mesh,
    spotId,
    actorId,
    steps,
    source,
    target,
    caller,
    committing: committing.promise,
    allowCommit: allowCommit.resolve,
    committed: committed.promise,
    publish: publish.resolve,
    opening: opening.promise,
    open: open.resolve,
    sealed: sealed.promise,
    leaveSeal: leaveSeal.resolve,
    close,
    authority: () => store.readAuthority(key),
    send(value) {
      if (isActor)
        return caller.app
          .get(nest.ZLINK_ACTOR_CLIENT)
          .sendToActor(actorId, new Step(value))
          .submit();
      const call = caller.app.get(nest.ZLINK_SPOT_OUTBOUND).sendToSpot(spotId, new Step(value));
      return (
        unit.kind === 'instance_spot' ? call.instanceSpot('instance-room').inMesh(mesh) : call
      ).submit();
    },
    request(value, sender = caller) {
      if (isActor)
        return sender.app
          .get(nest.ZLINK_ACTOR_CLIENT)
          .requestToActor(actorId, new StepRequest(value))
          .timeout(8_000)
          .submit();
      const call = sender.app
        .get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new StepRequest(value));
      return (
        unit.kind === 'instance_spot' ? call.instanceSpot('instance-room').inMesh(mesh) : call
      )
        .timeout(8_000)
        .submit();
    },
    relocate() {
      moving = source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs
      });
      void moving.catch(() => {});
      return moving;
    },
    async relocated() {
      const result = await moving;
      assert.equal(result.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
    },
    /** This request enters the queue of the object behind the messages before it. */
    async complete() {
      await move.relocated();
      await until(() => targetRuntime.targetStages.size === 0, 'the target stage did not end');
      assert.equal((await move.request('')).host, 'target');
    },
    /** Moves the object on from the target host to a host that starts now. */
    async moveOn() {
      const next = await start('next');
      await connected(target, caller, next);
      const result = await target.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 20_000
      });
      assert.equal(result.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
      const stages = next.host.serviceRelocation.targetStages;
      await until(() => stages.size === 0, 'the next target stage did not end');
      assert.equal(String((await move.authority()).allocation.descriptor.rid), next.rid);
      return next;
    },
    /** Keeps the object messages that the source sends to the target until `deliver`. */
    captureRelays() {
      const { raw } = source.node.stateful;
      const captured = deferred();
      const restores = [];
      for (const name of ['sendService', 'sendApplication']) {
        const submit = raw[name].bind(raw);
        raw[name] = async (rid, parts, ...rest) => {
          if (rid !== target.rid) return submit(rid, parts, ...rest);
          const frames = parts.map((part) => {
            if (part instanceof Uint8Array) return Buffer.from(part);
            const bytes = Buffer.alloc(part.byteLength);
            part.writeTo(bytes, 0);
            return bytes;
          });
          if (!objectMessage.test(commandName(decodeRouteMeshIngress(frames, false).command)))
            return submit(rid, parts, ...rest);
          captured.resolve(() => submit(rid, frames, ...rest));
          return true;
        };
        restores.push(() => (raw[name] = submit));
      }
      return captured.promise.then((deliver) => () => {
        for (const restore of restores) restore();
        return deliver();
      });
    },
    /**
     * Sends one message from `from` to `to` under an owner that the test names itself. `pending`
     * makes it a request.
     */
    async sendTo(from, to, owner, hop = 0, value = 'relayed', pending = undefined) {
      const after = to.log.length;
      const request = pending !== undefined;
      const message = request ? new StepRequest(value) : new Step(value);
      const targetNodeGeneration = BigInt(to.node.status().lifecycleGeneration);
      const ownerLeaseGeneration = to.host.serviceRelocation.options.currentOwner().leaseGeneration;
      const { objectGeneration, authorityOwnerGeneration } = owner;
      const operation = { high: 7n, low: operations++ };
      const fence = {
        targetNodeGeneration,
        authorityOwnerGeneration,
        ownerLeaseGeneration,
        storeVersion: owner.storeVersion.value
      };
      if (isActor) {
        const actor = { actorId, nodeRid: to.rid, generation: objectGeneration };
        const header = encodeStreamHeader({
          kind: request ? ZLinkStreamMessageKind.Request : ZLinkStreamMessageKind.Send,
          codec: streamCodecForContentType('application/json'),
          flags: request ? ZLinkStreamHeaderFlags.HasRequestSeq : ZLinkStreamHeaderFlags.None,
          requestSeq: pending?.id,
          name: message.constructor.name,
          metadata: new Map()
        });
        const parts = [Buffer.from(header), Buffer.from(JSON.stringify(message))];
        const payload = {
          packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
          contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
          payload: encodeMultipartPayload(parts)
        };
        const route = { actor, ...fence };
        const relay = { operation, hopCount: hop };
        if (request)
          from.node.stateful.requestToActor(
            actor,
            payload,
            90_000,
            undefined,
            undefined,
            undefined,
            route,
            pending,
            undefined,
            relay
          );
        else await from.node.sendToActor(actor, parts, { routeFence: route, relay });
        return move.received(to, from, after);
      }
      const payload = {
        packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
        contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
        payload: encodeMultipartPayload(
          encodeChannelEnvelopeParts(request ? 1 : 3, mesh, message.constructor.name, message)
        )
      };
      const spot = { spotId, generation: objectGeneration };
      const { stateful } = caller.node;
      // The relay of an Instance send keeps its requester and the whole owner of the source.
      const header =
        unit.kind === 'instance_spot'
          ? encodeInstanceSpotHeader(
              {
                ...instanceRouteFromAuthority(spotId, owner),
                targetNodeRid: to.rid,
                targetNodeGeneration
              },
              stateful.nodeGeneration,
              caller.rid,
              'caller',
              'send',
              { high: 0n, low: 0n },
              undefined,
              undefined,
              false,
              payload
            )
          : encodeSpotHeader(
              request ? 'spotRequest' : 'spotSend',
              'caller',
              { spot, targetNodeRid: to.rid, ...fence },
              pending?.id,
              operation,
              hop,
              payload
            );
      const parts = [header, payload.payload];
      if (request)
        from.node.stateful.submitRequest(
          pending,
          to.rid,
          targetNodeGeneration,
          parts,
          90_000,
          'spotRequest'
        );
      else assert.equal(await from.node.stateful.raw.sendService(to.rid, parts), true);
      return move.received(to, from, after);
    },
    /** Waits for the first message that `to` receives from `from` after `after` records. */
    received: (to, from, after) =>
      until(
        () =>
          to.log
            .slice(after)
            .find((entry) => entry.from === from.rid && objectMessage.test(entry.command)),
        'the message did not arrive'
      ),
    async drops() {
      await telemetry.observed();
      return telemetry.records
        .filter(
          (entry) =>
            entry.eventId === 'zlink.dispatch_error' &&
            (entry.meshName === mesh || entry.channelName === mesh)
        )
        .map(
          (entry) =>
            `${entry.surface}/${entry.reason}/${entry.action}` +
            (entry.surface === 'node' ? `/${JSON.stringify(entry)}` : '')
        );
    }
  };
  return move;
}

async function describe(t, name, move, received, reply) {
  const answer = await Promise.resolve(reply).then(
    (value) => (value === undefined ? 'completed' : JSON.stringify(value)),
    (error) => `${error.name}: ${error.message}`
  );
  t.diagnostic(
    `RESULT ${name} steps=${JSON.stringify(move.steps)} ingress=${received?.command}/${received?.result} ` +
      `caller=${answer} diagnostics=${JSON.stringify(await move.drops())}`
  );
}

function holdObjectTurn(t, move, afterAdmission = false) {
  const { ReceiveKind } = require('../../packages/framework/dist/internal');
  const host = move.source.host;
  const runtime = host.locationOwner.runtime;
  const dispatch = host.dispatchMeshRecord.bind(host);
  const open = t.mock.getter(runtime, 'ownerAdmissionOpen', () => !paused);
  const decision = runtime.executionDecision.bind(runtime);
  const wakes = new Set();
  const objects = new Set();
  const held = deferred();
  let paused = false;
  t.mock.method(runtime, 'executionDecision', (owner, wake) => {
    if ((afterAdmission && owner === undefined) || !paused || decision(owner) === 'lost')
      return decision(owner, wake);
    if (owner === undefined) held.resolve();
    if (wake) {
      wakes.add(wake);
      objects.add(owner);
      held.resolve();
    }
    return 'paused';
  });
  t.mock.method(host, 'dispatchMeshRecord', (...args) => {
    if (
      [
        ReceiveKind.SpotSend,
        ReceiveKind.SpotRequest,
        ReceiveKind.ActorSend,
        ReceiveKind.ActorRequest
      ].includes(args[3].kind)
    ) {
      paused = true;
      host.dispatchMeshRecord.mock.restore();
    }
    return dispatch(...args);
  });
  return {
    held: held.promise,
    release(result) {
      paused = false;
      open.mock.restore();
      if (result)
        runtime.executionDecision.mock.mockImplementation((owner, wake) =>
          objects.has(owner) ? result : decision(owner, wake)
        );
      for (const wake of wakes) wake();
    }
  };
}

for (const end of ['lost', 'local']) {
  test(`SpotWide ${end} follows Location runtime §5`, { timeout: 30_000 }, async (t) => {
    const move = await startMove(t, 'SpotWide');
    const gate = holdObjectTurn(t, move);
    const reply = move.request('held', end === 'local' ? move.source : move.caller);
    void reply.catch(() => {});
    try {
      await gate.held;
      assert.deepEqual(move.steps, []);
    } finally {
      gate.release(end === 'lost' ? 'lost' : undefined);
    }
    if (end === 'lost') {
      await assert.rejects(reply, (error) => {
        return error.kind === framework.ZLinkFrameworkErrorKind.NotFound;
      });
    }
    if (end === 'local') assert.equal((await reply).host, 'source');
    await move.source.host.admission.awaitZero(move.mesh);
    assert.deepEqual(move.steps, end === 'lost' ? [] : ['source:held']);
  });
}

for (const name of ['SpotWide', 'EntryActor', 'SpotWideMember']) {
  test(`${name} shutdown follows Location runtime §5`, { timeout: 30_000 }, async (t) => {
    const move = await startMove(t, name);
    const host = move.source.host;
    const gate = holdObjectTurn(t, move, true);
    try {
      await move.send('held');
      await gate.held;
      const closing = host.shutdown({ deadlineMs: 5_000 });
      await until(() => host.shutdownRequested.signal.aborted, 'shutdown did not start');
      gate.release('lost');
      await host.admission.awaitZero(move.mesh);
      await closing;
      assert.deepEqual(move.steps, []);
    } finally {
      gate.release();
    }
  });
}

for (const name of ['SpotWide', 'EntryActor', 'SpotWideMember']) {
  test(`${name} holds its admission until the handler returns`, { timeout: 30_000 }, async (t) => {
    const began = deferred();
    const finish = deferred();
    const move = await startMove(t, name, {
      onStep: () => {
        began.resolve();
        return finish.promise;
      }
    });
    const gate = move.source.host.admission;
    try {
      await move.send('running');
      await began.promise;
      gate.seal(move.mesh);
      assert.ok(gate.pending(move.mesh) > 0);
    } finally {
      finish.resolve();
    }
    await gate.awaitZero(move.mesh);
    assert.deepEqual(move.steps, ['source:running']);
  });
}

test('SpotWide new work follows Location runtime §5', { timeout: 30_000 }, async (t) => {
  const move = await startMove(t, 'SpotWide');
  assert.equal((await move.request('')).host, 'source');
  const runtime = move.source.host.locationOwner.runtime;
  const gate = t.mock.getter(runtime, 'ownerAdmissionOpen', () => false);
  try {
    const atSource = move.source.log.length;
    await move.send('new');
    const received = await move.received(move.source, move.caller, atSource);
    assert.equal(received.result, 'dropped');
    assert.ok((await move.drops()).some((event) => event.includes('handler_exception/drop')));
    await assert.rejects(move.request('new'), (error) => {
      return error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown;
    });
  } finally {
    gate.mock.restore();
  }
  assert.deepEqual(move.steps, []);
});

for (const [name, request] of [
  ['SpotWide', false],
  ['SpotWide', true],
  ['EntryActor', false],
  ['EntryActor', true],
  ['SpotWideMember', false],
  ['SpotWideMember', true]
]) {
  test(
    `${name} ${request ? 'request' : 'send'} follows Location runtime §5`,
    { timeout: 30_000 },
    async (t) => {
      const move = await startMove(t, name);
      const gate = holdObjectTurn(t, move);
      const reply = request ? move.request('held') : move.send('held');
      void reply.catch(() => {});
      try {
        await gate.held;
        assert.deepEqual(move.steps, []);
      } finally {
        gate.release();
      }
      if (request) assert.equal((await reply).host, 'source');
      else await reply;
      assert.equal((await move.request('')).host, 'source');
      assert.deepEqual(move.steps, ['source:held']);
    }
  );
}

for (const [name, request] of [
  ['SpotWide', false],
  ['SpotWide', true],
  ['PerActor', false],
  ['PerActor', true],
  ['Instance', false],
  ['EntryActor', false],
  ['EntryActor', true],
  ['SpotWideMember', false],
  ['SpotWideMember', true]
])
  test(
    `a ${request ? 'request' : 'send'} that the source holds runs at the target: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name);
      // The caller keeps the route to the source.
      await move.send('warm');
      await until(() => move.steps.length === 1, 'the source did not run the first message');
      move.relocate();
      await move.committing;
      const atSource = move.source.log.length;
      const atTarget = move.target.log.length;
      const reply = request ? move.request('held') : move.send('held');
      void reply.catch(() => {});
      await move.received(move.source, move.caller, atSource);
      move.allowCommit();
      await move.committed;
      const received = await move.received(move.target, move.source, atTarget);
      move.publish();
      move.open();
      await move.complete();
      await describe(t, name, move, received, reply);
      assert.deepEqual(move.steps, ['source:warm', 'target:held']);
      await reply;
    }
  );

for (const [name, request] of [
  ['SpotWide', false],
  ['SpotWide', true],
  ['PerActor', false],
  ['PerActor', true],
  ['Instance', false],
  ['EntryActor', false],
  ['EntryActor', true],
  ['SpotWideMember', false],
  ['SpotWideMember', true],
  ['PerActorMember', false],
  ['PerActorMember', true]
])
  test(
    `a ${request ? 'request' : 'send'} to the committed owner runs at the target: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name);
      move.relocate();
      move.allowCommit();
      await move.committed;
      const atTarget = move.target.log.length;
      // The caller resolves the committed owner.
      const reply = request ? move.request('direct') : move.send('direct');
      void reply.catch(() => {});
      const received = await move.received(move.target, move.caller, atTarget);
      move.publish();
      move.open();
      await move.complete();
      await describe(t, name, move, received, reply);
      assert.deepEqual(move.steps, ['target:direct']);
      await reply;
    }
  );

// A source that relays before it reads the commit names the owner it still has.
for (const name of ['SpotWide', 'PerActor', 'Instance', 'EntryActor', 'SpotWideMember'])
  for (const time of ['before the commit', 'commit applied', 'owner published', 'target open'])
    test(
      `a send relayed under the previous owner runs at the target: ${name}, ${time}`,
      { timeout: 60_000 },
      async (t) => {
        const move = await startMove(t, name);
        const previous = await move.authority();
        let received;
        const relay = async () => {
          received = await move.sendTo(move.source, move.target, previous);
        };
        move.relocate();
        await move.committing;
        if (time === 'before the commit') await relay();
        move.allowCommit();
        await move.committed;
        if (time === 'commit applied') await relay();
        move.publish();
        await move.opening;
        if (time === 'owner published') await relay();
        move.open();
        await move.complete();
        if (time === 'target open') {
          await relay();
          await move.complete();
        }
        await describe(t, name, move, received);
        assert.deepEqual(move.steps, ['target:relayed']);
      }
    );

// Previous owner before and after the commit, then the committed owner, then the open target.
for (const name of ['SpotWide', 'PerActor', 'Instance', 'EntryActor', 'SpotWideMember'])
  test(
    `messages run at the target in the order they reach it: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name);
      const previous = await move.authority();
      const relay = (value) => move.sendTo(move.source, move.target, previous, 0, value);
      move.relocate();
      await move.committing;
      await relay('first');
      move.allowCommit();
      await move.committed;
      await relay('second');
      const atTarget = move.target.log.length;
      await move.send('third');
      const received = await move.received(move.target, move.caller, atTarget);
      await relay('fourth');
      move.publish();
      move.open();
      await move.complete();
      await move.send('fifth');
      await move.complete();
      await describe(t, name, move, received);
      assert.deepEqual(
        move.steps,
        ['first', 'second', 'third', 'fourth', 'fifth'].map((value) => `target:${value}`)
      );
    }
  );

test(
  'restored work runs before the messages that reach the target',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'Instance', { holdSeal: true });
    const previous = await move.authority();
    move.relocate();
    await move.sealed;
    for (const value of ['restored first', 'restored second']) {
      const atSource = move.source.log.length;
      await move.send(value);
      await move.received(move.source, move.caller, atSource);
    }
    move.leaveSeal();
    await move.committing;
    await move.sendTo(move.source, move.target, previous);
    move.allowCommit();
    const owner = await move.committed;
    const received = await move.sendTo(move.caller, move.target, owner, 0, 'direct');
    move.publish();
    move.open();
    await move.complete();
    await describe(t, 'Instance', move, received);
    assert.deepEqual(move.steps, [
      'target:restored first',
      'target:restored second',
      'target:relayed',
      'target:direct'
    ]);
  }
);

test(
  'a member that arrives before its target Spot opens joins it and runs what the target holds',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'PerActorMember');
    const { spotManager } = move.target.host;
    const openSpot = deferred();
    const publishSpot = spotManager.publishRelocationSpot.bind(spotManager);
    spotManager.publishRelocationSpot = async (...args) => {
      await openSpot.promise;
      return publishSpot(...args);
    };
    move.relocate();
    move.allowCommit();
    const reached = await Promise.race([move.committed, wait(20_000)]);
    openSpot.resolve();
    assert.ok(reached, 'the member did not move before its Spot opened');
    const resolveSpot = () => spotManager.activations.resolve(move.mesh, move.spotId);
    await until(resolveSpot, 'the target Spot did not open');
    const atTarget = move.target.log.length;
    const reply = move.send('direct');
    const received = await move.received(move.target, move.caller, atTarget);
    move.publish();
    move.open();
    await move.complete();
    await describe(t, 'PerActorMember', move, received, reply);
    assert.deepEqual(move.steps, ['target:direct']);
    assert.equal(resolveSpot().hasMembers, true);
  }
);

test(
  'a member does not join a staged Spot with another object generation',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'PerActorMember');
    const { spotManager, serviceRelocation } = move.target.host;
    const openSpot = deferred();
    const publishSpot = spotManager.publishRelocationSpot.bind(spotManager);
    spotManager.publishRelocationSpot = async (...args) => {
      await openSpot.promise;
      return publishSpot(...args);
    };
    const materialize = serviceRelocation.materializeTargetEnvelope.bind(serviceRelocation);
    let checked = false;
    let stagedSpot;
    let hasMembersBeforeOpen;
    let joinedBeforeOpen;
    serviceRelocation.materializeTargetEnvelope = async (meshName, envelope, signal, source) => {
      const result = await materialize(meshName, envelope, signal, source);
      if (envelope.memberships.length > 0) {
        stagedSpot = spotManager.resolveRelocationActivation(move.mesh, move.spotId);
        const actor = stagedSpot?.resolveJoinedActor(move.actorId);
        if (stagedSpot !== undefined && actor !== undefined) {
          stagedSpot.commitActorDeparture(move.actorId);
          const mismatched = envelope.memberships.map((membership) => ({
            ...membership,
            spotObjectGeneration: membership.spotObjectGeneration + 1n
          }));
          await result.target.restoreMemberships(result.staging.hidden, mismatched);
          checked = true;
          hasMembersBeforeOpen = stagedSpot.hasMembers;
          joinedBeforeOpen = stagedSpot.resolveJoinedActor(move.actorId);
          await result.target.restoreMemberships(result.staging.hidden, envelope.memberships);
        }
      }
      return result;
    };
    try {
      move.relocate();
      move.allowCommit();
      const reached = await Promise.race([move.committed, wait(20_000)]);
      assert.ok(reached, 'the member did not move before its Spot opened');
    } finally {
      openSpot.resolve();
    }
    move.publish();
    move.open();
    await move.relocated();
    assert.ok(stagedSpot, 'the staged Spot was not found');
    assert.equal(checked, true);
    assert.equal(hasMembersBeforeOpen, false);
    assert.equal(joinedBeforeOpen, undefined);
  }
);

for (const name of ['SpotWide', 'PerActor', 'Instance', 'EntryActor', 'SpotWideMember'])
  test(
    `a send that names the previous owner from another node is refused: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name, { gated: false });
      const previous = await move.authority();
      await move.relocate();
      await move.complete();
      const received = await move.sendTo(move.caller, move.target, previous);
      await move.complete();
      await describe(t, name, move, received);
      assert.deepEqual(move.steps, []);
    }
  );

for (const name of ['SpotWide', 'PerActor', 'Instance', 'EntryActor', 'SpotWideMember'])
  test(
    `a source that keeps the object runs what it holds and the target runs nothing: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name, { deadlineMs: 4_000 });
      const stateful = move.source.node.stateful;
      const restore = stateful.abortSpotMessageFollowIngress.bind(stateful);
      let restored = false;
      if (name === 'SpotWide') {
        t.mock.method(stateful, 'abortSpotMessageFollowIngress', (seal) => {
          const admission = t.mock.getter(
            move.source.host.locationOwner.runtime,
            'ownerAdmissionOpen',
            () => false
          );
          try {
            restored = restore(seal);
            return restored;
          } finally {
            admission.mock.restore();
          }
        });
      }
      const previous = await move.authority();
      const moved = move.relocate();
      await move.committing;
      const atSource = move.source.log.length;
      const reply = move.send('held');
      void reply.catch(() => {});
      await move.received(move.source, move.caller, atSource);
      await move.sendTo(move.source, move.target, previous);
      let answered;
      if (name !== 'Instance') {
        const pending = move.source.node.stateful.operations.register(90_000);
        const settle = (value) => (answered = value);
        pending.promise.then(settle, settle);
        await move.sendTo(move.source, move.target, previous, 0, 'asked', pending);
      }
      // The Restore deadline ends the relocation while the target waits for its commit.
      const result = await moved.catch(String);
      move.allowCommit();
      move.publish();
      move.open();
      await until(
        () => move.target.host.serviceRelocation.targetStages.size === 0,
        'the target stage did not end'
      );
      await until(() => move.steps.length === 1, 'the source did not run the message', 2_000).catch(
        () => {}
      );
      t.diagnostic(`relocation=${result.outcome}/${result.reason}`);
      await describe(t, name, move);
      if (name === 'SpotWide') assert.equal(restored, true);
      assert.deepEqual(move.steps, ['source:held']);
      // An answer would be the result of a request that the source still has.
      assert.equal(answered, undefined);
      await reply;
    }
  );

const chained = [
  ['SpotWide', false],
  ['SpotWide', true],
  ['PerActor', false],
  ['PerActor', true],
  ['Instance', false],
  ['EntryActor', false],
  ['EntryActor', true],
  ['SpotWideMember', false],
  ['SpotWideMember', true]
];

for (const [name, request] of chained)
  test(
    `a ${request ? 'request' : 'send'} to the first source runs at the last target: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name, { gated: false });
      // The caller keeps the route to the first source.
      await move.send('warm');
      await until(() => move.steps.length === 1, 'the source did not run the first message');
      await move.relocate();
      const next = await move.moveOn();
      const atSource = move.source.log.length;
      const atTarget = move.target.log.length;
      const atNext = next.log.length;
      const reply = request ? move.request('followed') : move.send('followed');
      void reply.catch(() => {});
      await move.received(move.source, move.caller, atSource);
      await move.received(move.target, move.source, atTarget);
      const received = await move.received(next, move.target, atNext);
      await until(() => move.steps.length === 2, 'the message did not run', 1_000).catch(() => {});
      assert.equal((await move.request('')).host, 'next');
      await describe(t, name, move, received, reply);
      assert.deepEqual(move.steps, ['source:warm', 'next:followed']);
      await reply;
    }
  );

for (const name of ['SpotWide', 'PerActor', 'EntryActor', 'SpotWideMember'])
  test(
    `a held send that arrives after the next move runs at the last target: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name);
      await move.send('warm');
      await until(() => move.steps.length === 1, 'the source did not run the first message');
      const relay = move.captureRelays();
      move.relocate();
      await move.committing;
      const atSource = move.source.log.length;
      await move.send('held');
      await move.received(move.source, move.caller, atSource);
      move.allowCommit();
      const deliver = await relay;
      move.publish();
      move.open();
      await move.complete();
      const next = await move.moveOn();
      const atTarget = move.target.log.length;
      assert.equal(await deliver(), true);
      const received = await move.received(move.target, move.source, atTarget);
      await until(() => move.steps.length === 2, 'the message did not run', 1_000).catch(() => {});
      assert.equal((await move.request('')).host, 'next');
      await describe(t, name, move, received);
      assert.deepEqual(move.steps, ['source:warm', 'next:held']);
      assert.ok(
        !next.log.some(
          ({ from, command }) => from === move.source.rid && objectMessage.test(command)
        )
      );
    }
  );

// A source that relays before it reads the commit names the owner it still has.
for (const name of ['SpotWide', 'PerActor', 'Instance', 'EntryActor', 'SpotWideMember'])
  test(
    `a send under the first owner that arrives after the next move runs at the last target: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name, { gated: false });
      const first = await move.authority();
      await move.relocate();
      await move.moveOn();
      const received = await move.sendTo(move.source, move.target, first);
      await until(() => move.steps.length === 1, 'the message did not run', 1_000).catch(() => {});
      assert.equal((await move.request('')).host, 'next');
      await describe(t, name, move, received);
      assert.deepEqual(move.steps, ['next:relayed']);
    }
  );

for (const name of ['SpotWide', 'PerActor'])
  test(
    `a send to the first source ends with its Message Follow: ${name}`,
    { timeout: 60_000 },
    async (t) => {
      const move = await startMove(t, name, { gated: false, followMs: 400 });
      const first = await move.authority();
      await move.relocate();
      await move.moveOn();
      // The clock of Message Follow is the monotonic clock of the process.
      await wait(500);
      const received = await move.sendTo(move.caller, move.source, first);
      assert.equal((await move.request('')).host, 'next');
      await describe(t, name, move, received);
      assert.deepEqual(move.steps, []);
      assert.equal(received.result, 'protocolError');
    }
  );

for (const name of Object.keys(units))
  test(
    `every accepted send of a busy caller runs once: ${name}`,
    { timeout: 60_000 * loadRounds },
    async (t) => {
      const total = {
        rounds: 0,
        accepted: 0,
        ran: 0,
        lost: 0,
        lossRounds: 0,
        repeated: 0,
        refused: 0,
        diagnostics: 0,
        reasons: {}
      };
      const count = (reason) => {
        total.reasons[reason] = (total.reasons[reason] ?? 0) + 1;
      };
      for (let round = 0; round < loadRounds; round++) {
        const move = await startMove(t, name, {
          gated: false,
          afterRound: true,
          storeReplyMs: loadStoreReplyMs
        });
        try {
          const accepted = [];
          let stopped = false;
          const senders = Array.from({ length: 4 }, async (_, sender) => {
            for (let index = 0; !stopped; index++) {
              const value = `${sender}-${index}`;
              try {
                await move.send(value);
                accepted.push(value);
              } catch (error) {
                total.refused += 1;
                count(`${error.name}: ${error.message}`);
              }
              await turn();
            }
          });
          await until(() => move.steps.length >= 50, 'the source did not run the messages');
          await move.relocate();
          const settled = move.steps.length;
          await until(() => move.steps.length >= settled + 50, 'the target did not run').catch(
            () => {}
          );
          stopped = true;
          await Promise.all(senders);
          await move.complete();
          await until(() => move.steps.length >= accepted.length, '', 1_000).catch(() => {});
          const ran = new Map();
          for (const step of move.steps) {
            const value = step.split(':')[1];
            ran.set(value, (ran.get(value) ?? 0) + 1);
          }
          const lost = accepted.filter((value) => !ran.has(value)).length;
          total.rounds += 1;
          total.accepted += accepted.length;
          total.ran += move.steps.length;
          total.lost += lost;
          total.lossRounds += lost === 0 ? 0 : 1;
          total.repeated += [...ran.values()].reduce((sum, value) => sum + value - 1, 0);
          for (const { command, result } of move.target.log)
            if (result === 'protocolError' || result === 'dropped') count(`${command}/${result}`);
          const drops = await move.drops();
          total.diagnostics += drops.length;
          drops.forEach(count);
          telemetry.reset();
        } finally {
          await move.close();
        }
      }
      const summary = `LOAD ${name} ${JSON.stringify(total)}`;
      t.diagnostic(summary);
      assert.ok(total.lost === 0 && total.repeated === 0, summary);
    }
  );

test(
  'a Ready Instance send relayed by the source after Message Follow expiry is refused',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'Instance', { gated: false, followMs: 400 });
    await move.relocate();
    await move.complete();
    const owner = await move.authority();
    await wait(500);
    const received = await move.sendTo(move.source, move.target, owner);
    await move.complete();
    await describe(t, 'Instance', move, received);
    assert.deepEqual(move.steps, []);
    assert.equal(received.result, 'protocolError');
  }
);

test(
  'a Ready Instance request relayed by the source with another requester is refused',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'Instance', { gated: false });
    await move.relocate();
    await move.complete();
    const owner = await move.authority();
    const pending = move.source.node.stateful.operations.register(8_000);
    const outcome = pending.promise.then(
      () => 'resolved',
      (error) => error
    );
    const message = new StepRequest('relayed-request');
    const payload = {
      packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
      contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
      payload: encodeMultipartPayload(
        encodeChannelEnvelopeParts(1, move.mesh, message.constructor.name, message)
      )
    };
    const targetNodeGeneration = BigInt(move.target.node.status().lifecycleGeneration);
    const header = encodeInstanceSpotHeader(
      {
        ...instanceRouteFromAuthority(move.spotId, owner),
        targetNodeRid: move.target.rid,
        targetNodeGeneration
      },
      move.caller.node.stateful.nodeGeneration,
      move.caller.rid,
      'caller',
      'request',
      { high: 7n, low: 999n },
      pending.id,
      undefined,
      false,
      payload
    );
    const after = move.target.log.length;
    move.source.node.stateful.submitRequest(
      pending,
      move.target.rid,
      targetNodeGeneration,
      [header, payload.payload],
      8_000,
      'instanceSpot'
    );
    const received = await move.received(move.target, move.source, after);
    const answer = await outcome;
    await move.complete();
    await describe(t, 'Instance', move, received, Promise.reject(answer));
    assert.deepEqual(move.steps, []);
    assert.ok(answer instanceof Error);
  }
);

test(
  'a confirmed relocation Spot send reports one diagnostic when host admission refuses dispatch',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'SpotWide');
    move.relocate();
    move.allowCommit();
    await move.committed;
    const admission = move.target.host.admission;
    const run = admission.run.bind(admission);
    let sealedOnce = false;
    const refused = deferred();
    admission.run = (meshName, operation, work, kind, onRejected, receiver, context) => {
      if (!sealedOnce && meshName === move.mesh && operation === 'RouteMesh Spot dispatch') {
        sealedOnce = true;
        admission.seal(move.mesh);
        try {
          const result = run(meshName, operation, work, kind, onRejected, receiver, context);
          void Promise.resolve(result).then(
            () => refused.resolve(),
            () => refused.resolve()
          );
          return result;
        } catch (error) {
          refused.resolve();
          throw error;
        }
      }
      return run(meshName, operation, work, kind, onRejected, receiver, context);
    };
    const atTarget = move.target.log.length;
    await move.send('sealed');
    await move.received(move.target, move.caller, atTarget);
    move.publish();
    move.open();
    await move.relocated();
    await until(
      () => move.target.host.serviceRelocation.targetStages.size === 0,
      'the target stage did not end'
    );
    const readDrops = () =>
      telemetry.records
        .filter(
          (entry) =>
            entry.eventId === 'zlink.dispatch_error' &&
            entry.reason !== 'invalid_frame' &&
            (entry.meshName === move.mesh || entry.channelName === move.mesh)
        )
        .map((entry) => `${entry.surface}/${entry.reason}/${entry.action}`);
    await until(async () => {
      await telemetry.observed();
      return readDrops().length > 0;
    }, 'the Spot send admission failure was not reported');
    await refused.promise;
    const spot = move.target.host.spotManager.activations.resolve(move.mesh, move.spotId);
    await spot?.serial.whenIdle();
    await turn();
    await telemetry.observed();
    const drops = readDrops();
    await describe(t, 'SpotWide', move);
    assert.equal(sealedOnce, true);
    assert.deepEqual(move.steps, []);
    assert.deepEqual(drops, ['spot/handler_exception/drop']);
  }
);

test(
  'a confirmed relocation Actor send reports one diagnostic when preparation fails before dispatch',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'EntryActor');
    move.relocate();
    move.allowCommit();
    await move.committed;
    const atTarget = move.target.log.length;
    await move.send('no-permit');
    await move.received(move.target, move.caller, atTarget);
    const queue = move.target.host.applicationJobQueue;
    const takeResident = queue.takeResident.bind(queue);
    const failed = deferred();
    queue.takeResident = () => {
      queue.takeResident = takeResident;
      failed.resolve();
      throw new Error('permit unavailable');
    };
    try {
      move.publish();
      move.open();
      await failed.promise;
      await move.complete();
    } finally {
      queue.takeResident = takeResident;
    }
    const readDrops = () =>
      telemetry.records
        .filter(
          (entry) =>
            entry.eventId === 'zlink.dispatch_error' &&
            entry.reason !== 'invalid_frame' &&
            (entry.meshName === move.mesh || entry.actorId === move.actorId)
        )
        .map((entry) => `${entry.surface}/${entry.reason}/${entry.action}`);
    await until(async () => {
      await telemetry.observed();
      return readDrops().length > 0;
    }, 'the Actor send preparation failure was not reported');
    await move.complete();
    await telemetry.observed();
    const drops = readDrops();
    await describe(t, 'EntryActor', move);
    assert.deepEqual(move.steps, []);
    assert.deepEqual(drops, ['actor/stale_target/drop']);
  }
);

test(
  'a confirmed relocation Actor send reports one diagnostic when the handler throws',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'EntryActor');
    move.relocate();
    move.allowCommit();
    await move.committed;
    const atTarget = move.target.log.length;
    await move.send('throw');
    await move.received(move.target, move.caller, atTarget);
    move.publish();
    move.open();
    await move.complete();
    const readDrops = () =>
      telemetry.records
        .filter(
          (entry) =>
            entry.eventId === 'zlink.dispatch_error' &&
            entry.reason !== 'invalid_frame' &&
            (entry.meshName === move.mesh || entry.actorId === move.actorId)
        )
        .map((entry) => `${entry.surface}/${entry.reason}/${entry.action}`);
    await until(async () => {
      await telemetry.observed();
      return readDrops().length > 0;
    }, 'the Actor send handler failure was not reported');
    await move.complete();
    await telemetry.observed();
    const drops = readDrops();
    await describe(t, 'EntryActor', move);
    assert.deepEqual(move.steps, []);
    assert.equal(drops.length, 1);
  }
);

test(
  'a relocated record does not match a recreated object with the same ID',
  { timeout: 60_000 },
  async (t) => {
    const move = await startMove(t, 'SpotWide', { gated: false });
    const previous = await move.authority();
    await move.relocate();
    await move.complete();
    const manager = move.target.app.get(nest.ZLINK_SPOT_MANAGER);
    const current = await move.authority();
    const spot = await manager.find(move.spotId);
    assert.ok(spot);
    assert.equal(await manager.close(spot), true);
    await manager.getOrCreate(move.spotId, 'room').inMesh(move.mesh).submit();
    const recreated = await move.authority();
    assert.notEqual(recreated.objectGeneration, previous.objectGeneration);
    assert.notEqual(recreated.objectGeneration, current.objectGeneration);
    const received = await move.sendTo(move.source, move.target, {
      ...previous,
      objectGeneration: recreated.objectGeneration
    });
    await move.complete();
    await describe(t, 'SpotWide', move, received);
    assert.deepEqual(move.steps, []);
    assert.equal(received.result, 'protocolError');
  }
);

for (const name of ['SpotWide', 'PerActor', 'EntryActor', 'SpotWideMember', 'PerActorMember'])
  for (const request of [false, true]) {
    test(
      `a ${request ? 'request' : 'send'} entering the selected source queue after commit runs once at the target: ${name}`,
      { timeout: 60_000 },
      async (t) => {
        const move = await startMove(t, name);
        assert.equal((await move.request('')).host, 'source');
        const activation =
          units[name].kind === 'actor'
            ? undefined
            : move.source.host.spotManager.activations.resolve(move.mesh, move.spotId);
        const runtime = move.source.node.stateful;
        let releases = 0;
        let replies = 0;
        const prepare = runtime.prepareDispatch.bind(runtime);
        runtime.prepareDispatch = (record, signal) => {
          runtime.prepareDispatch = prepare;
          const close = record.applicationJob.close.bind(record.applicationJob);
          record.applicationJob.close = () => {
            releases++;
            close();
          };
          if (request) {
            const reply = record.ingress.reply;
            record.ingress.reply = (...args) => {
              replies++;
              return reply(...args);
            };
          }
          return prepare(record, signal);
        };
        const accept = runtime.requestSourceAcceptance.bind(runtime);
        const selected = deferred();
        const release = deferred();
        runtime.requestSourceAcceptance = async (...args) => {
          runtime.requestSourceAcceptance = accept;
          const result = await accept(...args);
          selected.resolve();
          await release.promise;
          return result;
        };
        const pending = request ? move.request('selected') : move.send('selected');
        void pending.catch(() => {});
        try {
          await selected.promise;
          move.relocate();
          await move.committing;
          move.allowCommit();
          await move.committed;
          move.publish();
          move.open();
          await move.relocated();
          if (activation) assert.equal(activation.isRelocated, true);
          assert.deepEqual(move.steps, []);
          release.resolve();
          const reply = await pending;
          if (request) assert.equal(reply.host, 'target');
          await until(() => move.steps.length > 0, 'the selected message did not run');
          await move.complete();
          assert.deepEqual(move.steps, ['target:selected']);
          assert.equal(releases, 1);
          assert.equal(replies, request ? 1 : 0);
        } finally {
          release.resolve();
        }
      }
    );
  }
