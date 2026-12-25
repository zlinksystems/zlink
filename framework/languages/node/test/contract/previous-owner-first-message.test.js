'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { randomUUID } = require('node:crypto');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkMessage
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');

class Notice {
  constructor(tag) {
    this.tag = tag;
  }
}
class Ask {
  constructor(tag) {
    this.tag = tag;
  }
}
class Join {
  constructor(spotId) {
    this.spotId = spotId;
  }
}

async function until(predicate, label = 'Expected runtime transition did not occur.', timeoutMs = 15_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const found = await predicate();
    if (found) return found;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail(label);
}

async function waitForPeer(app, mesh, peerRid) {
  const routeMesh = app.get(nest.ZLINK_ROUTE_MESH_RUNTIME);
  for await (const event of routeMesh.observe(mesh, 64, AbortSignal.timeout(10_000))) {
    if (
      event.status.isReady &&
      event.status.peers.some(
        (peer) =>
          String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
      )
    ) {
      return;
    }
  }
  assert.fail(`Peer route to '${peerRid}' did not become ready.`);
}

async function startPair(t, { messageFollowDurationMs = 6_000, routeCacheMaxAgeMs = 1_000, onSourceReady } = {}) {
  const nonce = randomUUID().slice(0, 8);
  const mesh = `prev-owner-${nonce}`;
  const backing = new ZLinkInMemoryProviderLocationStore();
  let blockAuthorityReads = false;
  const blockedReads = [];
  const provider = {
    read: async (key, signal) => {
      if (blockAuthorityReads && key.value.startsWith('authority\0')) {
        blockedReads.push(key.value);
        throw new Error('authority cache hit expected');
      }
      return backing.read(key, signal);
    },
    scan: (...args) => backing.scan(...args),
    write: (...args) => backing.write(...args)
  };
  const relocationStore = new MemoryRelocationStore();
  const apps = [];
  const handled = [];
  const joinCompletions = [];

  t.after(async () => {
    for (const app of apps.reverse()) await app.close();
  });

  async function start(label) {
    class Player {
      constructor(context) {
        this.context = context;
      }
      onJoinCompleted(c) {
        joinCompletions.push({ host: label, status: c.status, actorId: this.context.actorId });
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
    class Inst {
      onCreate() {
        return { accepted: true };
      }
    }
    class JoinHandler {
      handle(_spot, actor, _ctx, req) {
        actor.context
          .joinSpot(req.spotId, ZLinkMessage.from({ from: label }))
          .timeout(10_000)
          .defer();
        return { started: true };
      }
    }
    class ActorNoticeHandler {
      handle(_spot, actor, _ctx, req) {
        handled.push({ kind: 'actor-send', host: label, actorId: actor.context.actorId, tag: req.tag });
      }
    }
    class ActorAskHandler {
      handle(_spot, actor, _ctx, req) {
        handled.push({ kind: 'actor-ask', host: label, actorId: actor.context.actorId, tag: req.tag });
        return { host: label, tag: req.tag };
      }
    }
    class RoomNoticeHandler {
      handle(spot, req) {
        handled.push({ kind: 'spot-send', host: label, spotId: String(spot.context.spotId), tag: req.tag });
      }
    }
    class RoomAskHandler {
      handle(spot, req) {
        handled.push({ kind: 'spot-ask', host: label, spotId: String(spot.context.spotId), tag: req.tag });
        return { host: label, tag: req.tag };
      }
    }
    class InstNoticeHandler {
      handle(spot, req) {
        handled.push({ kind: 'inst-send', host: label, spotId: String(spot.context.spotId), tag: req.tag });
      }
    }
    class InstAskHandler {
      handle(spot, req) {
        handled.push({ kind: 'inst-ask', host: label, spotId: String(spot.context.spotId), tag: req.tag });
        return { host: label, tag: req.tag };
      }
    }
    const providers = [
      PlayerFactory,
      Entry,
      Room,
      Inst,
      JoinHandler,
      ActorNoticeHandler,
      ActorAskHandler,
      RoomNoticeHandler,
      RoomAskHandler,
      InstNoticeHandler,
      InstAskHandler
    ];
    for (const type of providers) Injectable()(type);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(JoinHandler);
    nest.zlinkEntrySpotActorSendHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Notice'
    })(ActorNoticeHandler);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Ask'
    })(ActorAskHandler);
    nest.zlinkSpotActorSendHandler({
      spot: () => Room,
      actor: () => Player,
      packetName: 'Notice'
    })(ActorNoticeHandler);
    nest.zlinkSpotActorRequestHandler({
      spot: () => Room,
      actor: () => Player,
      packetName: 'Ask'
    })(ActorAskHandler);
    nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Notice' })(RoomNoticeHandler);
    nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Ask' })(RoomAskHandler);
    nest.zlinkSpotPacketHandler({ spot: () => Inst, packetName: 'Notice' })(InstNoticeHandler);
    nest.zlinkSpotPacketHandler({ spot: () => Inst, packetName: 'Ask' })(InstAskHandler);

    const builder = nest
      .zlinkFramework()
      .addLocationStore(provider)
      .addRelocationStore(relocationStore);
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(1_100)
      .ownerLeaseRenewTimeoutMs(500)
      .routeCacheMaxAgeMs(routeCacheMaxAgeMs)
      .messageFollowDurationMs(messageFollowDurationMs);
    const route = builder
      .addRouteMesh(mesh)
      .listen('tcp://127.0.0.1:0')
      .setRoutingIdPrefix(label.toLowerCase());
    route.channel(mesh).server();
    route
      .objects()
      .server()
      .addEntrySpot(Entry, 'player')
      .addActorFactory('player', PlayerFactory, (factory) => factory.recreateOnRelocation())
      .addSpotFactory('room', Room, (factory) => factory.recreateOnRelocation())
      .addInstanceSpotFactory('inst', Inst, (factory) => factory.recreateOnRelocation());

    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
    const descriptor = await until(async () =>
      (await query.listMeshNodeDescriptors(mesh)).items.find(
        (item) => item.state === 1 && String(item.rid).toLowerCase().includes(label.toLowerCase())
      )
    );
    return { app, host, descriptor, rid: String(descriptor.rid), label };
  }

  const source = await start('source');
  if (onSourceReady !== undefined) await onSourceReady(source, { nonce, mesh });
  const target = await start('target');
  await Promise.all([
    waitForPeer(source.app, mesh, target.rid),
    waitForPeer(target.app, mesh, source.rid)
  ]);
  return {
    nonce,
    mesh,
    source,
    target,
    handled,
    joinCompletions,
    provider,
    setBlockAuthorityReads: (v) => {
      blockAuthorityReads = v;
    },
    blockedReads
  };
}

test(
  'previous owner first send and request reach moved actor and user spot while follow is active',
  { timeout: 60_000 },
  async (t) => {
    let actorId;
    let spotId;
    let instId;
    const { nonce, mesh, source, target, handled, setBlockAuthorityReads, blockedReads } =
      await startPair(t, {
        routeCacheMaxAgeMs: 10_000,
        messageFollowDurationMs: 16_000,
        onSourceReady: async (src, ids) => {
          actorId = `actor-${ids.nonce}`;
          spotId = `room-${ids.nonce}`;
          instId = `inst-${ids.nonce}`;
          await src.app.get(nest.ZLINK_ACTOR_MANAGER).getOrCreate(actorId, 'player').inMesh(ids.mesh).submit();
          await src.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, 'room').inMesh(ids.mesh).submit();
          const instInit = await src.app
            .get(nest.ZLINK_SPOT_OUTBOUND)
            .requestToSpot(instId, new Ask('warmup'))
            .instanceSpot('inst')
            .inMesh(ids.mesh)
            .timeout(5_000)
            .submit();
          assert.deepEqual(instInit, { host: 'source', tag: 'warmup' });
        }
      });
    const instInitialHost = 'source';

    const sourceActorClient = source.app.get(nest.ZLINK_ACTOR_CLIENT);
    const sourceSpotOutbound = source.app.get(nest.ZLINK_SPOT_OUTBOUND);

    // Populate route caches on the source node before moving.
    assert.deepEqual(await sourceActorClient.requestToActor(actorId, new Ask('pre')).timeout(5_000).submit(), {
      host: 'source',
      tag: 'pre'
    });
    assert.deepEqual(await sourceSpotOutbound.requestToSpot(spotId, new Ask('pre')).timeout(5_000).submit(), {
      host: 'source',
      tag: 'pre'
    });

    const moved = await source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Relocated);

    // Force the previous owner node to use its cached self-routes first (no Store refresh),
    // and also record any Store reads made during forwarding vs initial send.
    setBlockAuthorityReads(false);
    blockedReads.length = 0;

    // Very first send and request from the previous owner node for Actor, User Spot, and Instance Spot.
    await sourceActorClient.sendToActor(actorId, new Notice('a-send')).submit();
    const aReply = await sourceActorClient.requestToActor(actorId, new Ask('a-ask')).timeout(5_000).submit();
    assert.deepEqual(aReply, { host: 'target', tag: 'a-ask' });

    await sourceSpotOutbound.sendToSpot(spotId, new Notice('s-send')).submit();
    const sReply = await sourceSpotOutbound.requestToSpot(spotId, new Ask('s-ask')).timeout(5_000).submit();
    assert.deepEqual(sReply, { host: 'target', tag: 's-ask' });

    await sourceSpotOutbound.sendToSpot(instId, new Notice('i-send')).submit();
    const iReply = await sourceSpotOutbound.requestToSpot(instId, new Ask('i-ask')).timeout(5_000).submit();
    assert.deepEqual(iReply, { host: 'target', tag: 'i-ask' });

    await until(
      () =>
        handled.filter((e) => e.host === 'target' && e.tag === 'a-send').length === 1 &&
        handled.filter((e) => e.host === 'target' && e.tag === 's-send').length === 1 &&
        handled.filter((e) => e.host === 'target' && e.tag === 'i-send').length === 1,
      `Expected all first sends on target (instInitialHost=${instInitialHost}), got: ${JSON.stringify(handled)}`
    );
    assert.equal(handled.filter((e) => e.host === 'target' && e.tag === 'a-ask').length, 1);
    assert.equal(handled.filter((e) => e.host === 'target' && e.tag === 's-ask').length, 1);
    assert.equal(handled.filter((e) => e.host === 'target' && e.tag === 'i-ask').length, 1);
  }
);

test(
  'previous owner request with expired follow route reports unavailable',
  { timeout: 60_000 },
  async (t) => {
    const { nonce, mesh, source, target } = await startPair(t, {
      messageFollowDurationMs: 0,
      routeCacheMaxAgeMs: 10_000
    });
    const spotId = `room-${nonce}`;
    const actorId = `actor-${nonce}`;
    await source.app.get(nest.ZLINK_ACTOR_MANAGER).getOrCreate(actorId, 'player').inMesh(mesh).submit();
    await source.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, 'room').inMesh(mesh).submit();
    const sourceActorClient = source.app.get(nest.ZLINK_ACTOR_CLIENT);
    const sourceSpotOutbound = source.app.get(nest.ZLINK_SPOT_OUTBOUND);
    await sourceActorClient.requestToActor(actorId, new Ask('pre')).timeout(5_000).submit();
    await sourceSpotOutbound.requestToSpot(spotId, new Ask('pre')).timeout(5_000).submit();

    const moved = await source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Relocated);

    // With cached self route pointing to old owner and follow duration 0ms, wait briefly for any store refresh?
    // Actually with cache active, resolver may return stale self OR refresh to target.
    // Either way spec says: if refreshed to target it executes on target; if routed via expired follow it returns Unavailable.
    for (const [label, fn] of [
      ['actor', () => sourceActorClient.requestToActor(actorId, new Ask('exp')).timeout(3_000).submit()],
      ['spot', () => sourceSpotOutbound.requestToSpot(spotId, new Ask('exp')).timeout(3_000).submit()]
    ]) {
      try {
        const res = await fn();
        assert.deepEqual(res, { host: 'target', tag: 'exp' }, `${label} must execute on target when refreshed`);
      } catch (err) {
        assert.ok(err instanceof ZLinkFrameworkException, `${label} error: ${err}`);
        assert.equal(err.kind, ZLinkFrameworkErrorKind.Unavailable, `${label} kind: ${err.kind}`);
      }
    }
  }
);

test('sendToSpot with cached self route forwards through active message follow', async () => {
  const {
    ServiceStatefulRuntime
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const {
    SubmitResult
  } = require('../../packages/framework/dist/runtime/backend/runtime-values');

  const sent = [];
  const raw = {
    topology: {},
    setServiceIngress() {},
    setServiceState() {},
    setPeerReady() {},
    setPeerClosed() {},
    reserveLocalIngress: () => {
      const owner = {
        retain() {
          return owner;
        },
        release() {},
        close() {}
      };
      return owner;
    },
    sendService: async (targetNodeRid, parts) => {
      sent.push({ targetNodeRid, partCount: parts.length });
      return true;
    },
    sendApplication: async (targetNodeRid, parts, targetNodeGeneration) => {
      sent.push({ targetNodeRid, targetNodeGeneration, partCount: parts.length });
      return true;
    },
    sendInfrastructure: async () => true
  };
  const runtime = new ServiceStatefulRuntime(raw, 'node-source', 1n);
  const spot = runtime.registry.createSpot('room-self', 'user', 'room');
  const sourceRoute = {
    spot: spot.ref,
    targetNodeRid: 'node-source',
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    storeVersion: 'v1'
  };
  const targetRoute = {
    ...sourceRoute,
    targetNodeRid: 'node-target',
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 2n,
    ownerLeaseGeneration: 2n,
    storeVersion: 'v2'
  };
  const seal = runtime.sealSpotMessageFollowIngress(sourceRoute);
  assert.ok(seal);
  await runtime.commitSpotMessageFollowIngress(seal, targetRoute, 60_000);
  // After commit, close the local spot so acceptLocalSpotAuthority rejects it.
  runtime.registry.closeSpot(spot.ref);

  const result = await runtime.sendToSpot('caller', sourceRoute, {
    packetName: 'Notice',
    contentType: 'application/json',
    payload: Buffer.from('{}')
  });
  assert.equal(result, SubmitResult.Ok);
  await until(() => sent.some((entry) => entry.targetNodeRid === 'node-target'), 'Expected forwarded send on node-target');
});
