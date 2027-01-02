'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { randomUUID } = require('node:crypto');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkErrorKind,
  ZLinkMessage
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

class Join {
  constructor(spotId) {
    this.spotId = spotId;
  }
}
class Ping {}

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

function readAuthorityPhase(bytes) {
  const parsed = JSON.parse(Buffer.from(bytes).toString('utf8'));
  return parsed.aggregate?.relocation?.phase;
}

function readAuthorityOwner(bytes) {
  const parsed = JSON.parse(Buffer.from(bytes).toString('utf8'));
  return { ownerId: parsed.ownerId, leaseGeneration: parsed.ownerLeaseGeneration };
}

function createHostCluster(t, mesh, provider, options = {}) {
  const apps = [];
  const joinCompletions = [];
  const hookState = { onPrepareActorJoin: undefined };

  t.after(async () => {
    for (const app of apps.reverse()) await app.close();
  });

  async function start(label, withRoom = true) {
    class Player {
      constructor(context) {
        this.context = context;
      }
      onJoinCompleted(completion) {
        joinCompletions.push({
          host: label,
          actorId: this.context.actorId,
          status: completion.status,
          kind: completion.kind,
          operationId: completion.operationId
        });
        options.onJoinCompleted?.(label, this.context.actorId, completion);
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
      async onActorJoin(actorId, req) {
        if (hookState.onPrepareActorJoin !== undefined) {
          await hookState.onPrepareActorJoin(label, actorId, req);
        }
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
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
    class EntryPingHandler {
      handle() {
        return { host: label, spot: 'entry' };
      }
    }
    class RoomPingHandler {
      handle(spot) {
        return { host: label, spot: String(spot.context.spotId) };
      }
    }
    const providers = withRoom
      ? [PlayerFactory, Entry, Room, JoinHandler, EntryPingHandler, RoomPingHandler]
      : [PlayerFactory, Entry, JoinHandler, EntryPingHandler];
    for (const type of providers) Injectable()(type);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(JoinHandler);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Ping'
    })(EntryPingHandler);
    if (withRoom) {
      class RoomJoinHandler {
        handle(spot, actor, context, request) {
          return new JoinHandler().handle(spot, actor, context, request);
        }
      }
      Injectable()(RoomJoinHandler);
      providers.push(RoomJoinHandler);
      nest.zlinkSpotActorRequestHandler({
        spot: () => Room,
        actor: () => Player,
        packetName: 'Join'
      })(RoomJoinHandler);
      nest.zlinkSpotActorRequestHandler({
        spot: () => Room,
        actor: () => Player,
        packetName: 'Ping'
      })(RoomPingHandler);
    }

    const builder = nest
      .zlinkFramework()
      .addLocationStore(provider);
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(1_100)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder
      .addRouteMesh(mesh)
      .listen('tcp://127.0.0.1:0')
      .setRoutingIdPrefix(label.toLowerCase());
    route.channel(mesh).server();
    const objects = route
      .objects()
      .server()
      .addEntrySpot(Entry, 'player')
      .addActorFactory('player', PlayerFactory, (factory) => factory.recreateOnRelocation());
    if (withRoom) {
      objects.addSpotFactory('room', Room, (factory) => factory.recreateOnRelocation());
    }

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
    return { app, host, query, descriptor, rid: String(descriptor.rid), label };
  }

  return { start, joinCompletions, hookState };
}

test(
  'actor join completes after transient post-commit store read error',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const mesh = `join-norm-read-${nonce}`;
    const spotId = `room-${nonce}`;
    const actorId = `actor-${nonce}`;
    const backing = createEmptyInMemoryLocationStoreForTesting();
    const actorKey = `authority\0actor\0${actorId}`;
    let injectOnce = false;
    let injected = false;
    let targetOwner;

    const readPhases = [];
    const provider = {
      read: async (key, signal) => {
        const res = await backing.read(key, signal);
        if (
          injectOnce &&
          !injected &&
          key.value.startsWith('authority\0actor\0') &&
          res.kind === 'found' &&
          targetOwner !== undefined
        ) {
          const owner = readAuthorityOwner(res.value.bytes);
          const phase = readAuthorityPhase(res.value.bytes);
          readPhases.push(`${key.value}:${phase}@${owner.ownerId === targetOwner.ownerId}:${owner.leaseGeneration}/${targetOwner.leaseGeneration}`);
          if (
            key.value === actorKey &&
            owner.ownerId === targetOwner.ownerId &&
            owner.leaseGeneration === String(targetOwner.leaseGeneration) &&
            phase === 'activated'
          ) {
            injected = true;
            throw new Error('transient store read interruption');
          }
        }
        return res;
      },
      scan: (...args) => backing.scan(...args),
      write: (...args) => backing.write(...args)
    };

    const cluster = createHostCluster(t, mesh, provider);
    const source = await cluster.start('source', false);
    const actors = source.app.get(nest.ZLINK_ACTOR_MANAGER);
    await actors.getOrCreate(actorId, 'player').inMesh(mesh).submit();
    const target = await cluster.start('target', true);
    targetOwner = target.descriptor;
    await Promise.all([
      waitForPeer(source.app, mesh, target.rid),
      waitForPeer(target.app, mesh, source.rid)
    ]);

    const spots = target.app.get(nest.ZLINK_SPOT_MANAGER);
    await spots.getOrCreate(spotId, 'room').inMesh(mesh).submit();

    injectOnce = true;
    const actorClient = source.app.get(nest.ZLINK_ACTOR_CLIENT);
    const reply = await actorClient
      .requestToActor(actorId, new Join(spotId))
      .timeout(10_000)
      .submit();
    assert.deepEqual(reply, { started: true });

    await until(() => injected, `Expected post-commit read injection; readPhases=${readPhases.join(',')}`, 5_000);
    await until(
      () => cluster.joinCompletions.some((c) => c.actorId === actorId && c.status === 'accepted'),
      'Expected actor join completion after transient post-commit read'
    );
    const ping = await actorClient.requestToActor(actorId, new Ping()).timeout(5_000).submit();
    assert.deepEqual(ping, { host: 'target', spot: spotId });
    await until(async () => {
      const row = await backing.read({ value: actorKey });
      return row.kind === 'found' && readAuthorityPhase(row.value.bytes) === undefined;
    }, 'Expected actor authority phase to be cleared');
  }
);

test(
  'Deferred Join completes while the next Join waits for recovery pointer release',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const mesh = `join-norm-write-${nonce}`;
    const spotId = `room-${nonce}`;
    const actorId = `actor-${nonce}`;
    const backing = createEmptyInMemoryLocationStoreForTesting();
    const actorKey = `authority\0actor\0${actorId}`;
    let injectOnce = false;
    let failures = 0;
    let resume;
    const release = new Promise((resolve) => {
      resume = resolve;
    });
    t.after(() => resume());
    let targetOwner;

    const provider = {
      read: (...args) => backing.read(...args),
      scan: (...args) => backing.scan(...args),
      write: async (request, signal) => {
        if (injectOnce && targetOwner !== undefined) {
          for (const mutation of request.mutations) {
            if (mutation.kind !== 'put' || mutation.key.value !== actorKey) continue;
            const current = await backing.read(mutation.key, signal);
            if (current.kind !== 'found') continue;
            const prevOwner = readAuthorityOwner(current.value.bytes);
            const prevPhase = readAuthorityPhase(current.value.bytes);
            const nextPhase = readAuthorityPhase(mutation.bytes);
            if (
              prevOwner.ownerId === targetOwner.ownerId &&
              prevOwner.leaseGeneration === String(targetOwner.leaseGeneration) &&
              prevPhase === 'completed' &&
              nextPhase === undefined
            ) {
              if (failures === 11) {
                await release;
                break;
              }
              failures++;
              if (failures > 1) {
                // A concurrent put changes the physical version while retaining the same progress.
                const changed = await backing.write(
                  {
                    conditions: [{ kind: 'version', key: mutation.key, expected: current.value.version }],
                    mutations: [{ kind: 'put', key: mutation.key, bytes: current.value.bytes }]
                  },
                  signal
                );
                assert.equal(changed.kind, 'applied');
                return { kind: 'conflict', storeNow: new Date() };
              }
              throw new Error('transient store write interruption');
            }
          }
        }
        return backing.write(request, signal);
      }
    };

    const cluster = createHostCluster(t, mesh, provider);
    const source = await cluster.start('source', false);
    const actors = source.app.get(nest.ZLINK_ACTOR_MANAGER);
    await actors.getOrCreate(actorId, 'player').inMesh(mesh).submit();
    const target = await cluster.start('target', true);
    targetOwner = target.descriptor;
    await Promise.all([
      waitForPeer(source.app, mesh, target.rid),
      waitForPeer(target.app, mesh, source.rid)
    ]);

    const spots = target.app.get(nest.ZLINK_SPOT_MANAGER);
    await spots.getOrCreate(spotId, 'room').inMesh(mesh).submit();

    injectOnce = true;
    const actorClient = source.app.get(nest.ZLINK_ACTOR_CLIENT);
    const reply = await actorClient
      .requestToActor(actorId, new Join(spotId))
      .timeout(10_000)
      .submit();
    assert.deepEqual(reply, { started: true });

    await until(() => failures === 11, 'Expected repeated recovery pointer conflicts');
    await until(
      () => cluster.joinCompletions.some((c) => c.actorId === actorId && c.status === 'accepted'),
      'Expected the first Join to complete during cleanup'
    );
    try {
      const next = await target.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, new Join(spotId))
        .timeout(5_000)
        .submit();
      assert.deepEqual(next, { started: true });
      assert.equal(cluster.joinCompletions.filter((c) => c.actorId === actorId).length, 1);
    } finally {
      resume();
    }
    await until(
      () => cluster.joinCompletions.filter((c) => c.actorId === actorId && c.status === 'accepted').length === 2,
      'Expected the next Join to complete after pointer release'
    );
    const ping = await actorClient.requestToActor(actorId, new Ping()).timeout(5_000).submit();
    assert.deepEqual(ping, { host: 'target', spot: spotId });
    await until(async () => {
      const row = await backing.read({ value: actorKey });
      return row.kind === 'found' && readAuthorityPhase(row.value.bytes) === undefined;
    }, 'Expected actor authority phase to be cleared');
  }
);

test(
  'host relocation reaches steady authority after transient normalization write error',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const mesh = `host-norm-write-${nonce}`;
    const spotId = `room-${nonce}`;
    const spotKey = `authority\0spot\0${spotId}`;
    const backing = createEmptyInMemoryLocationStoreForTesting();
    let injectOnce = false;
    let injected = false;
    let targetOwner;

    const phasesSeen = [];
    const provider = {
      read: (...args) => backing.read(...args),
      scan: (...args) => backing.scan(...args),
      write: async (request, signal) => {
        if (injectOnce && !injected && targetOwner !== undefined) {
          for (const mutation of request.mutations) {
            if (mutation.kind === 'put' && mutation.key.value.startsWith('authority\0')) {
              const current = await backing.read(mutation.key, signal);
              const prevOwner = current.kind === 'found' ? readAuthorityOwner(current.value.bytes) : {};
              const prevPhase = current.kind === 'found' ? readAuthorityPhase(current.value.bytes) : undefined;
              const nextPhase = readAuthorityPhase(mutation.bytes);
              phasesSeen.push(`${mutation.key.value}:${prevPhase}->${nextPhase}@${prevOwner.leaseGeneration}/${targetOwner.leaseGeneration}`);
              if (
                mutation.key.value === spotKey &&
                prevOwner.ownerId === targetOwner.ownerId &&
                prevOwner.leaseGeneration === String(targetOwner.leaseGeneration) &&
                prevPhase === 'activated' &&
                nextPhase === 'cleaning'
              ) {
                injected = true;
                throw new Error('transient store write interruption');
              }
            }
          }
        }
        return backing.write(request, signal);
      }
    };

    const cluster = createHostCluster(t, mesh, provider);
    const source = await cluster.start('source');
    const spots = source.app.get(nest.ZLINK_SPOT_MANAGER);
    await spots.getOrCreate(spotId, 'room').inMesh(mesh).submit();

    const target = await cluster.start('target');
    targetOwner = target.descriptor;
    await Promise.all([
      waitForPeer(source.app, mesh, target.rid),
      waitForPeer(target.app, mesh, source.rid)
    ]);

    injectOnce = true;
    const moveResult = await source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    assert.equal(moveResult.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(injected, true, `phasesSeen=${phasesSeen.join(',')}`);

    await until(async () => {
      const row = await backing.read({ value: spotKey });
      return row.kind === 'found' && readAuthorityPhase(row.value.bytes) === undefined;
    }, 'Expected spot authority to return to steady phase');

    const backup = await cluster.start('backup');
    await Promise.all([
      waitForPeer(target.app, mesh, backup.rid),
      waitForPeer(backup.app, mesh, target.rid)
    ]);
    const secondMove = await target.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    assert.equal(secondMove.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  }
);

test('normalization skips missing authority and stops reading after lease loss', async () => {
  const {
    ZLinkHostServiceRelocationRuntime
  } = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');

  let readsOnMissing = 0;
  let ownerLive = true;
  const owner = { ownerId: 'owner-1', leaseGeneration: 1n };
  const stage = {
    offer: { prepare: { target: { ownerId: owner.ownerId, ownerLeaseGeneration: owner.leaseGeneration } } },
    staging: {
      primaryAuthorityKey: { value: 'authority\0actor\0missing-actor' },
      envelope: {
        aggregateId: 'agg-1',
        participants: [{ key: 'authority\0actor\0missing-actor', objectKind: 'actor' }]
      }
    }
  };
  const authority = {
    relocation: { relocationId: 'agg-1', phase: 'activated' }
  };

  const missingRuntime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      readAuthority: async () => {
        readsOnMissing += 1;
        return { kind: 'missing', storeNow: new Date() };
      }
    }),
    currentOwner: () => (ownerLive ? owner : undefined)
  });

  assert.equal(await missingRuntime.targetProgress(stage, authority, 'cleaning'), authority);
  assert.equal(readsOnMissing, 1);

  let readsOnTransient = 0;
  const transientRuntime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      readAuthority: async () => {
        readsOnTransient += 1;
        ownerLive = false;
        throw new Error('transient store read interruption');
      }
    }),
    currentOwner: () => (ownerLive ? owner : undefined)
  });

  await assert.rejects(
    () => transientRuntime.targetProgress(stage, authority, 'cleaning'),
    /transient store read interruption/
  );
  assert.equal(await transientRuntime.targetProgress(stage, authority, 'cleaning'), authority);
  assert.equal(readsOnTransient, 1);
});
