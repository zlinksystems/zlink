'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { randomUUID } = require('node:crypto');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkFrameworkErrorKind,
  ZLinkMessage
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

class Join {
  constructor(spotId, timeoutMs) {
    this.spotId = spotId;
    this.timeoutMs = timeoutMs;
  }
}
class Work {
  constructor(seq) {
    this.seq = seq;
  }
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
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

function readAuthorityPhase(bytes) {
  const parsed = JSON.parse(Buffer.from(bytes).toString('utf8'));
  return parsed.aggregate?.relocation?.phase;
}

function readAuthorityOwner(bytes) {
  const parsed = JSON.parse(Buffer.from(bytes).toString('utf8'));
  return { ownerId: parsed.ownerId, leaseGeneration: parsed.ownerLeaseGeneration };
}

test(
  'actor join after relay accepted delivers deadline completion on source before resuming held work',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const mesh = `join-preserve-${nonce}`;
    const spotId = `room-${nonce}`;
    const actorId = `actor-${nonce}`;
    const backing = new ZLinkInMemoryProviderLocationStore();
    const relocationStore = new MemoryRelocationStore();
    const actorKey = `authority\0actor\0${actorId}`;
    const apps = [];
    const events = [];
    const completions = [];
    const targetCommitReached = deferred();
    const releaseTargetCommit = deferred();
    let targetOwner;
    let holdCommitOnce = false;
    let commitHeld = false;
    let targetCommitConflict = false;

    t.after(async () => {
      releaseTargetCommit.resolve();
      for (const app of apps.reverse()) await app.close();
    });

    const targetSeen = [];
    const provider = {
      read: (...args) => backing.read(...args),
      scan: (...args) => backing.scan(...args),
      write: async (request, signal) => {
        if (targetOwner !== undefined) {
          for (const mutation of request.mutations) {
            if (mutation.kind !== 'put' || !mutation.key.value.startsWith('authority\0actor\0')) continue;
            const current = await backing.read(mutation.key, signal);
            if (current.kind !== 'found') continue;
            const prevOwner = readAuthorityOwner(current.value.bytes);
            const nextOwner = readAuthorityOwner(mutation.bytes);
            targetSeen.push(`${prevOwner.leaseGeneration}->${nextOwner.leaseGeneration}:${readAuthorityPhase(mutation.bytes)}`);
            const isTargetCommit =
              mutation.key.value === actorKey &&
              (prevOwner.ownerId !== nextOwner.ownerId ||
                prevOwner.leaseGeneration !== nextOwner.leaseGeneration);
            if (holdCommitOnce && !commitHeld && isTargetCommit) {
              commitHeld = true;
              targetCommitReached.resolve();
              await releaseTargetCommit.promise;
              const result = await backing.write(request, signal);
              if (result.kind !== 'stored') targetCommitConflict = true;
              return result;
            }
          }
        }
        return backing.write(request, signal);
      }
    };

    async function start(label, withRoom = true) {
      class Player {
        constructor(context) {
          this.context = context;
        }
        onJoinCompleted(completion) {
          events.push(`completion:${label}:${completion.status}:${completion.kind ?? ''}`);
          completions.push({
            host: label,
            status: completion.status,
            kind: completion.kind,
            operationId: completion.operationId
          });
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
      class JoinHandler {
        handle(_spot, actor, _ctx, req) {
          actor.context
            .joinSpot(req.spotId, ZLinkMessage.from({ from: label }))
            .timeout(req.timeoutMs)
            .defer();
          return { started: true };
        }
      }
      class WorkHandler {
        handle(_spot, _actor, _ctx, req) {
          events.push(`work:${label}:${req.seq}`);
          return { host: label, seq: req.seq };
        }
      }
      const providers = withRoom
        ? [PlayerFactory, Entry, Room, JoinHandler, WorkHandler]
        : [PlayerFactory, Entry, JoinHandler, WorkHandler];
      for (const type of providers) Injectable()(type);
      nest.zlinkEntrySpotActorRequestHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);
      nest.zlinkEntrySpotActorRequestHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Work'
      })(WorkHandler);
      if (withRoom) {
        nest.zlinkSpotActorRequestHandler({
          spot: () => Room,
          actor: () => Player,
          packetName: 'Work'
        })(WorkHandler);
      }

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
      const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
      const descriptor = await until(async () =>
        (await query.listMeshNodeDescriptors(mesh)).items.find(
          (item) => item.state === 1 && String(item.rid).toLowerCase().includes(label.toLowerCase())
        )
      );
      return { app, descriptor, rid: String(descriptor.rid), label };
    }

    const source = await start('source', false);
    const actors = source.app.get(nest.ZLINK_ACTOR_MANAGER);
    await actors.getOrCreate(actorId, 'player').inMesh(mesh).submit();
    const target = await start('target', true);
    targetOwner = target.descriptor;
    await Promise.all([
      waitForPeer(source.app, mesh, target.rid),
      waitForPeer(target.app, mesh, source.rid)
    ]);

    const spots = target.app.get(nest.ZLINK_SPOT_MANAGER);
    await spots.getOrCreate(spotId, 'room').inMesh(mesh).submit();
    const actorClient = source.app.get(nest.ZLINK_ACTOR_CLIENT);

    holdCommitOnce = true;
    const joinReply = await actorClient
      .requestToActor(actorId, new Join(spotId, 350))
      .timeout(5_000)
      .submit();
    assert.deepEqual(joinReply, { started: true });

    await until(() => commitHeld, `Expected target commit to be held; seen=${targetSeen.join(',')}`, 5_000);
    const heldWork1 = actorClient.requestToActor(actorId, new Work(1)).timeout(10_000).submit();
    const heldWork2 = actorClient.requestToActor(actorId, new Work(2)).timeout(10_000).submit();

    // Wait until source Preserve aborts the authority while target commit is held.
    await until(async () => {
      const row = await backing.read({ value: actorKey });
      if (row.kind !== 'found') return false;
      const owner = readAuthorityOwner(row.value.bytes);
      const phase = readAuthorityPhase(row.value.bytes);
      return (
        owner.ownerId === source.descriptor.ownerId &&
        owner.leaseGeneration === String(source.descriptor.leaseGeneration) &&
        (phase === 'aborted' || phase === undefined)
      );
    }, 'Expected source Preserve fence to settle');

    releaseTargetCommit.resolve();
    const [w1, w2] = await Promise.all([heldWork1, heldWork2]);
    assert.deepEqual(w1, { host: 'source', seq: 1 });
    assert.deepEqual(w2, { host: 'source', seq: 2 });

    await until(() => completions.length > 0, 'Expected Join completion on source Actor');
    assert.equal(completions.length, 1);
    assert.equal(completions[0].host, 'source');
    assert.equal(completions[0].status, 'failed');
    assert.equal(completions[0].kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
    const completionIdx = events.indexOf(
      `completion:source:failed:${ZLinkFrameworkErrorKind.DeadlineExceeded}`
    );
    const work1Idx = events.indexOf('work:source:1');
    const work2Idx = events.indexOf('work:source:2');
    assert.ok(completionIdx >= 0 && completionIdx < work1Idx && work1Idx < work2Idx, events.join(','));
    assert.equal(targetCommitConflict, true);
  }
);
