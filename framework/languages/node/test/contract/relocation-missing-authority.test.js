'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { Message } = require('@zlink-systems/zlink');
const internal = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  encodeStreamHeader,
  ZLinkStreamMessageKind,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags
} = require('../../packages/framework/dist/runtime/streams/protocol');
const nest = require('../../packages/nestjs/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const deferred = require('./helpers/deferred.cjs');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

const { DeadlineExceeded, Unavailable } = internal.ZLinkFrameworkErrorKind;
const mesh = 'missing-authority';
const actorId = 'player';
const key = encodeAuthorityKey('actor', actorId);

/** Puts a request into the backlog that the source keeps until its Join settles. */
function holdRequest(actorHandoff, { route }) {
  const parts = [
    Message.from(
      encodeStreamHeader({
        kind: ZLinkStreamMessageKind.Request,
        codec: ZLinkStreamCodec.Json,
        flags: ZLinkStreamHeaderFlags.None,
        requestSeq: 1n,
        name: 'Count',
        metadata: new Map()
      })
    ),
    Message.from('{}')
  ];
  try {
    const result = actorHandoff.capture('local', actorId, parts, true, undefined, route.actorRef);
    assert.ok(result, 'the source must hold the request');
    return result.then(
      () => assert.fail('the request must not succeed'),
      (error) => error
    );
  } finally {
    parts.forEach((part) => part.close());
  }
}

/**
 * Joins an Actor from the source to a Spot of the target and destroys it there. The source has
 * sent its cutover; its authority reads and the leave notice of the target wait for the test.
 */
async function destroyedAfterJoin(t) {
  const clock = fixedRidHostClock(t);
  const provider = new internal.ZLinkInMemoryProviderLocationStore();
  const relocations = new MemoryRelocationStore();
  const joined = { source: deferred(), target: deferred() };
  const releaseReads = deferred();
  const left = deferred();
  const apps = [];
  let leaves = 0;
  t.after(async () => {
    releaseReads.resolve();
    for (const app of apps.reverse()) await app.close();
  });

  class Player {
    constructor(context, role) {
      this.context = context;
      this.role = role;
    }

    onJoinCompleted(completion) {
      joined[this.role].resolve(completion);
    }
  }
  class Factory {
    constructor(role) {
      this.role = role;
    }

    create(context) {
      return new Player(context, this.role);
    }
  }
  class Entry {
    onLeaveActor(actor) {
      if (actor.role !== 'source') return;
      leaves++;
      left.resolve();
    }
  }
  class Room {
    onActorJoin() {
      return { accepted: true };
    }

    onJoinedActor(actor) {
      this.member = actor;
    }

    onLeaveActor() {}
  }
  class Leave {}
  class RoomLeave {
    async handle(spot) {
      await spot.context.leaveActor(spot.member);
      return {};
    }
  }
  class Move {
    handle(_spot, actor) {
      actor.context.joinSpot('room').defer();
      return {};
    }
  }
  for (const Type of [Entry, Room, RoomLeave, Move]) Injectable()(Type);
  nest.zlinkEntrySpotActorRequestHandler({
    actor: () => Player,
    entrySpot: () => Entry,
    packetName: 'Move'
  })(Move);
  nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Leave' })(RoomLeave);

  async function start(role) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(provider)
      .addRelocationStore(relocations);
    builder.configureLocations().ownerLeaseFencingMarginMs(1).pollingIntervalMs(20);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(role);
    route.channel(mesh).server();
    const objects = route.objects().server();
    objects.addEntrySpot(Entry, 'Player');
    objects.addActorFactory('Player', Factory, (factory) => factory.recreateOnRelocation());
    if (role === 'target')
      objects.addSpotFactory('Room', Room, (factory) => factory.disableRelocation());
    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [
        Entry,
        Move,
        ...(role === 'target' ? [Room, RoomLeave] : []),
        { provide: Factory, useValue: new Factory(role) }
      ]
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    await finishFixedRidHostStartup(host, clock, internal.ZLinkFrameworkRuntimeState.Preparing);
    return { app, host, actors: app.get(nest.ZLINK_ACTOR_MANAGER) };
  }

  const source = await start('source');
  await source.actors.create(actorId, 'Player').inMesh(mesh).submit();
  const target = await start('target');
  for (const { app } of [source, target])
    for await (const { status } of app
      .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
      .observe(mesh, 64, t.signal))
      if (status.isReady && status.readyPeerCount === 1) break;
  await target.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate('room', 'Room').inMesh(mesh).submit();

  const resolver = source.host.actorClientLocationResolver;
  const sourceRoute = await resolver.resolveDirectActorRoute(actorId);
  assert.equal(sourceRoute.kind, 'ready');
  const runtime = source.host.serviceRelocation;
  const store = runtime.options.locationStore();
  const settling = deferred();
  const settled = deferred();
  const missingRead = deferred();
  const noticeArrived = deferred();
  let restoreExpired = false;
  let leaseExpired = false;
  let deadlineChecks = 0;
  let preserves = 0;
  let missing = false;

  const settle = runtime.settleSourceAuthority.bind(runtime);
  t.mock.method(runtime, 'settleSourceAuthority', async (envelope, primary, to, _due, ...rest) => {
    const due = () => {
      deadlineChecks++;
      return restoreExpired;
    };
    try {
      const result = await settle(envelope, primary, to, due, ...rest);
      settled.resolve(result);
      return result;
    } catch (error) {
      settled.resolve(error);
      throw error;
    }
  });
  const readSettlement = runtime.readSourceSettlement.bind(runtime);
  t.mock.method(runtime, 'readSourceSettlement', async (...args) => {
    settling.resolve();
    await releaseReads.promise;
    const result = await readSettlement(...args);
    missing = true;
    missingRead.resolve();
    return result;
  });
  const readLease = store.readOwnerLease.bind(store);
  t.mock.method(store, 'readOwnerLease', async (...args) => {
    const lease = await readLease(...args);
    return leaseExpired ? { ...lease, leaseExpiresAt: lease.storeNow } : lease;
  });
  const write = store.compareExchangeAuthority.bind(store);
  t.mock.method(store, 'compareExchangeAuthority', (authorityKey, version, change, ...rest) => {
    if (authorityKey.value === key.value && missing && change.generationTransition === 'preserve')
      preserves++;
    return write(authorityKey, version, change, ...rest);
  });
  const accept = runtime.acceptActorJoinSourceLeave.bind(runtime);
  t.mock.method(runtime, 'acceptActorJoinSourceLeave', (...notice) => {
    noticeArrived.resolve(notice);
    return true;
  });

  await source.app
    .get(nest.ZLINK_ACTOR_CLIENT)
    .requestToActor(actorId, {})
    .packetName('Move')
    .submit();
  await settling.promise;
  assert.equal((await joined.target.promise).status, 'accepted');
  const notice = await noticeArrived.promise;
  await target.app.get(nest.ZLINK_SPOT_OUTBOUND).requestToSpot('room', new Leave()).submit();
  const targetState = target.host.actorManager.getState(actorId);
  assert.equal(await target.actors.destroy(await target.actors.find(actorId), t.signal), true);
  await targetState.destroyTask?.terminal;
  assert.equal((await store.readAuthority(key)).kind, 'missing');

  // Every later request of the source client still uses the route that names the source.
  t.mock.method(resolver, 'resolveDirectActorRoute', async () => sourceRoute);
  const request = () =>
    source.app
      .get(nest.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorId, {})
      .packetName('Count')
      .submit()
      .then(
        () => assert.fail('the request must not succeed'),
        (error) => error
      );
  const backlog = holdRequest(source.host.actorHandoff, sourceRoute);
  // This one waits for the turn of the Actor.
  const queued = request();

  return {
    source,
    target,
    backlog,
    queued,
    request,
    settled: settled.promise,
    left: left.promise,
    sourceJoined: joined.source.promise,
    notice,
    deliver: (value = notice) => accept(...value),
    leaves: () => leaves,
    preserves: () => preserves,
    expireRestore: () => (restoreExpired = true),
    expireLease: () => (leaseExpired = true),
    readMissing: () => releaseReads.resolve(),
    /** The source has read the missing authority and looked for the notice again. */
    async waits() {
      releaseReads.resolve();
      await missingRead.promise;
      const until = deadlineChecks + 3;
      const pending = Symbol('pending');
      while (deadlineChecks < until) {
        const turn = new Promise((resolve) => setImmediate(resolve, pending));
        assert.equal(await Promise.race([settled.promise, turn]), pending, 'still settling');
      }
    }
  };
}

function assertEnded(error) {
  assert.ok(error instanceof internal.ZLinkFrameworkException, String(error));
  assert.notEqual(error.kind, DeadlineExceeded);
}

async function assertCommitted(move) {
  assert.deepEqual(await move.settled, { kind: 'target', followAuthorities: new Map() });
  assert.equal((await move.backlog).kind, Unavailable);
  assertEnded(await move.queued);
  await move.left;
  // The same notice again belongs to no attempt.
  move.deliver();
  await move.source.host.serviceRelocation.drainActorJoinSources();
  assert.equal(move.leaves(), 1);
  assert.equal(move.preserves(), 0);
  assert.equal(move.source.host.actorHandoff.messageFollowCount(actorId), 0);
  assert.equal(move.source.host.actorManager.getState(actorId), undefined);
  assertEnded(await move.request());
}

async function assertLost(move) {
  assert.equal(await move.settled, 'lost');
  assertEnded(await move.backlog);
  assertEnded(await move.queued);
  await move.source.host.serviceRelocation.drainActorJoinSources();
  assert.equal(move.leaves(), 0);
  assert.equal(move.preserves(), 0);
  assert.equal(move.source.host.actorManager.getState(actorId), undefined);
  assertEnded(await move.request());
}

const timeout = { timeout: 15_000 };

test('a leave notice before the missing authority confirms the Join', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  move.deliver();
  move.readMissing();
  await assertCommitted(move);
});

test('a leave notice after the missing authority confirms the Join', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  await move.waits();
  assert.equal(move.leaves(), 0);
  move.deliver();
  await assertCommitted(move);
});

test('a leave notice confirms the Join while its source is draining', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  await move.waits();
  const drained = move.source.host.serviceRelocation.drainActorJoinSources();
  move.deliver();
  await drained;
  await assertCommitted(move);
});

test('a confirmed Join leaves its source once when the cleanup fails', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  const actors = move.source.host.actorManager;
  const detach = actors.detachRelocationSource.bind(actors);
  t.mock.method(actors, 'detachRelocationSource', (state) => {
    detach(state);
    throw new Error('source cleanup failed');
  });
  move.deliver();
  move.readMissing();
  await assertCommitted(move);
});

for (const [end, expire] of [
  ['the Restore deadline', async (move) => move.expireRestore()],
  ['the source lease', async (move) => move.expireLease()],
  [
    'the Restore deadline after the target stops',
    async (move) => {
      await move.target.host.shutdown({ deadlineMs: 3_000 });
      await move.waits();
      move.expireRestore();
    }
  ]
])
  test(`a missing authority without a leave notice ends at ${end}`, timeout, async (t) => {
    const move = await destroyedAfterJoin(t);
    await move.waits();
    await expire(move);
    await assertLost(move);
  });

test('a leave notice of another move does not confirm the Join', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  await move.waits();
  const [meshName, sender, senderGeneration, leave] = move.notice;
  const changed = (fields) => [meshName, sender, senderGeneration, { ...leave, ...fields }];
  for (const notice of [
    [meshName, 'source', senderGeneration, leave],
    [meshName, sender, senderGeneration + 1n, leave],
    changed({ actorId: 'other' }),
    changed({ actorObjectGeneration: leave.actorObjectGeneration + 1n }),
    changed({ previousMembershipSpotId: 'other' }),
    changed({
      previousMembershipSpotObjectGeneration: leave.previousMembershipSpotObjectGeneration + 1n
    }),
    changed({ currentAuthorityOwnerGeneration: 1n })
  ]) {
    move.deliver(notice);
    await move.waits();
  }
  move.expireRestore();
  await assertLost(move);
});

test('a host stop ends the wait for a leave notice', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  await move.waits();
  const stopped = await move.source.host.shutdown({ deadlineMs: 400 });
  assert.equal(stopped.outcome, internal.ZLinkFrameworkTerminationOutcome.ForceStopped);
  assert.equal((await move.settled).name, 'ZLinkFrameworkException');
  const completion = await move.sourceJoined;
  assert.equal(completion.status, 'failed');
  assert.equal(completion.kind, Unavailable);
  assertEnded(await move.queued);
  assert.equal(move.leaves(), 0);
});
