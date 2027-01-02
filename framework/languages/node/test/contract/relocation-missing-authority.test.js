'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { Message } = require('@zlink-systems/zlink');
const telemetry = require('./helpers/telemetry-log-capture');
test.after(() => telemetry.close());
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
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const targetJoined = deferred();
  const sourceCompletions = [];
  const releaseReads = deferred();
  const cleanups = [];
  const left = deferred();
  const apps = [];
  let leaves = 0;
  t.after(async () => {
    for (const cleanup of cleanups.reverse()) cleanup();
    releaseReads.resolve();
    for (const app of apps.reverse()) await app.close();
  });

  class Player {
    constructor(context, role) {
      this.context = context;
      this.role = role;
    }

    onJoinCompleted(completion) {
      if (this.role === 'source') sourceCompletions.push(completion);
      else targetJoined.resolve(completion);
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
      .addLocationStore(provider);
    builder.configureDispatch().messageFlow('normal');
    builder.configureLocations().ownerLeaseFencingMarginMs(1_100).pollingIntervalMs(20);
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
  let seenRestoreDeadlineAtMs;
  let leaseExpired = false;
  let leaseHook;
  let clockOffsetMs = 0;
  let clockMocked = false;
  let deadlineChecks = 0;
  let preserves = 0;
  let missing = false;

  const ensureClockMock = () => {
    if (clockMocked) return;
    clockMocked = true;
    const realNow = performance.now.bind(performance);
    t.mock.method(performance, 'now', () => realNow() + clockOffsetMs);
  };

  const settle = runtime.settleSourceAuthority.bind(runtime);
  t.mock.method(
    runtime,
    'settleSourceAuthority',
    async (envelope, primary, to, deadlineAtFn, window, metric) => {
      seenRestoreDeadlineAtMs = deadlineAtFn();
      const deadlineAt = () => {
        deadlineChecks++;
        return restoreExpired ? -Infinity : deadlineAtFn();
      };
      try {
        const result = await settle(envelope, primary, to, deadlineAt, window, metric);
        settled.resolve(result);
        return result;
      } catch (error) {
        settled.resolve(error);
        throw error;
      }
    }
  );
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
    if (leaseHook !== undefined) return await leaseHook(lease, args[0], args[1]);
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
  const accepted = await targetJoined.promise;
  assert.equal(accepted.status, 'accepted');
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
    sourceCompletions,
    operationId: accepted.operationId,
    notice,
    deliver: (value = notice) => accept(...value),
    leaves: () => leaves,
    preserves: () => preserves,
    expireRestore: () => (restoreExpired = true),
    seenRestoreDeadlineAt: () => seenRestoreDeadlineAtMs,
    expireLease: () => (leaseExpired = true),
    onLeaseRead: (hook) => (leaseHook = hook),
    beforeClose: (cleanup) => cleanups.push(cleanup),
    advanceClock: (ms) => {
      ensureClockMock();
      clockOffsetMs += ms;
    },
    readMissing: () => releaseReads.resolve(),
    waitMissingRead: async () => {
      releaseReads.resolve();
      await missingRead.promise;
    },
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

test('a host stop records an unconfirmed Join without a source completion', timeout, async (t) => {
  await telemetry.observed();
  telemetry.reset();
  const move = await destroyedAfterJoin(t);
  await move.waits();
  const stopped = await move.source.host.shutdown({ deadlineMs: 400 });
  assert.equal(stopped.outcome, internal.ZLinkFrameworkTerminationOutcome.ForceStopped);
  assert.equal((await move.settled).name, 'ZLinkFrameworkException');
  await telemetry.observed();
  const errors = telemetry.records.filter(
    (record) => record.eventId === 'zlink.dispatch_error' && record.packetName === 'JoinSpot'
  );
  assert.equal(errors.length, 1);
  assert.equal(errors[0].actorId, actorId);
  assert.equal(errors[0].correlationId, `${move.operationId.high}:${move.operationId.low}`);
  assert.deepEqual(move.sourceCompletions, []);
  assertEnded(await move.queued);
  assert.equal(move.leaves(), 0);
});

function leaseWithRemaining(lease, remainingMs) {
  assert.equal(lease.kind, 'found');
  return {
    ...lease,
    leaseExpiresAt: new Date(lease.storeNow.getTime() + remainingMs)
  };
}

test('a leave notice after the Restore deadline does not confirm the Join', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  const entered = deferred();
  const release = deferred();
  move.beforeClose(() => {
    move.expireRestore();
    release.resolve();
  });
  move.onLeaseRead(async (lease) => {
    entered.resolve();
    await release.promise;
    return leaseWithRemaining(lease, 120_000);
  });
  await move.waitMissingRead();
  await entered.promise;
  const deadlineAt = move.seenRestoreDeadlineAt();
  assert.ok(Number.isFinite(deadlineAt));
  move.advanceClock(deadlineAt - performance.now() + 100);
  move.deliver();
  release.resolve();
  await assertLost(move);
});

test(
  'a leave notice after the source lease expires does not confirm the Join',
  timeout,
  async (t) => {
    const move = await destroyedAfterJoin(t);
    const entered = deferred();
    const release = deferred();
    move.onLeaseRead(async (lease) => {
      entered.resolve();
      await release.promise;
      return leaseWithRemaining(lease, 300);
    });
    await move.waitMissingRead();
    await entered.promise;
    move.advanceClock(400);
    move.deliver();
    release.resolve();
    await assertLost(move);
  }
);

for (const [label, beforeAdvance, expectCommit] of [
  ['before the deadline', 100, true],
  ['after the deadline', 400, false]
])
  test(`a leave notice arriving during a lease read is decided ${label}`, timeout, async (t) => {
    const move = await destroyedAfterJoin(t);
    const entered = deferred();
    const release = deferred();
    move.onLeaseRead(async (lease) => {
      entered.resolve();
      await release.promise;
      return leaseWithRemaining(lease, 300);
    });
    await move.waitMissingRead();
    await entered.promise;
    move.advanceClock(beforeAdvance);
    move.deliver();
    move.advanceClock(400 - beforeAdvance);
    release.resolve();
    if (expectCommit) await assertCommitted(move);
    else await assertLost(move);
  });

test(
  'a leave notice arriving before the Restore deadline confirms the Join when checked later',
  timeout,
  async (t) => {
    const move = await destroyedAfterJoin(t);
    const entered = deferred();
    const release = deferred();
    move.beforeClose(() => {
      move.expireRestore();
      release.resolve();
    });
    move.onLeaseRead(async (lease) => {
      entered.resolve();
      await release.promise;
      return leaseWithRemaining(lease, 120_000);
    });
    await move.waitMissingRead();
    await entered.promise;
    const deadlineAt = move.seenRestoreDeadlineAt();
    assert.ok(Number.isFinite(deadlineAt));
    move.advanceClock(deadlineAt - performance.now() - 1_000);
    move.deliver();
    move.advanceClock(2_000);
    assert.ok(performance.now() >= deadlineAt);
    release.resolve();
    await assertCommitted(move);
  }
);

test('the source lease expiry uses the renewed lease', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  const firstEntered = deferred();
  const firstRelease = deferred();
  const secondEntered = deferred();
  const secondRelease = deferred();
  let reads = 0;
  move.onLeaseRead(async (lease) => {
    reads++;
    if (reads === 1) {
      firstEntered.resolve();
      await firstRelease.promise;
      return leaseWithRemaining(lease, 300);
    }
    secondEntered.resolve();
    await secondRelease.promise;
    return leaseWithRemaining(lease, 2_000);
  });
  await move.waitMissingRead();
  await firstEntered.promise;
  firstRelease.resolve();
  await secondEntered.promise;
  move.advanceClock(400);
  move.deliver();
  secondRelease.resolve();
  await assertCommitted(move);
});

for (const [label, firstRemainingMs, expectCommit] of [
  ['expired', 300, false],
  ['valid', 2_000, true]
])
  test(
    `the source lease expiry keeps the last known value on an indeterminate read (${label})`,
    timeout,
    async (t) => {
      const move = await destroyedAfterJoin(t);
      const firstEntered = deferred();
      const firstRelease = deferred();
      const secondEntered = deferred();
      const secondRelease = deferred();
      let reads = 0;
      move.onLeaseRead(async (lease) => {
        reads++;
        if (reads === 1) {
          firstEntered.resolve();
          await firstRelease.promise;
          return leaseWithRemaining(lease, firstRemainingMs);
        }
        secondEntered.resolve();
        await secondRelease.promise;
        throw new Error('lease read indeterminate');
      });
      await move.waitMissingRead();
      await firstEntered.promise;
      firstRelease.resolve();
      await secondEntered.promise;
      move.advanceClock(400);
      move.deliver();
      secondRelease.resolve();
      if (expectCommit) await assertCommitted(move);
      else await assertLost(move);
    }
  );

for (const [label, afterDeadline, expectCommit] of [
  ['before the Restore deadline', false, true],
  ['after the Restore deadline', true, false]
])
  test(
    `an unreadable source lease decides against the Restore deadline (${label})`,
    timeout,
    async (t) => {
      const move = await destroyedAfterJoin(t);
      const entered = deferred();
      const release = deferred();
      move.beforeClose(() => {
        move.expireRestore();
        release.resolve();
      });
      move.onLeaseRead(async () => {
        entered.resolve();
        await release.promise;
        throw new Error('lease read indeterminate');
      });
      await move.waitMissingRead();
      await entered.promise;
      const deadlineAt = move.seenRestoreDeadlineAt();
      assert.ok(Number.isFinite(deadlineAt));
      move.advanceClock(
        afterDeadline
          ? deadlineAt - performance.now() + 100
          : deadlineAt - performance.now() - 1_000
      );
      move.deliver();
      if (!afterDeadline) move.advanceClock(2_000);
      release.resolve();
      if (expectCommit) await assertCommitted(move);
      else await assertLost(move);
    }
  );

for (const [label, makeLease] of [
  ['missing', () => ({ kind: 'missing' })],
  [
    'different generation',
    (lease) => ({
      ...lease,
      token: { ...lease.token, leaseGeneration: lease.token.leaseGeneration + 1n }
    })
  ],
  ['expired', (lease) => leaseWithRemaining(lease, 0)]
])
  test(
    `a ${label} source lease rejects a notice after the missing authority`,
    timeout,
    async (t) => {
      const move = await destroyedAfterJoin(t);
      const entered = deferred();
      const release = deferred();
      move.onLeaseRead(async (lease) => {
        entered.resolve();
        await release.promise;
        return makeLease(lease);
      });
      await move.waitMissingRead();
      await entered.promise;
      move.deliver();
      release.resolve();
      await assertLost(move);
    }
  );

test(
  'a missing source lease still confirms a notice before the missing authority',
  timeout,
  async (t) => {
    const move = await destroyedAfterJoin(t);
    move.onLeaseRead(async () => ({ kind: 'missing' }));
    move.deliver();
    move.readMissing();
    await assertCommitted(move);
  }
);

test('the first arrival time of a leave notice is kept', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  const entered = deferred();
  const release = deferred();
  move.onLeaseRead(async (lease) => {
    entered.resolve();
    await release.promise;
    return leaseWithRemaining(lease, 300);
  });
  await move.waitMissingRead();
  await entered.promise;
  move.advanceClock(100);
  move.deliver();
  move.advanceClock(300);
  move.deliver();
  release.resolve();
  await assertCommitted(move);
});

test('a late leave notice does not leave its source while draining', timeout, async (t) => {
  const move = await destroyedAfterJoin(t);
  const entered = deferred();
  const release = deferred();
  move.onLeaseRead(async (lease) => {
    entered.resolve();
    await release.promise;
    return leaseWithRemaining(lease, 300);
  });
  await move.waitMissingRead();
  await entered.promise;
  move.advanceClock(400);
  move.deliver();
  const drained = move.source.host.serviceRelocation.drainActorJoinSources();
  release.resolve();
  await assertLost(move);
  await drained;
});
