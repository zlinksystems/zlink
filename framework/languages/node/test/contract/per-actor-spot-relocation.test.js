'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const {
  ActorLifecycleKind,
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const deferred = require('./helpers/deferred.cjs');

const timeout = 60_000;
const { PerActor, SpotWide } = framework.ZLinkUserSpotExecutionMode;

class Ask {}
class Hold {}
class Join {
  constructor(spotId) {
    this.spotId = spotId;
  }
}

async function until(read, label, timeoutMs = 15_000) {
  const end = Date.now() + timeoutMs;
  let failure;
  while (Date.now() < end) {
    try {
      const value = await read();
      if (value) return value;
    } catch (error) {
      failure = error;
    }
    await wait(5);
  }
  assert.fail(`${label}${failure === undefined ? '' : `: ${failure}`}`);
}

/**
 * Object hosts and the client hosts 'P' and 'Q' that share a Location Store. Every reply names the host
 * whose handler ran. A 'Hold' request keeps its handler running until the test releases it.
 */
function relocationHosts(t, executionMode = PerActor) {
  const mesh = `per-actor-${randomUUID()}`;
  const locationStore = new ZLinkInMemoryProviderLocationStore();
  const relocationStore = new MemoryRelocationStore();
  const running = new Map();
  const reads = [];
  const closings = [];
  const joins = [];
  const leaves = [];
  const disconnects = [];
  const joinResults = new Map();
  const holds = new Map();
  // Tests replace these to fail one step on a target.
  const hooks = { restoreActor: undefined, configureSpot: undefined };
  t.after(async () => {
    for (const { release } of holds.values()) release.resolve();
    for (const { app } of [...running.values()].reverse()) await app.close();
  });

  async function held(id) {
    const hold = holds.get(id);
    hold.started.resolve();
    await hold.release.promise;
  }

  function serverTypes(host) {
    class Player {
      turns = 0;
      constructor(context) {
        this.context = context;
      }
      onJoinCompleted(result) {
        joinResults.get(String(this.context.actorId)).resolve(result.status);
      }
    }
    class PlayerFactory {
      create(context) {
        return new Player(context);
      }
    }
    class PlayerState {
      capture(player) {
        return Uint8Array.of(player.turns);
      }
      async restore(player, state) {
        await hooks.restoreActor?.(String(player.context.actorId));
        player.turns = state[0];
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
      configure() {
        hooks.configureSpot?.();
      }
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: true };
      }
      onJoinedActor(actor) {
        joins.push(`${host} ${String(actor.context.actorId)}`);
      }
      onLeaveActor(actor) {
        leaves.push(`${host} ${String(actor.context.actorId)}`);
        hooks.leave?.();
      }
      onDisconnectActor(actor) {
        disconnects.push(`${host} ${actor.context.actorId}`);
      }
      async onClosing({ reason }) {
        closings.push({
          host,
          spotId: String(this.context.spotId),
          reason: framework.ZLinkSpotCloseReason[reason]
        });
      }
    }
    class SpotAsk {
      handle() {
        return { host };
      }
    }
    class SpotHold {
      async handle(spot) {
        await held(String(spot.context.spotId));
        return { host };
      }
    }
    class ActorAsk {
      handle(spot, actor) {
        actor.turns += 1;
        return { host, spot: String(spot.context.spotId), turns: actor.turns };
      }
    }
    class ActorHold {
      async handle(_spot, actor) {
        await held(String(actor.context.actorId));
        actor.turns += 1;
        return { host, turns: actor.turns };
      }
    }
    class ActorJoin {
      handle(_spot, actor, _context, packet) {
        const join =
          packet.spotId === ''
            ? actor.context.joinEntrySpot()
            : actor.context.joinSpot(packet.spotId);
        join.defer();
        return {};
      }
    }
    class EntryAsk {
      handle(_spot, actor) {
        actor.turns += 1;
        return { host, turns: actor.turns };
      }
    }
    class EntryHold extends ActorHold {}
    class EntryJoin extends ActorJoin {}
    const providers = [
      PlayerFactory,
      PlayerState,
      Entry,
      Room,
      SpotAsk,
      SpotHold,
      ActorAsk,
      ActorHold,
      ActorJoin,
      EntryAsk,
      EntryHold,
      EntryJoin
    ];
    for (const type of providers) Injectable()(type);
    const spot = () => Room;
    const actor = () => Player;
    nest.zlinkSpotPacketHandler({ spot, packetName: 'Ask' })(SpotAsk);
    nest.zlinkSpotPacketHandler({ spot, packetName: 'Hold' })(SpotHold);
    nest.zlinkSpotActorRequestHandler({ spot, actor, packetName: 'Ask' })(ActorAsk);
    nest.zlinkSpotActorRequestHandler({ spot, actor, packetName: 'Hold' })(ActorHold);
    nest.zlinkSpotActorRequestHandler({ spot, actor, packetName: 'Join' })(ActorJoin);
    for (const [packetName, handler] of [
      ['Ask', EntryAsk],
      ['Hold', EntryHold],
      ['Join', EntryJoin]
    ])
      nest.zlinkEntrySpotActorRequestHandler({ entrySpot: () => Entry, actor, packetName })(
        handler
      );
    return { providers, PlayerFactory, PlayerState, Entry, Room };
  }

  const storeOf = (host) =>
    new Proxy(locationStore, {
      get(store, name) {
        if (name !== 'read') return store[name]?.bind?.(store) ?? store[name];
        return (key, signal) => {
          reads.push({ host, key: key.value });
          return store.read(key, signal);
        };
      }
    });
  const client = (host, token) => running.get(host).app.get(token);
  const result = (value) =>
    `${framework.ZLinkFrameworkRelocationOutcome[value.outcome]}/${
      framework.ZLinkFrameworkRelocationReason[value.reason]
    }`;

  const hosts = {
    hooks,
    closings,
    joins,
    leaves,
    disconnects,
    async start(host, { actorType = 'player' } = {}) {
      const builder = nest
        .zlinkFramework()
        .addLocationStore(storeOf(host))
        .addRelocationStore(relocationStore);
      builder
        .configureLocations()
        .pollingIntervalMs(20)
        .ownerLeaseRenewIntervalMs(200)
        .ownerLeaseTtlMs(15_000)
        .ownerLeaseFencingMarginMs(500)
        .ownerLeaseRenewTimeoutMs(500);
      const route = builder
        .addRouteMesh(mesh)
        .listen('tcp://127.0.0.1:0')
        .setRoutingIdPrefix(host.toLowerCase());
      route.channel(mesh).server();
      let providers = [];
      if (host === 'P' || host === 'Q') route.objects().client();
      else {
        const types = serverTypes(host);
        providers = types.providers;
        route
          .objects()
          .server()
          .addEntrySpot(types.Entry, actorType)
          .addActorFactory(actorType, types.PlayerFactory, (factory) =>
            factory.preserveStateWith(types.PlayerState)
          )
          .addSpotFactory('room', types.Room, (factory) =>
            factory.executionMode(executionMode).recreateOnRelocation()
          );
      }
      class App {}
      Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      running.set(host, { app, host: app.get(nest.ZLINK_FRAMEWORK_RUNTIME) });
      await until(() => hosts.state(host) === 'Serving', `${host} did not reach Serving`);
    },
    /** Places a probe Spot on the host and returns once P's request reaches it. */
    async reachable(host) {
      const spots = client(host, nest.ZLINK_SPOT_MANAGER);
      for (let attempt = 0; attempt < 100; attempt++) {
        const probe = `probe-${host}-${attempt}`;
        await hosts.createSpot(host, probe);
        const placed = await until(() => hosts.askSpot(probe), `P did not reach ${probe}`);
        if (placed.host === host) return probe;
        assert.equal(await spots.close(await spots.find(probe)), true);
      }
      assert.fail(`no Spot was placed on ${host}`);
    },
    createSpot(host, spotId) {
      return client(host, nest.ZLINK_SPOT_MANAGER)
        .getOrCreate(spotId, 'room')
        .inMesh(mesh)
        .submit();
    },
    createActor(host, actorId) {
      return client(host, nest.ZLINK_ACTOR_MANAGER)
        .getOrCreate(actorId, 'player')
        .inMesh(mesh)
        .submit();
    },
    async joinActor(host, actorId, spotId) {
      await hosts.createActor(host, actorId);
      assert.equal(await hosts.requestJoin(actorId, spotId, host), 'accepted');
    },
    /** Asks an Actor to join a Spot and returns how the Join ended. */
    async requestJoin(actorId, spotId, from = 'P') {
      const joined = deferred();
      joinResults.set(actorId, joined);
      await hosts.askActor(actorId, new Join(spotId), from);
      return await joined.promise;
    },
    askSpot(spotId, packet = new Ask(), from = 'P') {
      return client(from, nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, packet)
        .timeout(20_000)
        .submit();
    },
    askActor(actorId, packet = new Ask(), from = 'P') {
      return client(from, nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, packet)
        .timeout(20_000)
        .submit();
    },
    /** Starts a handler that runs until `release()`; `reply` is its request. */
    async hold(id, ask) {
      const hold = { started: deferred(), release: deferred() };
      holds.set(id, hold);
      const reply = ask(id, new Hold());
      await Promise.race([hold.started.promise, reply]);
      return { reply, release: () => hold.release.resolve() };
    },
    /** How often the host read where this Spot or Actor is. */
    addressReads(host, id) {
      return reads.filter((read) => read.host === host && read.key.endsWith(`\0${id}`)).length;
    },
    closingsOf(spotId) {
      return closings
        .filter((closing) => closing.spotId === spotId)
        .map(({ host, reason }) => `${host} ${reason}`);
    },
    async waitForPeer(source, target) {
      const runtime = running.get(source).host.serviceRelocation;
      const rid = (host) =>
        running.get(host).host.serviceRelocation.requireMeshNode(mesh).status().routingId;
      await until(
        () => runtime.selectTarget(mesh, rid(source), undefined, [], undefined, rid(target)),
        `${source} cannot select ${target} yet`
      );
    },
    holdLocalDeparture(host) {
      // A local Join commits before its source leave callback. Let the Spot move between them.
      const manager = running.get(host).host.actorManager;
      const options = manager.options.joinCoordinator.localJoin.options;
      const leave = options.localSourceLeave;
      const release = deferred();
      holds.set('local departure', { release });
      t.mock.method(options, 'localSourceLeave', async (...args) => {
        await release.promise;
        return leave(...args);
      });
      return () => release.resolve();
    },
    actorSealed(host, actorId) {
      return running.get(host).host.actorManager.getState(actorId)?.isMoving === true;
    },
    runtime(host) {
      return running.get(host).host;
    },
    source(host, spotId) {
      return running.get(host).host.spotManager.resolveRelocationActivation(mesh, spotId);
    },
    disconnectMember(host, spotId, actorId) {
      const manager = running.get(host).host.spotManager;
      const activation = manager.resolveRelocationActivation(mesh, spotId);
      return manager.dispatchMeshSpotControl(
        mesh,
        { spotId: activation.spotId },
        {
          kindData: {
            kind: 'actorControl',
            lifecycleKind: ActorLifecycleKind.Disconnected,
            currentActor: { actorId }
          }
        }
      );
    },
    state(host) {
      return framework.ZLinkFrameworkRuntimeState[running.get(host).host.status.state];
    },
    async relocate(host) {
      return result(
        await running.get(host).host.relocate({
          mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
          deadlineMs: 20_000
        })
      );
    },
    async shutdown(host) {
      const { app, host: runtime } = running.get(host);
      const terminated = await runtime.shutdown({ deadlineMs: 10_000 });
      running.delete(host);
      await app.close();
      return framework.ZLinkFrameworkTerminationOutcome[terminated.outcome];
    }
  };
  return hosts;
}

/** Everything exists on A before the targets start, so placement cannot choose another host. */
async function sourceWithActors(t, actorIds, { spots = ['room'], targets = ['B'] } = {}) {
  const hosts = relocationHosts(t);
  await hosts.start('A');
  for (const spotId of spots) await hosts.createSpot('A', spotId);
  for (const actorId of actorIds) await hosts.joinActor('A', actorId, 'room');
  await hosts.start('P');
  await until(() => hosts.askSpot('room'), 'P did not reach the source');
  for (const target of targets) await hosts.start(target);
  hosts.probes = [];
  for (const target of targets) hosts.probes.push(await hosts.reachable(target));
  hosts.joins.length = 0;
  return hosts;
}

test(
  'a PerActor Spot moves first, then each Actor, and its source closes after the last Actor',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['first', 'last'], { spots: ['room', 'busy-room'] });
    // The other Spot's running handler keeps the first batch open after 'room' has moved.
    const spotHold = await hosts.hold('busy-room', hosts.askSpot);
    const relocation = hosts.relocate('A');
    await until(
      async () => (await hosts.askSpot('room')).host === 'B',
      'the Spot was not relocated to B'
    );

    // The Spot's authority is on B and both Actors are still on A.
    assert.deepEqual(await hosts.askActor('first'), { host: 'A', spot: 'room', turns: 1 });
    assert.deepEqual(await hosts.askActor('last'), { host: 'A', spot: 'room', turns: 1 });
    await hosts.createSpot('B', 'room');
    assert.deepEqual(await hosts.askSpot('room'), { host: 'B' });
    await hosts.joinActor('B', 'joiner', 'room');
    assert.deepEqual(hosts.joins, ['B joiner']);
    assert.deepEqual(await hosts.askActor('joiner'), { host: 'B', spot: 'room', turns: 1 });
    assert.deepEqual(hosts.closingsOf('room'), []);

    // One Actor moves while the running turn of the other keeps it on A.
    const actorHold = await hosts.hold('last', hosts.askActor);
    spotHold.release();
    assert.deepEqual(await spotHold.reply, { host: 'A' });
    await until(
      async () => (await hosts.askActor('first')).host === 'B',
      'the first Actor was not relocated to B'
    );
    assert.deepEqual(hosts.closingsOf('room'), []);
    await until(() => hosts.actorSealed('A', 'last'), 'the last Actor was not sealed');
    const queued = hosts.askActor('last');

    actorHold.release();
    assert.deepEqual(await actorHold.reply, { host: 'A', turns: 2 });
    assert.deepEqual(await queued, { host: 'B', spot: 'room', turns: 3 });
    assert.equal(await relocation, 'Relocated/None');
    assert.deepEqual(await hosts.askActor('last'), { host: 'B', spot: 'room', turns: 4 });
    assert.deepEqual(await hosts.askSpot('room'), { host: 'B' });
    await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
    assert.equal(await hosts.shutdown('A'), 'Stopped');
    assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
    assert.deepEqual(hosts.joins, ['B joiner']);
    assert.deepEqual(hosts.leaves, []);
  }
);

test(
  'messages sent to the old address after the source Spot closed reach the target',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['member']);
    await hosts.start('Q');
    const askFromQ = async () => [
      await hosts.askSpot('room', new Ask(), 'Q'),
      await hosts.askActor('member', new Ask(), 'Q')
    ];
    const before = await until(askFromQ, 'Q did not reach the source');
    assert.deepEqual(
      before.map(({ host }) => host),
      ['A', 'A']
    );
    const addressReads = () => ['room', 'member'].map((id) => hosts.addressReads('Q', id));
    const known = addressReads();
    assert.ok(known.every((count) => count > 0));

    assert.equal(await hosts.relocate('A'), 'Relocated/None');
    await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
    assert.deepEqual(
      (await askFromQ()).map(({ host }) => host),
      ['B', 'B']
    );
    // Q used the addresses it knew before the relocation, so A forwarded both requests.
    assert.deepEqual(addressReads(), known);
    assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
  }
);

for (const [name, mode] of [
  ['PerActor', PerActor],
  ['SpotWide', SpotWide]
]) {
  test(
    `a ${name} Spot without Actors relocates and closes its source once`,
    { timeout },
    async (t) => {
      const hosts = relocationHosts(t, mode);
      await hosts.start('A');
      await hosts.createSpot('A', 'room');
      await hosts.start('P');
      await until(() => hosts.askSpot('room'), 'P did not reach the source');
      await hosts.start('B');
      await hosts.reachable('B');
      assert.equal(await hosts.relocate('A'), 'Relocated/None');
      assert.deepEqual(await hosts.askSpot('room'), { host: 'B' });
      await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
      assert.equal(await hosts.shutdown('A'), 'Stopped');
      assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
    }
  );
}

test(
  'an Actor that fails to relocate after its Spot moved stays on the source',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['moves', 'stays']);
    hosts.hooks.restoreActor = (actorId) => {
      if (actorId === 'stays') throw new Error('the target rejects this Actor');
    };
    assert.equal(await hosts.relocate('A'), 'Blocked/RelocationFailed');
    assert.equal(hosts.state('A'), 'Error');
    assert.deepEqual(await hosts.askSpot('room'), { host: 'B' });
    assert.deepEqual(await hosts.askActor('moves'), { host: 'B', spot: 'room', turns: 1 });
    assert.deepEqual(await hosts.askActor('stays'), { host: 'A', spot: 'room', turns: 1 });
    assert.deepEqual(hosts.closingsOf('room'), []);
    assert.equal(await hosts.relocate('A'), 'Blocked/RuntimeNotReady');
    assert.equal(await hosts.shutdown('A'), 'Stopped');
    assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
  }
);

test(
  'a PerActor Spot that fails to relocate returns to the source with its Actors',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['member']);
    let rejected = 0;
    hosts.hooks.configureSpot = () => {
      rejected += 1;
      throw new Error('the target rejects this Spot');
    };
    assert.equal(await hosts.relocate('A'), 'Blocked/RelocationFailed');
    assert.ok(rejected > 0);
    assert.equal(hosts.state('A'), 'Serving');
    assert.deepEqual(await hosts.askSpot('room'), { host: 'A' });
    assert.deepEqual(await hosts.askActor('member'), { host: 'A', spot: 'room', turns: 1 });
    assert.deepEqual(hosts.closingsOf('room'), []);

    hosts.hooks.configureSpot = undefined;
    assert.equal(await hosts.relocate('A'), 'Relocated/None');
    assert.deepEqual(await hosts.askSpot('room'), { host: 'B' });
    assert.deepEqual(await hosts.askActor('member'), { host: 'B', spot: 'room', turns: 2 });
    await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
    assert.equal(await hosts.shutdown('A'), 'Stopped');
    assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
  }
);

test('every member Actor follows its PerActor Spot to one target', { timeout }, async (t) => {
  const actorIds = ['a', 'b', 'c', 'd', 'e', 'f'];
  const hosts = await sourceWithActors(t, actorIds, { targets: ['B', 'C'] });
  assert.equal(await hosts.relocate('A'), 'Relocated/None');
  const { host } = await hosts.askSpot('room');
  assert.notEqual(host, 'A');
  for (const actorId of actorIds)
    assert.deepEqual(await hosts.askActor(actorId), { host, spot: 'room', turns: 1 });
});

test('an Entry Spot Actor relocates after its current turn', { timeout }, async (t) => {
  const hosts = relocationHosts(t);
  await hosts.start('A');
  await hosts.createActor('A', 'entry-actor');
  await hosts.start('P');
  await until(() => hosts.askActor('entry-actor'), 'P did not reach the source');
  await hosts.start('B');
  await hosts.reachable('B');
  const { turns } = await hosts.askActor('entry-actor');
  const hold = await hosts.hold('entry-actor', hosts.askActor);
  const relocation = hosts.relocate('A');
  await until(() => hosts.actorSealed('A', 'entry-actor'), 'the Entry Spot Actor was not sealed');
  const queued = hosts.askActor('entry-actor');
  hold.release();
  assert.deepEqual(await hold.reply, { host: 'A', turns: turns + 1 });
  assert.deepEqual(await queued, { host: 'B', turns: turns + 2 });
  assert.equal(await relocation, 'Relocated/None');
});

test(
  'a member Actor that joins another Spot after its PerActor Spot moved ends the source Spot',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['leaver'], { spots: ['room', 'busy-room'] });
    const [otherSpot] = hosts.probes;
    const spotHold = await hosts.hold('busy-room', hosts.askSpot);
    const relocation = hosts.relocate('A');
    await until(
      async () => (await hosts.askSpot('room')).host === 'B',
      'the Spot was not relocated to B'
    );
    assert.equal(await hosts.requestJoin('leaver', otherSpot), 'accepted');
    assert.deepEqual(await hosts.askActor('leaver'), { host: 'B', spot: otherSpot, turns: 1 });
    await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
    assert.deepEqual(hosts.leaves, ['A leaver']);

    spotHold.release();
    assert.equal(await relocation, 'Relocated/None');
    assert.deepEqual(await hosts.askActor('leaver'), { host: 'B', spot: otherSpot, turns: 2 });
    assert.equal(await hosts.shutdown('A'), 'Stopped');
    assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
  }
);

test('a PerActor Spot picks a target that also supports its members', { timeout }, async (t) => {
  const hosts = await sourceWithActors(t, ['member'], { targets: [] });
  await hosts.start('B', { actorType: 'other' });
  await hosts.reachable('B');
  await hosts.waitForPeer('A', 'B');

  assert.equal(await hosts.relocate('A'), 'Blocked/RelocationFailed');
  assert.equal(hosts.state('A'), 'Serving');
  assert.deepEqual(await hosts.askSpot('room'), { host: 'A' });

  await hosts.start('C');
  await hosts.reachable('C');
  await hosts.waitForPeer('A', 'C');
  assert.equal(await hosts.relocate('A'), 'Relocated/None');
  assert.deepEqual(await hosts.askSpot('room'), { host: 'C' });
  assert.deepEqual(await hosts.askActor('member'), { host: 'C', spot: 'room', turns: 1 });
});

for (const failLeave of [false, true]) {
  const outcome = failLeave ? 'throws' : 'returns';
  test(
    `a same-node Join closes the relocated Spot when onLeaveActor ${outcome}`,
    { timeout },
    async (t) => {
      const hosts = await sourceWithActors(t, ['leaver'], {
        spots: ['room', 'busy-room'],
        targets: []
      });
      const releaseLeave = hosts.holdLocalDeparture('A');
      assert.equal(await hosts.requestJoin('leaver', ''), 'accepted');
      assert.deepEqual(await hosts.askActor('leaver'), { host: 'A', turns: 1 });
      await hosts.start('B');
      await hosts.reachable('B');
      await hosts.waitForPeer('A', 'B');
      const hold = await hosts.hold('busy-room', hosts.askSpot);
      const relocation = hosts.relocate('A');
      await until(async () => (await hosts.askSpot('room')).host === 'B', 'the Spot did not move');
      assert.deepEqual(hosts.closingsOf('room'), []);

      await until(() => hosts.source('A', 'room')?.isRelocated, 'the source seal did not commit');
      if (failLeave) {
        hosts.hooks.leave = () => {
          throw new Error('leave callback failed after commit');
        };
      }
      releaseLeave();
      await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
      assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
      assert.deepEqual(hosts.leaves, ['A leaver']);

      hold.release();
      await hold.reply;
      assert.equal(await relocation, 'Relocated/None');
    }
  );
}

test(
  'Core Disconnected reaches a remaining member after its Spot moved',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['member'], { spots: ['room', 'busy-room'] });
    const hold = await hosts.hold('busy-room', hosts.askSpot);
    const relocation = hosts.relocate('A');
    await until(async () => (await hosts.askSpot('room')).host === 'B', 'the Spot did not move');

    await until(() => hosts.source('A', 'room')?.isRelocated, 'the source seal did not commit');
    await hosts.disconnectMember('A', 'room', 'member');
    assert.deepEqual(hosts.disconnects, ['A member']);

    hold.release();
    await hold.reply;
    assert.equal(await relocation, 'Relocated/None');
  }
);

test(
  'Core Disconnected resolves membership after the preceding Joined turn',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['member'], { targets: [] });
    const source = hosts.source('A', 'room');
    const actor = source.resolveJoinedActor('member');
    source.commitActorDeparture('member');
    const lookup = t.mock.method(source, 'resolveJoinedActor');
    const release = deferred();
    const entered = deferred();
    const joined = source.serial.executeLifecycleOperation(async () => {
      entered.resolve();
      await release.promise;
      source.commitActorJoin(actor);
    });
    await entered.promise;
    const disconnected = hosts.disconnectMember('A', 'room', 'member');
    release.resolve();
    await joined;
    await disconnected;
    assert.equal(lookup.mock.calls[0].result?.context.actorId, 'member');
    assert.deepEqual(hosts.disconnects, ['A member']);

    // With no joined member the Core lifecycle resolver still knows the local Actor.
    source.commitActorDeparture('member');
    await hosts.disconnectMember('A', 'room', 'member');
    assert.deepEqual(hosts.disconnects, ['A member', 'A member']);
  }
);

test(
  'a relocated PerActor Spot closes once when its last member is lost',
  { timeout },
  async (t) => {
    const hosts = await sourceWithActors(t, ['last']);
    const source = hosts.source('A', 'room');
    const runtime = hosts.runtime('A');
    const settle = runtime.serviceRelocation.settleSourceAuthority.bind(runtime.serviceRelocation);
    let lost = 0;
    t.mock.method(runtime.serviceRelocation, 'settleSourceAuthority', async (...args) => {
      const result = await settle(...args);
      if (args[1].allocation.objectKind !== 'actor') return result;
      assert.equal(typeof result, 'object');
      assert.equal(source.isRelocated, true);
      assert.ok(source.resolveJoinedActor('last'));
      lost++;
      return 'lost';
    });

    assert.equal(await hosts.relocate('A'), 'Blocked/RelocationFailed');
    assert.equal(lost, 1);
    assert.equal(runtime.actorManager.getState('last'), undefined);
    await until(() => hosts.closingsOf('room').length > 0, 'the source Spot did not close');
    assert.equal(await hosts.shutdown('A'), 'Stopped');
    assert.deepEqual(hosts.closingsOf('room'), ['A RelocationOut']);
  }
);
