'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { setTimeout: wait } = require('node:timers/promises');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

const timeout = 60_000;

class Ping {
  constructor(state = '') {
    this.state = state;
  }
}

async function until(read, label, timeoutMs = 15_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const value = await read();
    if (value) return value;
    await wait(10);
  }
  assert.fail(label);
}

function recordStates(t, host) {
  const controller = new AbortController();
  const states = [host.status.state];
  const loop = (async () => {
    try {
      for await (const { status } of host.observe(controller.signal)) {
        states.push(status.state);
      }
    } catch (error) {
      if (!controller.signal.aborted) throw error;
    }
  })();
  t.after(async () => {
    controller.abort();
    await loop;
  });
  return {
    states,
    stop: async () => {
      controller.abort();
      await loop;
    }
  };
}

function createFixture(t, options = {}) {
  const mesh = `reloc-preflight-disabled-${randomUUID().slice(0, 8)}`;
  const innerStore = new ZLinkInMemoryProviderLocationStore();
  const hooks = {
    onMeshScan: undefined
  };
  const locationStore = new Proxy(innerStore, {
    get(target, prop, receiver) {
      if (prop === 'scan') {
        return async (request, signal) => {
          const result = await target.scan(request, signal);
          if (hooks.onMeshScan !== undefined && request.prefix.includes(mesh)) {
            await hooks.onMeshScan(result, request);
          }
          return result;
        };
      }
      const value = Reflect.get(target, prop, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    }
  });
  const running = new Map();

  t.after(async () => {
    const closing = [...running.values()].reverse();
    running.clear();
    for (const { app } of closing) await app.close();
  });

  async function start(label, startOptions = {}) {
    class ActorStateAdapter {
      async capture(actor) {
        return Buffer.from(actor.state, 'utf8');
      }
      async restore(actor, payload) {
        actor.state = Buffer.from(payload).toString('utf8');
      }
    }
    class SpotStateAdapter {
      async capture(spot) {
        return Buffer.from(spot.state, 'utf8');
      }
      async restore(spot, payload) {
        spot.state = Buffer.from(payload).toString('utf8');
      }
    }
    class MovableActor {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
      ping(request) {
        if (request.state !== '') this.state = request.state;
        return { node: label, state: this.state };
      }
    }
    class MovableActorFactory {
      create(context) {
        return new MovableActor(context);
      }
    }
    class PinnedActor {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
      ping(request) {
        if (request.state !== '') this.state = request.state;
        return { node: label, state: this.state };
      }
    }
    class PinnedActorFactory {
      create(context) {
        return new PinnedActor(context);
      }
    }
    class Entry {
      onCreateActor() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class MovableRoom {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class PinnedRoom {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class PinnedInstance {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
    }
    class MovableActorPing {
      handle(_spot, actor, _context, request) {
        return actor.ping(request);
      }
    }
    class PinnedActorPing {
      handle(_spot, actor, _context, request) {
        return actor.ping(request);
      }
    }
    class MovableRoomPing {
      handle(spot, request) {
        if (request.state !== '') spot.state = request.state;
        return { node: label, state: spot.state };
      }
    }
    class PinnedRoomPing {
      handle(spot, request) {
        if (request.state !== '') spot.state = request.state;
        return { node: label, state: spot.state };
      }
    }
    class PinnedInstancePing {
      handle(spot, request) {
        if (request.state !== '') spot.state = request.state;
        return { node: label, state: spot.state };
      }
    }

    const providers = [
      ActorStateAdapter,
      SpotStateAdapter,
      MovableActorFactory,
      PinnedActorFactory,
      Entry,
      MovableRoom,
      PinnedRoom,
      PinnedInstance,
      MovableActorPing,
      PinnedActorPing,
      MovableRoomPing,
      PinnedRoomPing,
      PinnedInstancePing
    ];
    for (const type of providers) Injectable()(type);

    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => MovableActor,
      packetName: 'Ping'
    })(MovableActorPing);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => PinnedActor,
      packetName: 'Ping'
    })(PinnedActorPing);
    nest.zlinkSpotPacketHandler({ spot: () => MovableRoom, packetName: 'Ping' })(MovableRoomPing);
    nest.zlinkSpotPacketHandler({ spot: () => PinnedRoom, packetName: 'Ping' })(PinnedRoomPing);
    nest.zlinkSpotPacketHandler({ spot: () => PinnedInstance, packetName: 'Ping' })(
      PinnedInstancePing
    );

    const builder = nest.zlinkFramework().addLocationStore(locationStore);
    builder
      .configureLocations()
      .pollingIntervalMs(options.pollingIntervalMs ?? 20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5_000)
      .ownerLeaseFencingMarginMs(1_100)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').setRoutingIdPrefix(label);
    route.channel(mesh).server();
    const entryActorType = startOptions.entryActorType ?? options.entryActorType ?? 'movable-actor';
    route
      .objects()
      .server()
      .addEntrySpot(Entry, entryActorType)
      .addActorFactory('movable-actor', MovableActorFactory, (factory) =>
        factory.preserveStateWith(ActorStateAdapter)
      )
      .addActorFactory('pinned-actor', PinnedActorFactory, (factory) => factory.disableRelocation())
      .addSpotFactory('movable-room', MovableRoom, (factory) =>
        factory.preserveStateWith(SpotStateAdapter)
      )
      .addSpotFactory('pinned-room', PinnedRoom, (factory) => factory.disableRelocation())
      .addInstanceSpotFactory('pinned-instance', PinnedInstance, (factory) =>
        factory.disableRelocation()
      );

    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    running.set(label, { app, host });
    await until(
      () => host.status.state === framework.ZLinkFrameworkRuntimeState.Serving,
      `host ${label} did not reach Serving`
    );
    return { app, host };
  }

  async function awaitPeers(label, count) {
    const { app } = running.get(label);
    for await (const observed of app
      .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
      .observe(mesh, 8, AbortSignal.timeout(15_000))) {
      if (observed.status.isReady && observed.status.readyPeerCount >= count) return;
    }
    assert.fail(`host ${label} did not observe ${count} ready peer(s)`);
  }

  function formatResult(result) {
    return `${framework.ZLinkFrameworkRelocationOutcome[result.outcome]}/${
      framework.ZLinkFrameworkRelocationReason[result.reason]
    }`;
  }

  return {
    mesh,
    hooks,
    start,
    awaitPeers,
    formatResult,
    createActor: (label, actorId, actorType = 'movable-actor') =>
      running
        .get(label)
        .app.get(nest.ZLINK_ACTOR_MANAGER)
        .create(actorId, actorType)
        .inMesh(mesh)
        .submit(),
    createSpot: (label, spotId, spotType = 'movable-room') =>
      running
        .get(label)
        .app.get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate(spotId, spotType)
        .inMesh(mesh)
        .submit(),
    destroyActor: (label, ref) => running.get(label).app.get(nest.ZLINK_ACTOR_MANAGER).destroy(ref),
    closeSpot: async (label, spotId) => {
      const spots = running.get(label).app.get(nest.ZLINK_SPOT_MANAGER);
      return spots.close(await spots.find(spotId));
    },
    findActor: (label, actorId) =>
      running.get(label).app.get(nest.ZLINK_ACTOR_MANAGER).find(actorId),
    findSpot: (label, spotId) => running.get(label).app.get(nest.ZLINK_SPOT_MANAGER).find(spotId),
    activateInstanceSpot: (label, spotId, state = '') =>
      running
        .get(label)
        .app.get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Ping(state))
        .instanceSpot('pinned-instance')
        .inMesh(mesh)
        .timeout(10_000)
        .submit(),
    askActor: (label, actorId, state = '') =>
      running
        .get(label)
        .app.get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, new Ping(state))
        .timeout(10_000)
        .submit(),
    askSpot: (label, spotId, state = '') =>
      running
        .get(label)
        .app.get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Ping(state))
        .timeout(10_000)
        .submit()
  };
}

for (const kind of ['actor', 'user-spot', 'instance-spot']) {
  test(
    `host relocation blocks an existing disabled ${kind} before entering Relocating`,
    { timeout },
    async (t) => {
      const fixture = createFixture(t, {
        entryActorType: kind === 'actor' ? 'pinned-actor' : 'movable-actor'
      });
      const source = await fixture.start('source');
      if (kind === 'actor') {
        await fixture.createActor('source', 'pinned-1', 'pinned-actor');
      } else if (kind === 'user-spot') {
        await fixture.createSpot('source', 'pinned-room-1', 'pinned-room');
      } else {
        await fixture.activateInstanceSpot('source', 'pinned-inst-1', 'initial');
      }
      await fixture.start('target');
      await fixture.awaitPeers('source', 1);
      const observer = recordStates(t, source.host);

      const result = await source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 5_000
      });
      await observer.stop();

      assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
      assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(
        observer.states.includes(framework.ZLinkFrameworkRuntimeState.Relocating),
        false,
        `Host must not enter Relocating: ${observer.states.join(' -> ')}`
      );
    }
  );
}

for (const kind of ['actor', 'user-spot', 'instance-spot']) {
  test(
    `host relocation blocks a disabled ${kind} created during preflight wait before entering Relocating`,
    { timeout },
    async (t) => {
      const fixture = createFixture(t, {
        entryActorType: kind === 'actor' ? 'pinned-actor' : 'movable-actor'
      });
      const source = await fixture.start('source');
      const observer = recordStates(t, source.host);
      await fixture.createSpot('source', 'movable-room-1', 'movable-room');
      await fixture.askSpot('source', 'movable-room-1', 'seed');

      let spawned = false;
      let spawnTask;
      fixture.hooks.onMeshScan = async () => {
        if (spawned) return;
        spawned = true;
        if (kind === 'actor') {
          spawnTask = fixture.createActor('source', 'pinned-late', 'pinned-actor');
        } else if (kind === 'user-spot') {
          spawnTask = fixture.createSpot('source', 'pinned-room-late', 'pinned-room');
        } else {
          spawnTask = fixture.activateInstanceSpot('source', 'pinned-inst-late', 'late');
        }
        await spawnTask;
      };

      const result = await source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 5_000
      });
      if (spawnTask !== undefined) await spawnTask;
      await observer.stop();

      assert.equal(spawned, true);
      assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
      assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(
        observer.states.includes(framework.ZLinkFrameworkRuntimeState.Relocating),
        false,
        `Host must not enter Relocating: ${observer.states.join(' -> ')}`
      );
    }
  );
}

test(
  'host relocation blocks a disabled actor caught by the closed preflight recheck before entering Relocating',
  { timeout },
  async (t) => {
    const fixture = createFixture(t, {
      entryActorType: 'pinned-actor',
      pollingIntervalMs: 500
    });
    const source = await fixture.start('source', { entryActorType: 'pinned-actor' });
    await fixture.createSpot('source', 'movable-room-1', 'movable-room');
    const target = await fixture.start('target', { entryActorType: 'movable-actor' });
    await fixture.awaitPeers('source', 1);
    const observer = recordStates(t, source.host);

    let spawned = false;
    fixture.hooks.onMeshScan = async (result) => {
      if (spawned) return;
      if (result.kind !== 'page' || result.value.items.length < 2) return;
      spawned = true;
      await fixture.createActor('source', 'pinned-recheck', 'pinned-actor');
    };

    const result = await source.host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 10_000
    });
    await observer.stop();

    assert.equal(spawned, true);
    assert.ok(target.host.status.state === framework.ZLinkFrameworkRuntimeState.Serving);
    assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
    assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
    assert.equal(
      observer.states.includes(framework.ZLinkFrameworkRuntimeState.Relocating),
      false,
      `Host must not enter Relocating: ${observer.states.join(' -> ')}`
    );
  }
);

test(
  'host relocation moves a relocatable actor and user spot created during preflight wait',
  { timeout },
  async (t) => {
    const fixture = createFixture(t);
    const source = await fixture.start('source');
    await fixture.createActor('source', 'actor-initial', 'movable-actor');
    await fixture.askActor('source', 'actor-initial', 's-initial');

    let createdDuringWait = false;
    let targetStarted = false;
    let targetTask;
    fixture.hooks.onMeshScan = async () => {
      if (createdDuringWait) return;
      createdDuringWait = true;
      await fixture.createActor('source', 'actor-added', 'movable-actor');
      await fixture.askActor('source', 'actor-added', 's-added');
      await fixture.createSpot('source', 'room-added', 'movable-room');
      await fixture.askSpot('source', 'room-added', 'r-added');
      if (!targetStarted) {
        targetStarted = true;
        targetTask = fixture.start('target');
      }
    };

    const result = await source.host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 20_000
    });
    await targetTask;

    assert.equal(createdDuringWait, true);
    assert.equal(fixture.formatResult(result), 'Relocated/None');
    assert.deepEqual(await fixture.askActor('target', 'actor-initial', ''), {
      node: 'target',
      state: 's-initial'
    });
    assert.deepEqual(await fixture.askActor('target', 'actor-added', ''), {
      node: 'target',
      state: 's-added'
    });
    assert.deepEqual(await fixture.askSpot('target', 'room-added', ''), {
      node: 'target',
      state: 'r-added'
    });
  }
);

test(
  'host relocation omits an actor destroyed and a spot closed during preflight wait',
  { timeout },
  async (t) => {
    const fixture = createFixture(t);
    const source = await fixture.start('source');
    const keptActor = await fixture.createActor('source', 'actor-kept', 'movable-actor');
    const removedActor = await fixture.createActor('source', 'actor-removed', 'movable-actor');
    await fixture.createSpot('source', 'room-removed', 'movable-room');
    await fixture.askActor('source', 'actor-kept', 's-kept');
    assert.equal(keptActor.status, 'created');
    assert.equal(removedActor.status, 'created');

    let removedDuringWait = false;
    let targetTask;
    fixture.hooks.onMeshScan = async () => {
      if (removedDuringWait) return;
      removedDuringWait = true;
      await fixture.destroyActor('source', removedActor.actor);
      assert.equal(await fixture.closeSpot('source', 'room-removed'), true);
      targetTask = fixture.start('target');
    };

    const result = await source.host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 20_000
    });
    await targetTask;

    assert.equal(removedDuringWait, true);
    assert.equal(fixture.formatResult(result), 'Relocated/None');
    assert.deepEqual(await fixture.askActor('target', 'actor-kept', ''), {
      node: 'target',
      state: 's-kept'
    });
    assert.equal(await fixture.findActor('target', 'actor-removed'), undefined);
    assert.equal(await fixture.findSpot('target', 'room-removed'), undefined);
  }
);
