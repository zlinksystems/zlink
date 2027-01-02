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
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');

const timeout = 60_000;
const objectId = 'moving-object';
const targetSpotId = 'target-room';
const initialState = 'written on the source';

class Write {
  constructor(state) {
    this.state = state;
  }
}

class Join {
  constructor(spotId) {
    this.spotId = spotId;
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

function createLocationStoreOnlyFixture(t, options = {}) {
  const mesh = `location-store-only-${randomUUID()}`;
  const locationStore = createEmptyInMemoryLocationStoreForTesting();
  const running = new Map();
  let joined;

  t.after(async () => {
    const closing = [...running.values()].reverse();
    running.clear();
    for (const { app } of closing) await app.close();
  });

  function registerServerTypes(label) {
    class Player {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
      onJoinCompleted(result) {
        joined?.(result);
      }
      write(request) {
        if (request.state !== '') this.state = request.state;
        return { node: label, state: this.state };
      }
    }
    class PlayerFactory {
      create(context) {
        return new Player(context);
      }
    }
    class PlayerState {
      async capture(actor) {
        return Buffer.from(actor.state, 'utf8');
      }
      async restore(actor, payload) {
        actor.state = Buffer.from(payload).toString('utf8');
      }
    }
    class Entry {
      onCreateActor() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
      onClosing(context) {
        return options.onRoomClosing?.(label, context);
      }
    }
    class Room {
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
    class RoomState {
      async capture(spot) {
        return Buffer.from(spot.state, 'utf8');
      }
      async restore(spot, payload) {
        spot.state = Buffer.from(payload).toString('utf8');
      }
    }
    class RoomWrite {
      handle(spot, request) {
        if (request.state !== '') spot.state = request.state;
        return { node: label, state: spot.state };
      }
    }
    class InstanceRoom {
      constructor(context) {
        this.context = context;
        this.state = '';
      }
    }
    class InstanceRoomState {
      async capture(spot) {
        return Buffer.from(spot.state, 'utf8');
      }
      async restore(spot, payload) {
        spot.state = Buffer.from(payload).toString('utf8');
      }
    }
    class InstanceRoomWrite {
      handle(spot, request) {
        if (request.state !== '') spot.state = request.state;
        return { node: label, state: spot.state };
      }
    }
    class RoomActorWrite {
      handle(_spot, actor, _context, request) {
        return actor.write(request);
      }
    }
    class LobbyWrite {
      handle(_spot, actor, _context, request) {
        return actor.write(request);
      }
    }
    class LobbyJoin {
      handle(_spot, actor, _context, request) {
        actor.context.joinSpot(request.spotId).defer();
        return 'scheduled';
      }
    }
    const providers = [
      PlayerFactory,
      PlayerState,
      Entry,
      Room,
      RoomState,
      RoomWrite,
      InstanceRoom,
      InstanceRoomState,
      InstanceRoomWrite,
      RoomActorWrite,
      LobbyWrite,
      LobbyJoin
    ];
    for (const type of providers) Injectable()(type);
    nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Write' })(RoomWrite);
    nest.zlinkSpotPacketHandler({ spot: () => InstanceRoom, packetName: 'Write' })(
      InstanceRoomWrite
    );
    nest.zlinkSpotActorRequestHandler({
      spot: () => Room,
      actor: () => Player,
      packetName: 'Write'
    })(RoomActorWrite);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Write'
    })(LobbyWrite);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(LobbyJoin);
    return {
      providers,
      PlayerFactory,
      PlayerState,
      Entry,
      Room,
      RoomState,
      InstanceRoom,
      InstanceRoomState
    };
  }

  async function start(label) {
    const types = registerServerTypes(label);
    const builder = nest.zlinkFramework().addLocationStore(locationStore);
    builder.configureDispatch().messageFlow('normal');
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(1_100)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').setRoutingIdPrefix(label);
    route.channel(mesh).server();
    route
      .objects()
      .server()
      .addEntrySpot(types.Entry, 'player')
      .addActorFactory('player', types.PlayerFactory, (factory) =>
        factory.preserveStateWith(types.PlayerState)
      )
      .addSpotFactory('room', types.Room, (factory) => factory.preserveStateWith(types.RoomState))
      .addInstanceSpotFactory('instance-room', types.InstanceRoom, (factory) =>
        factory.preserveStateWith(types.InstanceRoomState)
      );
    class App {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers: types.providers })(
      App
    );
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
      .observe(mesh, 8, t.signal)) {
      if (observed.status.isReady && observed.status.readyPeerCount >= count) return;
    }
    assert.fail(`host ${label} did not observe ${count} ready peer(s)`);
  }

  async function placement(label) {
    const { app } = running.get(label);
    for await (const observed of app
      .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
      .observe(mesh, 8, t.signal)) {
      return observed.status.placement;
    }
    assert.fail(`host ${label} did not report placement`);
  }

  async function awaitActiveActors(label, expected) {
    const { app } = running.get(label);
    for await (const observed of app
      .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
      .observe(mesh, 8, t.signal)) {
      if (observed.status.placement.activeActorCount === expected) return;
    }
    assert.fail(`host ${label} did not reach activeActorCount=${expected}`);
  }

  async function relocate(label) {
    const result = await running.get(label).host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 30_000
    });
    return `${framework.ZLinkFrameworkRelocationOutcome[result.outcome]}/${
      framework.ZLinkFrameworkRelocationReason[result.reason]
    }`;
  }

  return {
    mesh,
    start,
    awaitPeers,
    placement,
    awaitActiveActors,
    relocate,
    app: (label) => running.get(label).app,
    expectJoined: () => new Promise((resolve) => (joined = resolve)),
    askSpot: (label, spotId, state) =>
      running
        .get(label)
        .app.get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Write(state))
        .timeout(10_000)
        .submit(),
    askInstanceSpot: (label, spotId, state) =>
      running
        .get(label)
        .app.get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Write(state))
        .instanceSpot('instance-room')
        .inMesh(mesh)
        .timeout(10_000)
        .submit(),
    askActor: (label, actorId, state) =>
      running
        .get(label)
        .app.get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, new Write(state))
        .timeout(10_000)
        .submit()
  };
}

for (const moved of ['user-spot', 'instance-spot', 'actor']) {
  test(
    `host relocation moves a ${moved} with its state when only a Location Store is registered`,
    { timeout },
    async (t) => {
      const fixture = createLocationStoreOnlyFixture(t);
      const source = await fixture.start('source');
      if (moved === 'actor') {
        await source.app
          .get(nest.ZLINK_ACTOR_MANAGER)
          .create(objectId, 'player')
          .inMesh(fixture.mesh)
          .submit();
        assert.deepEqual(await fixture.askActor('source', objectId, initialState), {
          node: 'source',
          state: initialState
        });
      } else if (moved === 'instance-spot') {
        assert.deepEqual(await fixture.askInstanceSpot('source', objectId, initialState), {
          node: 'source',
          state: initialState
        });
      } else {
        await source.app
          .get(nest.ZLINK_SPOT_MANAGER)
          .getOrCreate(objectId, 'room')
          .inMesh(fixture.mesh)
          .submit();
        assert.deepEqual(await fixture.askSpot('source', objectId, initialState), {
          node: 'source',
          state: initialState
        });
      }
      const before = await fixture.placement('source');
      assert.equal(before.activeActorCount, moved === 'actor' ? 1 : 0);
      assert.equal(before.activeSpotCount, moved === 'actor' ? 0 : 1);

      await fixture.start('target');
      await fixture.awaitPeers('source', 1);

      assert.equal(await fixture.relocate('source'), 'Relocated/None');

      const after = await fixture.placement('source');
      assert.equal(after.activeActorCount, 0);
      assert.equal(after.activeSpotCount, 0);
      const expected = { node: 'target', state: initialState };
      if (moved === 'actor') {
        assert.deepEqual(await fixture.askActor('target', objectId, ''), expected);
        assert.deepEqual(await fixture.askActor('source', objectId, ''), expected);
      } else if (moved === 'instance-spot') {
        assert.deepEqual(await fixture.askInstanceSpot('target', objectId, ''), expected);
      } else {
        assert.deepEqual(await fixture.askSpot('target', objectId, ''), expected);
      }
    }
  );
}

test(
  'Actor joins a User Spot on another node with its state when only a Location Store is registered',
  { timeout },
  async (t) => {
    const fixture = createLocationStoreOnlyFixture(t);
    const source = await fixture.start('source');
    const created = await source.app
      .get(nest.ZLINK_ACTOR_MANAGER)
      .create(objectId, 'player')
      .inMesh(fixture.mesh)
      .submit();
    assert.deepEqual(await fixture.askActor('source', objectId, initialState), {
      node: 'source',
      state: initialState
    });
    const sourceRid = String(created.actor.nodeRid);
    source.app.get(nest.ZLINK_ROUTE_MESH_RUNTIME_OPTIONS).mesh(fixture.mesh).placementWeight = 0;
    const query = source.app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
    await until(
      async () =>
        (await query.listMeshNodeDescriptors(fixture.mesh)).items.some(
          (value) => String(value.rid) === sourceRid && value.placementWeight === 0
        ),
      'source descriptor with placementWeight=0 was not published'
    );

    const target = await fixture.start('target');
    await fixture.awaitPeers('source', 1);
    await fixture.awaitPeers('target', 1);
    const room = await target.app
      .get(nest.ZLINK_SPOT_MANAGER)
      .getOrCreate(targetSpotId, 'room')
      .inMesh(fixture.mesh)
      .submit();
    assert.notEqual(String(room.spot.nodeRid), sourceRid);

    const joined = fixture.expectJoined();
    assert.equal(
      await source.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(objectId, new Join(targetSpotId))
        .timeout(10_000)
        .submit(),
      'scheduled'
    );
    const completion = await joined;
    assert.equal(completion.status, 'accepted');
    assert.equal(String(completion.actor.nodeRid), String(room.spot.nodeRid));

    await fixture.awaitActiveActors('source', 0);
    const expected = { node: 'target', state: initialState };
    assert.deepEqual(await fixture.askActor('target', objectId, ''), expected);
    assert.deepEqual(await fixture.askActor('source', objectId, ''), expected);
  }
);

test(
  'relocated source Spot activeSpotCount is 0 before OnClosing(RelocationOut) completes',
  { timeout },
  async (t) => {
    let releaseClosing;
    const closingGate = new Promise((resolve) => {
      releaseClosing = resolve;
    });
    let closingFinished = false;
    const fixture = createLocationStoreOnlyFixture(t, {
      onRoomClosing: async (label, context) => {
        if (label === 'source' && context.reason === framework.ZLinkSpotCloseReason.RelocationOut) {
          await closingGate;
          closingFinished = true;
        }
      }
    });
    const source = await fixture.start('source');
    const spotManager = source.host.spotManager;
    let releaseFollow;
    const followGate = new Promise((resolve) => {
      releaseFollow = resolve;
    });
    let followEntered;
    const followEnteredPromise = new Promise((resolve) => {
      followEntered = resolve;
    });
    const handoff = spotManager.options.actorHandoffRuntime;
    const origWhenSettled = handoff.whenMessageFollowSettled.bind(handoff);
    handoff.whenMessageFollowSettled = async (departed) => {
      followEntered();
      await followGate;
      return origWhenSettled(departed);
    };

    try {
      await source.app
        .get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate(objectId, 'room')
        .inMesh(fixture.mesh)
        .submit();
      assert.deepEqual(await fixture.askSpot('source', objectId, initialState), {
        node: 'source',
        state: initialState
      });
      assert.equal((await fixture.placement('source')).activeSpotCount, 1);

      await fixture.start('target');
      await fixture.awaitPeers('source', 1);

      assert.equal(await fixture.relocate('source'), 'Relocated/None');
      await followEnteredPromise;
      assert.equal(closingFinished, false);

      assert.equal((await fixture.placement('source')).activeSpotCount, 0);
    } finally {
      releaseFollow();
      releaseClosing();
    }
  }
);
