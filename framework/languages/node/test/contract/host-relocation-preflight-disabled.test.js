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

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function createFixture(t, options = {}) {
  const mesh = `reloc-preflight-disabled-${randomUUID().slice(0, 8)}`;
  const locationStore = createEmptyInMemoryLocationStoreForTesting();
  const hooks = {
    onPinnedActorCreate: undefined
  };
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
      async create(context) {
        if (hooks.onPinnedActorCreate !== undefined) {
          await hooks.onPinnedActorCreate(context);
        }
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

    const registerDisabledFactories = startOptions.registerDisabledFactories !== false;
    const providers = [
      ActorStateAdapter,
      SpotStateAdapter,
      MovableActorFactory,
      Entry,
      MovableRoom,
      MovableActorPing,
      MovableRoomPing
    ];
    if (registerDisabledFactories) {
      providers.push(
        PinnedActorFactory,
        PinnedRoom,
        PinnedInstance,
        PinnedActorPing,
        PinnedRoomPing,
        PinnedInstancePing
      );
    }
    for (const type of providers) Injectable()(type);

    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => MovableActor,
      packetName: 'Ping'
    })(MovableActorPing);
    nest.zlinkSpotPacketHandler({ spot: () => MovableRoom, packetName: 'Ping' })(MovableRoomPing);
    if (registerDisabledFactories) {
      nest.zlinkEntrySpotActorRequestHandler({
        entrySpot: () => Entry,
        actor: () => PinnedActor,
        packetName: 'Ping'
      })(PinnedActorPing);
      nest.zlinkSpotPacketHandler({ spot: () => PinnedRoom, packetName: 'Ping' })(PinnedRoomPing);
      nest.zlinkSpotPacketHandler({ spot: () => PinnedInstance, packetName: 'Ping' })(
        PinnedInstancePing
      );
    }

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
    const objects = route
      .objects()
      .server()
      .addEntrySpot(Entry, entryActorType)
      .addActorFactory('movable-actor', MovableActorFactory, (factory) =>
        factory.preserveStateWith(ActorStateAdapter)
      )
      .addSpotFactory('movable-room', MovableRoom, (factory) =>
        factory.preserveStateWith(SpotStateAdapter)
      );
    if (startOptions.registerDisabledFactories !== false) {
      objects
        .addActorFactory('pinned-actor', PinnedActorFactory, (factory) =>
          factory.disableRelocation()
        )
        .addSpotFactory('pinned-room', PinnedRoom, (factory) => factory.disableRelocation())
        .addInstanceSpotFactory('pinned-instance', PinnedInstance, (factory) =>
          factory.disableRelocation()
        );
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
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    await until(
      () => host.status.state === framework.ZLinkFrameworkRuntimeState.Serving,
      `host ${label} did not reach Serving`
    );
    const descriptor = await until(
      async () =>
        (await app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY).listMeshNodeDescriptors(mesh)).items.find(
          (item) =>
            item.state === framework.ZLinkFrameworkRuntimeState.Serving &&
            String(item.rid).toLowerCase().includes(label.toLowerCase())
        ),
      `host ${label} descriptor was not published`
    );
    const rid = String(descriptor.rid);
    running.set(label, { app, host, rid });
    return { app, host, rid };
  }

  function attachPreflightControls(host) {
    let inOpenPreflight = false;
    const controls = {
      preflightCalls: 0,
      openReadinessReads: 0,
      prepareCalls: 0,
      rollbackCalls: 0,
      relocateCalls: 0,
      hooks: {
        onOpenReadinessRead: undefined,
        onBeforePrepare: undefined,
        onPreparedBeforeClose: undefined,
        onRollback: undefined
      }
    };
    const originalPreflight = host.preflightAutomaticPeerReadiness.bind(host);
    host.preflightAutomaticPeerReadiness = async (...args) => {
      controls.preflightCalls += 1;
      inOpenPreflight = true;
      try {
        return await originalPreflight(...args);
      } finally {
        inOpenPreflight = false;
      }
    };
    const locationRuntime = host.locationOwner.currentRuntime;
    const originalList = locationRuntime.listLiveMeshNodes.bind(locationRuntime);
    locationRuntime.listLiveMeshNodes = async (meshName, signal) => {
      const descriptors = await originalList(meshName, signal);
      if (
        inOpenPreflight &&
        signal === undefined &&
        controls.hooks.onOpenReadinessRead !== undefined
      ) {
        controls.openReadinessReads += 1;
        await controls.hooks.onOpenReadinessRead(descriptors, meshName);
      }
      return descriptors;
    };
    const originalPrepare = host.routeMeshCoordinator.prepareHostRetire.bind(
      host.routeMeshCoordinator
    );
    host.routeMeshCoordinator.prepareHostRetire = async (...args) => {
      controls.prepareCalls += 1;
      if (controls.hooks.onBeforePrepare !== undefined) {
        await controls.hooks.onBeforePrepare();
      }
      const prepared = await originalPrepare(...args);
      if (prepared === 'prepared' && controls.hooks.onPreparedBeforeClose !== undefined) {
        await controls.hooks.onPreparedBeforeClose();
      }
      return prepared;
    };
    const originalRollback = host.routeMeshCoordinator.rollbackHostRetire.bind(
      host.routeMeshCoordinator
    );
    host.routeMeshCoordinator.rollbackHostRetire = async (...args) => {
      controls.rollbackCalls += 1;
      const result = await originalRollback(...args);
      await controls.hooks.onRollback?.();
      return result;
    };
    const originalRelocate = host.routeMeshCoordinator.relocateHost.bind(host.routeMeshCoordinator);
    host.routeMeshCoordinator.relocateHost = async (...args) => {
      controls.relocateCalls += 1;
      return await originalRelocate(...args);
    };
    return controls;
  }

  async function queryStoreState(label) {
    const { app, rid } = running.get(label);
    const items = (await app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY).listMeshNodeDescriptors(mesh))
      .items;
    return items.find((item) => String(item.rid) === rid)?.state;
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
    attachPreflightControls,
    queryStoreState,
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
      const controls = fixture.attachPreflightControls(source.host);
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
      assert.equal(controls.prepareCalls, 0);
      assert.equal(controls.relocateCalls, 0);
      assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(
        await fixture.queryStoreState('source'),
        framework.ZLinkFrameworkRuntimeState.Serving
      );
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
      const controls = fixture.attachPreflightControls(source.host);
      const observer = recordStates(t, source.host);
      await fixture.createSpot('source', 'movable-room-1', 'movable-room');
      await fixture.askSpot('source', 'movable-room-1', 'seed');

      let spawned = false;
      controls.hooks.onOpenReadinessRead = async () => {
        if (spawned) return;
        spawned = true;
        if (kind === 'actor') {
          await fixture.createActor('source', 'pinned-late', 'pinned-actor');
        } else if (kind === 'user-spot') {
          await fixture.createSpot('source', 'pinned-room-late', 'pinned-room');
        } else {
          await fixture.activateInstanceSpot('source', 'pinned-inst-late', 'late');
        }
      };

      const result = await source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 5_000
      });
      await observer.stop();

      assert.equal(spawned, true);
      assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
      assert.equal(controls.prepareCalls, 0);
      assert.equal(controls.relocateCalls, 0);
      assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(
        await fixture.queryStoreState('source'),
        framework.ZLinkFrameworkRuntimeState.Serving
      );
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
    `host relocation blocks a disabled ${kind} completed during a succeeding readiness read without publishing retiring`,
    { timeout },
    async (t) => {
      const fixture = createFixture(t, {
        entryActorType: kind === 'actor' ? 'pinned-actor' : 'movable-actor'
      });
      const source = await fixture.start('source', {
        entryActorType: kind === 'actor' ? 'pinned-actor' : 'movable-actor'
      });
      await fixture.createSpot('source', 'movable-room-1', 'movable-room');
      const target = await fixture.start('target', {
        entryActorType: 'movable-actor',
        registerDisabledFactories: false
      });
      await fixture.awaitPeers('source', 1);
      const controls = fixture.attachPreflightControls(source.host);
      const observer = recordStates(t, source.host);

      let spawned = false;
      controls.hooks.onOpenReadinessRead = async (descriptors) => {
        if (spawned) return;
        const hasReadyTarget = descriptors.some(
          (item) =>
            item.state === framework.ZLinkFrameworkRuntimeState.Serving &&
            String(item.rid) === target.rid
        );
        assert.equal(hasReadyTarget, true, 'Expected target descriptor to be ready on first read');
        spawned = true;
        if (kind === 'actor') {
          await fixture.createActor('source', 'pinned-during-read', 'pinned-actor');
        } else if (kind === 'user-spot') {
          await fixture.createSpot('source', 'pinned-room-during-read', 'pinned-room');
        } else {
          const reply = await fixture.activateInstanceSpot(
            'source',
            'pinned-inst-during-read',
            'read'
          );
          assert.equal(reply.node, 'source');
        }
        assert.equal(source.host.serviceRelocation.hasDisabledRelocationObject(), true);
      };

      const result = await source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 5_000
      });
      await observer.stop();

      assert.equal(spawned, true);
      assert.equal(controls.openReadinessReads, 1);
      assert.equal(controls.prepareCalls, 0);
      assert.equal(controls.relocateCalls, 0);
      assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
      assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(
        await fixture.queryStoreState('source'),
        framework.ZLinkFrameworkRuntimeState.Serving
      );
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
    `host relocation blocks a disabled ${kind} caught by the closed preflight recheck after rolling back retiring`,
    { timeout },
    async (t) => {
      const fixture = createFixture(t, {
        entryActorType: kind === 'actor' ? 'pinned-actor' : 'movable-actor',
        pollingIntervalMs: 500
      });
      const source = await fixture.start('source', {
        entryActorType: kind === 'actor' ? 'pinned-actor' : 'movable-actor'
      });
      await fixture.createSpot('source', 'movable-room-1', 'movable-room');
      const target = await fixture.start('target', {
        entryActorType: 'movable-actor',
        registerDisabledFactories: false
      });
      await fixture.awaitPeers('source', 1);
      const controls = fixture.attachPreflightControls(source.host);
      const observer = recordStates(t, source.host);

      let spawned = false;
      let observedRetiringInStore = false;
      controls.hooks.onBeforePrepare = async () => {
        if (spawned) return;
        assert.equal(source.host.admission.isMembershipAdmissionOpen, true);
        assert.equal(
          await fixture.queryStoreState('source'),
          framework.ZLinkFrameworkRuntimeState.Serving
        );
        spawned = true;
        if (kind === 'actor') {
          await fixture.createActor('source', 'pinned-recheck', 'pinned-actor');
        } else if (kind === 'user-spot') {
          await fixture.createSpot('source', 'pinned-room-recheck', 'pinned-room');
        } else {
          const reply = await fixture.activateInstanceSpot(
            'source',
            'pinned-inst-recheck',
            'recheck'
          );
          assert.equal(reply.node, 'source');
        }
        assert.equal(source.host.serviceRelocation.hasDisabledRelocationObject(), true);
      };
      controls.hooks.onPreparedBeforeClose = async () => {
        observedRetiringInStore =
          (await fixture.queryStoreState('source')) ===
          framework.ZLinkFrameworkRuntimeState.Relocating;
      };

      const result = await source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 10_000
      });
      await observer.stop();

      assert.equal(spawned, true);
      assert.equal(observedRetiringInStore, true);
      assert.equal(target.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
      assert.equal(controls.preflightCalls, 1);
      assert.equal(controls.prepareCalls, 1);
      assert.equal(controls.rollbackCalls, 1);
      assert.equal(controls.relocateCalls, 0);
      assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      assert.equal(
        await fixture.queryStoreState('source'),
        framework.ZLinkFrameworkRuntimeState.Serving
      );
      assert.equal(
        observer.states.includes(framework.ZLinkFrameworkRuntimeState.Relocating),
        false,
        `Host must not enter Relocating: ${observer.states.join(' -> ')}`
      );
      assert.equal(source.host.admission.isMembershipAdmissionOpen, true);
      const createdSpot = await fixture.createSpot('source', 'post-block-room', 'movable-room');
      assert.ok(createdSpot !== undefined);
      const createdActor = await fixture.createActor(
        'source',
        'post-block-actor',
        kind === 'actor' ? 'pinned-actor' : 'movable-actor'
      );
      assert.equal(createdActor.status, 'created');
    }
  );
}

test(
  'host relocation proceeds when an in-flight disabled actor creation fails before settling',
  { timeout },
  async (t) => {
    const fixture = createFixture(t, { entryActorType: 'pinned-actor' });
    const source = await fixture.start('source', { entryActorType: 'pinned-actor' });
    await fixture.createSpot('source', 'movable-room-1', 'movable-room');
    await fixture.askSpot('source', 'movable-room-1', 'room-seed');
    await fixture.start('target', {
      entryActorType: 'movable-actor',
      registerDisabledFactories: false
    });
    await fixture.awaitPeers('source', 1);
    const controls = fixture.attachPreflightControls(source.host);

    const createEntered = deferred();
    const releaseCreate = deferred();
    fixture.hooks.onPinnedActorCreate = async (context) => {
      if (context.actorId !== 'pinned-inflight-fail') return;
      createEntered.resolve();
      await releaseCreate.promise;
      throw new Error('simulated disabled actor creation failure');
    };

    const createTask = fixture
      .createActor('source', 'pinned-inflight-fail', 'pinned-actor')
      .catch((error) => ({ status: 'threw', error }));
    await createEntered.promise;
    assert.equal(source.host.admission.hasActiveMembershipOperations, true);
    assert.equal(source.host.serviceRelocation.hasDisabledRelocationObject(), false);

    const relocateTask = source.host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 10_000
    });
    await until(
      () => !source.host.admission.isMembershipAdmissionOpen && controls.prepareCalls === 1,
      'Relocation must not block before an in-flight disabled actor creation settles'
    );
    assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);

    releaseCreate.resolve();
    const createResult = await createTask;
    assert.notEqual(createResult.status, 'created');
    assert.equal(await fixture.findActor('source', 'pinned-inflight-fail'), undefined);

    const result = await relocateTask;
    assert.equal(fixture.formatResult(result), 'Relocated/None');
    assert.deepEqual(await fixture.askSpot('target', 'movable-room-1', ''), {
      node: 'target',
      state: 'room-seed'
    });
  }
);

test(
  'host relocation blocks when an in-flight disabled actor creation succeeds before drain completes',
  { timeout },
  async (t) => {
    const fixture = createFixture(t, { entryActorType: 'pinned-actor' });
    const source = await fixture.start('source', { entryActorType: 'pinned-actor' });
    await fixture.createSpot('source', 'movable-room-1', 'movable-room');
    await fixture.start('target', {
      entryActorType: 'movable-actor',
      registerDisabledFactories: false
    });
    await fixture.awaitPeers('source', 1);
    const controls = fixture.attachPreflightControls(source.host);
    const observer = recordStates(t, source.host);

    const createEntered = deferred();
    const releaseCreate = deferred();
    fixture.hooks.onPinnedActorCreate = async (context) => {
      if (context.actorId !== 'pinned-inflight-ok') return;
      createEntered.resolve();
      await releaseCreate.promise;
    };

    const createTask = fixture.createActor('source', 'pinned-inflight-ok', 'pinned-actor');
    await createEntered.promise;
    assert.equal(source.host.admission.hasActiveMembershipOperations, true);
    assert.equal(source.host.serviceRelocation.hasDisabledRelocationObject(), false);

    const relocateTask = source.host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 10_000
    });
    await until(
      () => !source.host.admission.isMembershipAdmissionOpen && controls.prepareCalls === 1,
      'Relocation must wait for in-flight disabled actor creation to settle'
    );
    assert.equal(
      await fixture.queryStoreState('source'),
      framework.ZLinkFrameworkRuntimeState.Relocating
    );
    assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);

    releaseCreate.resolve();
    const createResult = await createTask;
    assert.equal(createResult.status, 'created');

    const result = await relocateTask;
    await observer.stop();

    assert.equal(fixture.formatResult(result), 'Blocked/RelocationDisabled');
    assert.equal(controls.preflightCalls, 1);
    assert.equal(controls.prepareCalls, 1);
    assert.equal(controls.rollbackCalls, 1);
    assert.equal(controls.relocateCalls, 0);
    assert.equal(source.host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
    assert.equal(
      await fixture.queryStoreState('source'),
      framework.ZLinkFrameworkRuntimeState.Serving
    );
    assert.equal(
      observer.states.includes(framework.ZLinkFrameworkRuntimeState.Relocating),
      false,
      `Host must not enter Relocating: ${observer.states.join(' -> ')}`
    );
    assert.equal(source.host.admission.isMembershipAdmissionOpen, true);
    const createdSpot = await fixture.createSpot('source', 'post-block-room', 'movable-room');
    assert.ok(createdSpot !== undefined);
  }
);

test(
  'host relocation moves a relocatable actor and user spot created during preflight wait',
  { timeout },
  async (t) => {
    const fixture = createFixture(t);
    const source = await fixture.start('source');
    const controls = fixture.attachPreflightControls(source.host);
    await fixture.createActor('source', 'actor-initial', 'movable-actor');
    await fixture.askActor('source', 'actor-initial', 's-initial');

    let createdDuringWait = false;
    let targetStarted = false;
    let targetTask;
    controls.hooks.onOpenReadinessRead = async () => {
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
    const controls = fixture.attachPreflightControls(source.host);
    const keptActor = await fixture.createActor('source', 'actor-kept', 'movable-actor');
    const removedActor = await fixture.createActor('source', 'actor-removed', 'movable-actor');
    await fixture.createSpot('source', 'room-removed', 'movable-room');
    await fixture.askActor('source', 'actor-kept', 's-kept');
    assert.equal(keptActor.status, 'created');
    assert.equal(removedActor.status, 'created');

    let removedDuringWait = false;
    let targetTask;
    controls.hooks.onOpenReadinessRead = async () => {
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
