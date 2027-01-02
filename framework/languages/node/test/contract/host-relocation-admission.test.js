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
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason,
  ZLinkMessage,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/contracts');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { createFakeRelocationHost } = require('./helpers/fake-relocation-host');
const {
  ZLinkRetiringRollbackError
} = require('../../packages/framework/dist/runtime/host/route-mesh-runtime');
const {
  ZLinkRelocationStateIncompatibleError
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');

class Join {
  constructor(spotId) {
    this.spotId = spotId;
  }
}
class LeaveActor {
  constructor(actorId) {
    this.actorId = actorId;
  }
}
class Who {}

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function until(
  predicate,
  label = 'Expected runtime transition did not occur.',
  timeoutMs = 15_000
) {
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
        (peer) => String(peer.nodeRid) === peerRid && peer.state === framework.ZLinkPeerState.Ready
      )
    ) {
      return;
    }
  }
  assert.fail(`Peer route to '${peerRid}' did not become ready.`);
}

for (const executionMode of [
  ZLinkUserSpotExecutionMode.SpotWide,
  ZLinkUserSpotExecutionMode.PerActor
]) {
  const modeName = executionMode === ZLinkUserSpotExecutionMode.SpotWide ? 'SpotWide' : 'PerActor';

  test(
    `relocating host rejects leaveActor and both join directions while ${modeName} spot is unsealed`,
    { timeout: 60_000 },
    async (t) => {
      const nonce = randomUUID().slice(0, 8);
      const mesh = `reloc-admit-${modeName.toLowerCase()}-${nonce}`;
      const provider = new ZLinkInMemoryProviderLocationStore();
      const apps = [];
      const leaveCalls = [];
      const joinCompletions = [];
      const actorRefs = new Map();
      const captureStarted = deferred();
      const releaseCapture = deferred();
      let holdCaptureSpotId;

      t.after(async () => {
        releaseCapture.resolve();
        for (const app of apps.reverse()) await app.close();
      });

      async function start(label) {
        class Player {
          constructor(context) {
            this.context = context;
            actorRefs.set(context.actorId, this);
          }
          onJoinCompleted(c) {
            joinCompletions.push({
              host: label,
              actorId: this.context.actorId,
              status: c.status,
              kind: c.kind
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
          onLeaveActor(actor) {
            leaveCalls.push({ host: label, spot: 'entry', actorId: actor.context.actorId });
          }
        }
        class Room {
          onCreate() {
            return { accepted: true };
          }
          onActorJoin() {
            return { accepted: true };
          }
          onJoinedActor() {}
          onLeaveActor(actor) {
            leaveCalls.push({ host: label, spot: 'room', actorId: actor.context.actorId });
          }
        }
        class GuardState {
          async capture(spot) {
            if (
              holdCaptureSpotId !== undefined &&
              String(spot.context.spotId) === holdCaptureSpotId
            ) {
              holdCaptureSpotId = undefined;
              captureStarted.resolve();
              await releaseCapture.promise;
            }
            return new Uint8Array();
          }
          async restore() {}
        }
        class JoinHandler {
          handle(_spot, actor, _ctx, req) {
            actor.context
              .joinSpot(req.spotId, ZLinkMessage.from({ from: label }))
              .timeout(5_000)
              .defer();
            return { started: true };
          }
        }
        class LeaveHandler {
          async handle(spot, req) {
            const actor = actorRefs.get(req.actorId);
            assert.ok(actor, `actor ${req.actorId} must exist`);
            await spot.context.leaveActor(actor);
            return { left: true };
          }
        }
        class WhoHandler {
          handle(spot) {
            return { host: label, spotId: String(spot.context.spotId) };
          }
        }
        const providers = [
          PlayerFactory,
          Entry,
          Room,
          GuardState,
          JoinHandler,
          LeaveHandler,
          WhoHandler
        ];
        for (const type of providers) Injectable()(type);
        nest.zlinkEntrySpotActorRequestHandler({
          entrySpot: () => Entry,
          actor: () => Player,
          packetName: 'Join'
        })(JoinHandler);
        nest.zlinkSpotActorRequestHandler({
          spot: () => Room,
          actor: () => Player,
          packetName: 'Join'
        })(JoinHandler);
        nest.zlinkEntrySpotActorRequestHandler({
          entrySpot: () => Entry,
          actor: () => Player,
          packetName: 'Who'
        })(WhoHandler);
        nest.zlinkSpotActorRequestHandler({
          spot: () => Room,
          actor: () => Player,
          packetName: 'Who'
        })(WhoHandler);
        nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'LeaveActor' })(LeaveHandler);

        const builder = nest.zlinkFramework().addLocationStore(provider);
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
        route
          .objects()
          .server()
          .addEntrySpot(Entry, 'player')
          .addActorFactory('player', PlayerFactory, (factory) => factory.recreateOnRelocation())
          .addSpotFactory('room', Room, (factory) => {
            if (executionMode === ZLinkUserSpotExecutionMode.PerActor) {
              factory.executionMode(executionMode).recreateOnRelocation();
            } else {
              factory.executionMode(executionMode).preserveStateWith(GuardState);
            }
          });
        if (executionMode === ZLinkUserSpotExecutionMode.PerActor) {
          class HoldSpot {
            onCreate() {
              return { accepted: true };
            }
          }
          Injectable()(HoldSpot);
          providers.push(HoldSpot);
          route
            .objects()
            .server()
            .addSpotFactory('hold', HoldSpot, (factory) => factory.preserveStateWith(GuardState));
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
            (item) =>
              item.state === 1 && String(item.rid).toLowerCase().includes(label.toLowerCase())
          )
        );
        return { app, host, descriptor, rid: String(descriptor.rid), label };
      }

      const source = await start('source');
      const sourceSpots = source.app.get(nest.ZLINK_SPOT_MANAGER);
      const sourceActors = source.app.get(nest.ZLINK_ACTOR_MANAGER);
      const holdSpotId = `hold-${nonce}`;
      const userSpotId = `room-${nonce}`;
      const joinedActorId = `joined-${nonce}`;
      const localJoinActorId = `local-join-${nonce}`;
      const remoteJoinActorId = `remote-join-${nonce}`;

      await sourceSpots
        .getOrCreate(
          holdSpotId,
          executionMode === ZLinkUserSpotExecutionMode.PerActor ? 'hold' : 'room'
        )
        .inMesh(mesh)
        .submit();
      await sourceSpots.getOrCreate(userSpotId, 'room').inMesh(mesh).submit();
      await sourceActors.getOrCreate(joinedActorId, 'player').inMesh(mesh).submit();
      await sourceActors.getOrCreate(localJoinActorId, 'player').inMesh(mesh).submit();

      await source.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(joinedActorId, new Join(userSpotId))
        .timeout(5_000)
        .submit();
      await until(() =>
        joinCompletions.some((c) => c.actorId === joinedActorId && c.status === 'accepted')
      );

      const target = await start('target');
      await Promise.all([
        waitForPeer(source.app, mesh, target.rid),
        waitForPeer(target.app, mesh, source.rid)
      ]);
      const targetSpotId = `target-room-${nonce}`;
      await target.app
        .get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate(targetSpotId, 'room')
        .inMesh(mesh)
        .submit();
      await target.app
        .get(nest.ZLINK_ACTOR_MANAGER)
        .getOrCreate(remoteJoinActorId, 'player')
        .inMesh(mesh)
        .submit();

      leaveCalls.length = 0;
      // Hold the first relocation unit before it seals userSpotId or localJoinActorId so
      // all three requests hit source while host state is Relocating and unsealed.
      const originalRelocateStandalone = source.host.serviceRelocation.relocateStandaloneActor.bind(
        source.host.serviceRelocation
      );
      const originalRelocatePerActorShell =
        source.host.serviceRelocation.relocatePerActorSpotShell.bind(source.host.serviceRelocation);
      let heldOnce = false;
      const holdGate = async () => {
        if (!heldOnce) {
          heldOnce = true;
          captureStarted.resolve();
          await releaseCapture.promise;
        }
      };
      if (executionMode === ZLinkUserSpotExecutionMode.PerActor) {
        source.host.serviceRelocation.relocatePerActorSpotShell = async (...args) => {
          await holdGate();
          return originalRelocatePerActorShell(...args);
        };
      } else {
        source.host.serviceRelocation.relocateStandaloneActor = async (...args) => {
          await holdGate();
          return originalRelocateStandalone(...args);
        };
      }
      const relocating = source.host.relocate({
        mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 20_000
      });
      await captureStarted.promise;
      assert.equal(source.host.status.state, ZLinkFrameworkRuntimeState.Relocating);

      // 1. LeaveActor on the unsealed User Spot must return Unavailable without invoking OnLeaveActor.
      let leaveResult;
      try {
        await source.app
          .get(nest.ZLINK_SPOT_OUTBOUND)
          .requestToSpot(userSpotId, new LeaveActor(joinedActorId))
          .timeout(3_000)
          .submit();
        leaveResult = 'ACCEPTED';
      } catch (err) {
        leaveResult = err instanceof ZLinkFrameworkException ? err.kind : String(err);
      }

      // 2. Local Actor Join to another node's Spot must finish with Failed(Unavailable).
      const beforeLocal = joinCompletions.length;
      await source.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(localJoinActorId, new Join(targetSpotId))
        .timeout(3_000)
        .submit();
      await until(
        () => joinCompletions.length > beforeLocal,
        'Expected local join failure completion'
      );
      const localOutcome = joinCompletions
        .slice(beforeLocal)
        .find((c) => c.actorId === localJoinActorId);

      // 3. Remote Actor Join to this host's unsealed User Spot must finish with Failed(Unavailable).
      const beforeRemote = joinCompletions.length;
      await target.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(remoteJoinActorId, new Join(userSpotId))
        .timeout(3_000)
        .submit();
      await until(
        () => joinCompletions.length > beforeRemote,
        'Expected remote join failure completion'
      );
      const remoteOutcome = joinCompletions
        .slice(beforeRemote)
        .find((c) => c.actorId === remoteJoinActorId);

      assert.equal(leaveResult, ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(localOutcome?.status, 'failed');
      assert.equal(localOutcome?.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(remoteOutcome?.status, 'failed');
      assert.equal(remoteOutcome?.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(leaveCalls.filter((c) => c.spot === 'room').length, 0);

      releaseCapture.resolve();
      const moved = await relocating;
      assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Relocated);

      const whoJoined = await target.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(joinedActorId, { kind: 'Who' })
        .timeout(5_000)
        .submit()
        .catch(() => undefined);
      assert.ok(whoJoined === undefined || whoJoined.host === 'target');
    }
  );
}

test(
  'relocate waits for previously accepted join before entering Relocating',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const mesh = `reloc-wait-${nonce}`;
    const provider = new ZLinkInMemoryProviderLocationStore();
    const apps = [];
    const joinEntered = deferred();
    const releaseJoin = deferred();
    const joinCompletions = [];
    const stateHistory = [];
    let holdJoin = true;

    t.after(async () => {
      releaseJoin.resolve();
      for (const app of apps.reverse()) await app.close();
    });

    async function start(label, withRoom) {
      class Player {
        constructor(context) {
          this.context = context;
        }
        onJoinCompleted(c) {
          joinCompletions.push({ host: label, actorId: this.context.actorId, status: c.status });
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
        async onActorJoin() {
          if (holdJoin) {
            holdJoin = false;
            joinEntered.resolve();
            await releaseJoin.promise;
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
      const providers = withRoom
        ? [PlayerFactory, Entry, Room, JoinHandler]
        : [PlayerFactory, Entry, JoinHandler];
      for (const type of providers) Injectable()(type);
      nest.zlinkEntrySpotActorRequestHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);

      const builder = nest.zlinkFramework().addLocationStore(provider);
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
      return { app, host, descriptor, rid: String(descriptor.rid) };
    }

    const source = await start('source', false);
    const actorId = `moving-actor-${nonce}`;
    const stayingActorId = `staying-actor-${nonce}`;
    await source.app
      .get(nest.ZLINK_ACTOR_MANAGER)
      .getOrCreate(actorId, 'player')
      .inMesh(mesh)
      .submit();
    await source.app
      .get(nest.ZLINK_ACTOR_MANAGER)
      .getOrCreate(stayingActorId, 'player')
      .inMesh(mesh)
      .submit();

    const target = await start('target', true);
    await Promise.all([
      waitForPeer(source.app, mesh, target.rid),
      waitForPeer(target.app, mesh, source.rid)
    ]);
    const targetSpotId = `target-room-${nonce}`;
    await target.app
      .get(nest.ZLINK_SPOT_MANAGER)
      .getOrCreate(targetSpotId, 'room')
      .inMesh(mesh)
      .submit();

    const joinCall = source.app
      .get(nest.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorId, new Join(targetSpotId))
      .timeout(10_000)
      .submit();
    await joinEntered.promise;

    const relocating = source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 20_000
    });
    await new Promise((resolve) => setTimeout(resolve, 150));
    stateHistory.push(source.host.status.state);
    assert.notEqual(
      source.host.status.state,
      ZLinkFrameworkRuntimeState.Relocating,
      'Host must stay out of Relocating until the accepted Join finishes'
    );

    releaseJoin.resolve();
    const joinReply = await joinCall;
    assert.deepEqual(joinReply, { started: true });
    await until(() =>
      joinCompletions.some((c) => c.actorId === actorId && c.status === 'accepted')
    );
    const moved = await relocating;
    assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.ok(
      joinCompletions.some(
        (c) => c.host === 'target' && c.actorId === actorId && c.status === 'accepted'
      )
    );
  }
);

test('membership operation scheduled from completed async context is rejected after gate closes', async () => {
  const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
  const gate = new ZLinkRuntimeAdmissionGate();
  let timerFired;
  const timerDone = new Promise((resolve) => {
    timerFired = resolve;
  });

  await gate.runMembershipOperation('Outer operation', async () => {
    setTimeout(() => {
      try {
        const release = gate.claimMembershipOperation('Later Join');
        release();
        timerFired('ACCEPTED');
      } catch (error) {
        timerFired(error instanceof ZLinkFrameworkException ? error.kind : String(error));
      }
    }, 30);
  });

  gate.closeMembershipAdmission();
  await gate.awaitMembershipDrain();
  assert.equal(await timerDone, ZLinkFrameworkErrorKind.Unavailable);
});

test('nested cross-gate async context rejects timer on outer gate after outer gate closes', async () => {
  const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
  const outerGate = new ZLinkRuntimeAdmissionGate();
  const innerGate = new ZLinkRuntimeAdmissionGate();
  let timerFired;
  const timerDone = new Promise((resolve) => {
    timerFired = resolve;
  });

  await outerGate.runMembershipOperation('Outer operation', async () => {
    await innerGate.runMembershipOperation('Inner operation', async () => {
      setTimeout(() => {
        try {
          const release = outerGate.claimMembershipOperation('Later Join on outer');
          release();
          timerFired('ACCEPTED');
        } catch (error) {
          timerFired(error instanceof ZLinkFrameworkException ? error.kind : String(error));
        }
      }, 30);
    });
  });

  outerGate.closeMembershipAdmission();
  await outerGate.awaitMembershipDrain();
  assert.equal(await timerDone, ZLinkFrameworkErrorKind.Unavailable);
});

async function queryHostStoreState(host, mesh) {
  const items = (
    await host.app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY).listMeshNodeDescriptors(mesh)
  ).items;
  return items.find((i) => String(i.rid) === host.rid)?.state;
}

async function startHeldJoinPair(t, nonce) {
  const mesh = `reloc-wait-${nonce}`;
  const provider = new ZLinkInMemoryProviderLocationStore();
  const apps = [];
  const joinEntered = deferred();
  const releaseJoin = deferred();
  let holdJoin = true;

  t.after(async () => {
    releaseJoin.resolve();
    for (const app of apps.reverse()) await app.close();
  });

  async function start(label, withRoom) {
    class Player {
      constructor(context) {
        this.context = context;
      }
      onJoinCompleted() {}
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
      async onActorJoin() {
        if (holdJoin) {
          holdJoin = false;
          joinEntered.resolve();
          await releaseJoin.promise;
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
    const providers = withRoom
      ? [PlayerFactory, Entry, Room, JoinHandler]
      : [PlayerFactory, Entry, JoinHandler];
    for (const type of providers) Injectable()(type);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(JoinHandler);

    const builder = nest.zlinkFramework().addLocationStore(provider);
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
    return { app, host, descriptor, rid: String(descriptor.rid) };
  }

  const source = await start('source', false);
  const actorId = `moving-actor-${nonce}`;
  const stayingActorId = `staying-actor-${nonce}`;
  await source.app
    .get(nest.ZLINK_ACTOR_MANAGER)
    .getOrCreate(actorId, 'player')
    .inMesh(mesh)
    .submit();
  await source.app
    .get(nest.ZLINK_ACTOR_MANAGER)
    .getOrCreate(stayingActorId, 'player')
    .inMesh(mesh)
    .submit();

  const target = await start('target', true);
  await Promise.all([
    waitForPeer(source.app, mesh, target.rid),
    waitForPeer(target.app, mesh, source.rid)
  ]);
  const targetSpotId = `target-room-${nonce}`;
  await target.app
    .get(nest.ZLINK_SPOT_MANAGER)
    .getOrCreate(targetSpotId, 'room')
    .inMesh(mesh)
    .submit();

  const joinCall = source.app
    .get(nest.ZLINK_ACTOR_CLIENT)
    .requestToActor(actorId, new Join(targetSpotId))
    .timeout(10_000)
    .submit();
  await joinEntered.promise;
  return { mesh, source, target, joinCall, releaseJoin };
}

test(
  'relocation deadline during accepted membership drain restores Serving descriptor in store',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const { mesh, source, joinCall, releaseJoin } = await startHeldJoinPair(t, nonce);
    const before = await queryHostStoreState(source, mesh);
    assert.equal(before, ZLinkFrameworkRuntimeState.Serving);
    const relocating = source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 1_500
    });
    const observedRetiring = await until(async () => {
      const state = await queryHostStoreState(source, mesh);
      return state === ZLinkFrameworkRuntimeState.Relocating ? state : undefined;
    }, 'Store descriptor did not transition to Relocating during relocation preparation');
    assert.equal(observedRetiring, ZLinkFrameworkRuntimeState.Relocating);
    const moved = await relocating;
    assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(moved.reason, ZLinkFrameworkRelocationReason.DeadlineExceeded);
    assert.equal(source.host.status.state, ZLinkFrameworkRuntimeState.Serving);
    releaseJoin.resolve();
    await joinCall.catch(() => {});
    const after = await until(async () => {
      const state = await queryHostStoreState(source, mesh);
      return state === ZLinkFrameworkRuntimeState.Serving ? state : undefined;
    }, 'Serving host descriptor was not restored in the store');
    assert.equal(after, ZLinkFrameworkRuntimeState.Serving);
  }
);

test(
  'shutdown during accepted membership drain preserves monotonic runtime state and closed admission',
  { timeout: 60_000 },
  async (t) => {
    const nonce = randomUUID().slice(0, 8);
    const { mesh, source, releaseJoin } = await startHeldJoinPair(t, nonce);
    const before = await queryHostStoreState(source, mesh);
    assert.equal(before, ZLinkFrameworkRuntimeState.Serving);
    const relocating = source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 20_000
    });
    await until(
      async () =>
        !source.host.admission.isMembershipAdmissionOpen &&
        (await queryHostStoreState(source, mesh)) === ZLinkFrameworkRuntimeState.Relocating,
      'Relocation did not reach accepted membership drain wait with Relocating descriptor'
    );
    const states = [];
    let reopenedAfterShutdown = false;
    const originalSetState = source.host.setRuntimeState.bind(source.host);
    source.host.setRuntimeState = (state) => {
      originalSetState(state);
      states.push([state, source.host.admission.isMembershipAdmissionOpen]);
    };
    const originalOpen = source.host.admission.openMembershipAdmission.bind(source.host.admission);
    source.host.admission.openMembershipAdmission = () => {
      reopenedAfterShutdown = true;
      return originalOpen();
    };
    const stopping = source.host.shutdown({ deadlineMs: 15_000 });
    // Relocation must abort its membership drain wait on shutdown before the Join is released.
    const moved = await Promise.race([
      relocating,
      new Promise((_, reject) =>
        setTimeout(() => reject(new Error('Relocation did not stop waiting on shutdown')), 5_000)
      )
    ]);
    assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(moved.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
    releaseJoin.resolve();
    await stopping;
    assert.equal(reopenedAfterShutdown, false);
    assert.ok(states.length > 0);
    for (let i = 0; i < states.length; i++) {
      assert.equal(states[i][1], false, `Admission reopened at index ${i}`);
      if (i > 0) {
        assert.ok(
          states[i][0] >= states[i - 1][0],
          `State regressed at index ${i}: ${JSON.stringify(states)}`
        );
      }
    }
  }
);

async function createPreflightLoopHost(
  t,
  {
    initialWork = false,
    initialTargetReady = false,
    initialUnfinished = false,
    spotNodes,
    pollingIntervalMs = 5
  } = {}
) {
  const servingDescriptor = (rid, lifecycleGeneration = 1n) => ({
    rid,
    lifecycleGeneration,
    applicationVersion: 1n,
    state: ZLinkFrameworkRuntimeState.Serving,
    objectRole: framework.ZLinkObjectRole.Server,
    placementWeight: 100
  });
  const { host } = await createFakeRelocationHost({
    spotNodes: spotNodes ?? {
      'mesh-a': {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' }
      }
    },
    pollingIntervalMs,
    peersForMesh: () => [{ routingId: 'target', lifecycleGeneration: 1n, state: 3 }]
  });
  t.after(() => host.stop());

  const admission = host.admission;
  const events = [];
  let hasCommittedWork = initialWork;
  let targetReady = initialTargetReady;
  let unfinished = initialUnfinished;
  let unfinishedCalls = 0;
  let peerChecks = 0;
  let prepareCalls = 0;
  let rollbackCalls = 0;
  let relocateCalls = 0;
  const hooks = {
    onPrepare: undefined,
    onRollback: undefined,
    onPeerCheck: undefined,
    onUnfinishedCheck: undefined,
    onStateChange: undefined
  };

  host.setSpotManager({
    relocationActivations: () =>
      hasCommittedWork ? [{ spotId: 'room-1', domain: { kind: 'user' } }] : [],
    isSpotClosing: () => false,
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  });
  host.setActorManager({
    snapshotStates: () => []
  });
  host.serviceRelocation.hasUnfinishedRelocation = async () => {
    unfinishedCalls += 1;
    events.push(`unfinished:${unfinishedCalls}:${admission.isMembershipAdmissionOpen}`);
    if (hooks.onUnfinishedCheck !== undefined) {
      return await hooks.onUnfinishedCheck(unfinishedCalls, unfinished);
    }
    return unfinished;
  };
  const locationRuntime = host.locationOwner.currentRuntime;
  locationRuntime.listLiveMeshNodes = async () => {
    peerChecks += 1;
    events.push(`peer:${peerChecks}:${admission.isMembershipAdmissionOpen}`);
    const ready =
      hooks.onPeerCheck !== undefined
        ? await hooks.onPeerCheck(peerChecks, targetReady)
        : targetReady;
    return ready
      ? [servingDescriptor('source', 1n), servingDescriptor('target', 1n)]
      : [servingDescriptor('source', 1n)];
  };
  host.routeMeshCoordinator.prepareHostRetire = async () => {
    prepareCalls += 1;
    events.push(`prepare:${prepareCalls}`);
    await hooks.onPrepare?.(prepareCalls);
    return 'prepared';
  };
  host.routeMeshCoordinator.rollbackHostRetire = async () => {
    rollbackCalls += 1;
    events.push(`rollback:${rollbackCalls}:${admission.isMembershipAdmissionOpen}`);
    await hooks.onRollback?.(rollbackCalls);
  };
  host.routeMeshCoordinator.clearHostRetiringPrepared = () => {};
  host.routeMeshCoordinator.relocateHost = async () => {
    relocateCalls += 1;
    events.push(`relocate:${relocateCalls}:${admission.isMembershipAdmissionOpen}`);
    return { kind: 'drained' };
  };
  host.publishHostRelocated = async () => {};

  return {
    host,
    admission,
    events,
    hooks,
    setCommittedWork: (value) => {
      hasCommittedWork = value;
    },
    setTargetReady: (value) => {
      targetReady = value;
    },
    setUnfinished: (value) => {
      unfinished = value;
    },
    get state() {
      return host.status.state;
    },
    get unfinishedCalls() {
      return unfinishedCalls;
    },
    get peerChecks() {
      return peerChecks;
    },
    get prepareCalls() {
      return prepareCalls;
    },
    get rollbackCalls() {
      return rollbackCalls;
    },
    get relocateCalls() {
      return relocateCalls;
    }
  };
}

test('Host relocation can be requested after a blocked operation', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialUnfinished: true
  });

  const first = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  const second = first.then(async (result) => {
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    harness.setUnfinished(false);
    return harness.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 1_000
    });
  });

  const retried = await second;
  assert.equal(retried.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(harness.unfinishedCalls, 3);
  assert.equal(harness.relocateCalls, 1);
});

test('Host relocation can be requested after an operation error', async (t) => {
  const harness = await createPreflightLoopHost(t);
  let failPreflight = true;
  harness.hooks.onUnfinishedCheck = async () => {
    if (failPreflight) throw new Error('operation error');
    return false;
  };
  harness.hooks.onRollback = async (call) => {
    if (call === 1) throw new Error('recovery error');
  };

  const first = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  const second = first.catch(async (error) => {
    assert.equal(error.message, 'recovery error');
    failPreflight = false;
    harness.setTargetReady(true);
    return harness.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 1_000
    });
  });

  const retried = await second;
  assert.equal(retried.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(harness.unfinishedCalls, 3);
  assert.equal(harness.relocateCalls, 1);
});

test('Host relocation can be requested after startup', async (t) => {
  const { host } = await createFakeRelocationHost({ spotNodes: {}, start: false });
  t.after(() => host.stop());

  const beforeStart = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  assert.equal(beforeStart.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(beforeStart.reason, ZLinkFrameworkRelocationReason.RuntimeNotReady);

  await host.start();
  const afterStart = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  assert.equal(afterStart.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
});

test(
  'target wait keeps admission open for create, Join, LeaveActor, and new stream sessions until target joins',
  { timeout: 60_000 },
  async (t) => {
    const connector = require('../../packages/stream-connector/dist');
    const nonce = randomUUID().slice(0, 8);
    const mesh = `reloc-target-wait-${nonce}`;
    const provider = new ZLinkInMemoryProviderLocationStore();
    const apps = [];
    const clients = [];
    const leaveCalls = [];
    const joinCompletions = [];
    const actorRefs = new Map();
    let streamSessionsCreated = 0;

    t.after(async () => {
      for (const client of clients.reverse()) await client.close().catch(() => {});
      for (const app of apps.reverse()) await app.close();
    });

    async function start(label) {
      class Player {
        constructor(context) {
          this.context = context;
          actorRefs.set(context.actorId, this);
        }
        onJoinCompleted(c) {
          joinCompletions.push({
            host: label,
            actorId: this.context.actorId,
            status: c.status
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
        onLeaveActor(actor) {
          leaveCalls.push({ host: label, spot: 'entry', actorId: actor.context.actorId });
        }
      }
      class Room {
        onCreate() {
          return { accepted: true };
        }
        onActorJoin() {
          return { accepted: true };
        }
        onJoinedActor() {}
        onLeaveActor(actor) {
          leaveCalls.push({ host: label, spot: 'room', actorId: actor.context.actorId });
        }
      }
      class JoinHandler {
        handle(_spot, actor, _ctx, req) {
          actor.context
            .joinSpot(req.spotId, ZLinkMessage.from({ from: label }))
            .timeout(5_000)
            .defer();
          return { started: true };
        }
      }
      class LeaveHandler {
        async handle(spot, req) {
          const actor = actorRefs.get(req.actorId);
          assert.ok(actor, `actor ${req.actorId} must exist`);
          await spot.context.leaveActor(actor);
          return { left: true };
        }
      }
      class WhoHandler {
        handle(spot) {
          return { host: label, spotId: String(spot.context.spotId) };
        }
      }
      class PingSessionFactory {
        create(context) {
          streamSessionsCreated += 1;
          return {
            context,
            async onDispatch(dispatch) {
              if (dispatch.packetName === 'Ping') {
                await context.client.reply({ pong: true }).submit();
              }
            }
          };
        }
      }
      const providers =
        label === 'source'
          ? [PlayerFactory, Entry, Room, JoinHandler, LeaveHandler, WhoHandler, PingSessionFactory]
          : [PlayerFactory, Entry, Room, JoinHandler, LeaveHandler, WhoHandler];
      for (const type of providers) Injectable()(type);
      nest.zlinkEntrySpotActorRequestHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);
      nest.zlinkSpotActorRequestHandler({
        spot: () => Room,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);
      nest.zlinkEntrySpotActorRequestHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Who'
      })(WhoHandler);
      nest.zlinkSpotActorRequestHandler({
        spot: () => Room,
        actor: () => Player,
        packetName: 'Who'
      })(WhoHandler);
      nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'LeaveActor' })(LeaveHandler);

      const builder = nest.zlinkFramework().addLocationStore(provider);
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
      route
        .objects()
        .server()
        .addEntrySpot(Entry, 'player')
        .addActorFactory('player', PlayerFactory, (factory) => factory.recreateOnRelocation())
        .addSpotFactory('room', Room, (factory) => factory.recreateOnRelocation());
      if (label === 'source') {
        builder
          .addStreamNode('clients')
          .bind('ws://127.0.0.1:0')
          .registerSession(PingSessionFactory);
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
      return { app, host, descriptor, rid: String(descriptor.rid) };
    }

    const source = await start('source');
    const room1 = `room1-${nonce}`;
    const room2 = `room2-${nonce}`;
    const actorA = `actorA-${nonce}`;
    const actorB = `actorB-${nonce}`;
    const spots = source.app.get(nest.ZLINK_SPOT_MANAGER);
    const actors = source.app.get(nest.ZLINK_ACTOR_MANAGER);

    await spots.getOrCreate(room1, 'room').inMesh(mesh).submit();
    await actors.getOrCreate(actorA, 'player').inMesh(mesh).submit();
    await source.app
      .get(nest.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorA, new Join(room1))
      .timeout(5_000)
      .submit();
    await until(() => joinCompletions.some((c) => c.actorId === actorA && c.status === 'accepted'));
    leaveCalls.length = 0;

    // Start relocation with no target present yet.
    const relocating = source.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 20_000
    });
    await new Promise((resolve) => setTimeout(resolve, 120));
    assert.equal(source.host.status.state, ZLinkFrameworkRuntimeState.Serving);
    assert.equal(source.host.admission.isMembershipAdmissionOpen, true);
    assert.equal(source.host.admission.acceptsNewWork, true);
    assert.equal(source.host.admission.accepts(mesh), true);

    // While waiting for a target, create, Join, LeaveActor, and new stream sessions remain open.
    const streamClient = connector.zlinkStreamConnectorFactory.create({
      endpoint: source.host.getListenerStatus('stream', 'clients').endpoint,
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate,
      codec: connector.zlinkStreamJsonCodec
    });
    clients.push(streamClient);
    await streamClient.connect();
    assert.deepEqual(await streamClient.request({ probe: true }).packetName('Ping').submit(), {
      pong: true
    });
    assert.equal(streamSessionsCreated, 1);

    await spots.getOrCreate(room2, 'room').inMesh(mesh).submit();
    await actors.getOrCreate(actorB, 'player').inMesh(mesh).submit();
    await source.app
      .get(nest.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorB, new Join(room2))
      .timeout(5_000)
      .submit();
    await until(() => joinCompletions.some((c) => c.actorId === actorB && c.status === 'accepted'));
    await source.app
      .get(nest.ZLINK_SPOT_OUTBOUND)
      .requestToSpot(room1, new LeaveActor(actorA))
      .timeout(5_000)
      .submit();
    await until(() =>
      leaveCalls.some((c) => c.host === 'source' && c.spot === 'room' && c.actorId === actorA)
    );

    await start('target');
    const moved = await relocating;
    assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(moved.reason, ZLinkFrameworkRelocationReason.None);

    const target = apps[1];
    const whoA = await target
      .get(nest.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorA, new Who())
      .timeout(5_000)
      .submit();
    const whoB = await target
      .get(nest.ZLINK_ACTOR_CLIENT)
      .requestToActor(actorB, new Who())
      .timeout(5_000)
      .submit();
    assert.equal(whoA.host, 'target');
    assert.notEqual(whoA.spotId, room1);
    assert.equal(whoB.host, 'target');
    assert.equal(whoB.spotId, room2);
  }
);

test('target wait includes active in-flight membership operations when no objects are committed yet', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: false,
    initialTargetReady: false
  });
  const release = harness.admission.claimMembershipOperation('User Spot create');
  assert.equal(harness.admission.hasActiveMembershipOperations, true);

  const relocating = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  await until(
    () => harness.peerChecks >= 2,
    'Expected target wait polling for in-flight operation'
  );
  assert.equal(harness.admission.isMembershipAdmissionOpen, true);
  assert.equal(harness.prepareCalls, 0);
  assert.equal(harness.state, ZLinkFrameworkRuntimeState.Serving);

  // Target becomes ready while in-flight operation is still active.
  harness.setTargetReady(true);
  await until(
    () => !harness.admission.isMembershipAdmissionOpen,
    'Expected admission to close in step 2'
  );
  assert.equal(harness.prepareCalls, 1);
  assert.equal(harness.relocateCalls, 0);
  assert.equal(harness.state, ZLinkFrameworkRuntimeState.Serving);

  // Operation commits a stateful object right before releasing its claim.
  harness.setCommittedWork(true);
  const peerChecksBeforeRelease = harness.peerChecks;
  release();

  const result = await relocating;
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  assert.ok(harness.peerChecks > peerChecksBeforeRelease, 'Expected post-drain target recheck');
  assert.equal(harness.relocateCalls, 1);
});

test('in-flight operation finishing with zero committed objects completes after target disappears in step 2', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: false,
    initialTargetReady: true
  });
  const release = harness.admission.claimMembershipOperation('Remote Actor join');

  const relocating = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  await until(() => !harness.admission.isMembershipAdmissionOpen, 'Expected step 2 close');
  // Target disappears while the in-flight operation finishes with zero committed objects.
  harness.setTargetReady(false);
  harness.setCommittedWork(false);
  release();

  const result = await relocating;
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  assert.equal(harness.rollbackCalls, 0);
  assert.equal(harness.relocateCalls, 1);
});

test('target disappearing after step 2 drain reopens admission and loops back until target returns', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: true,
    initialTargetReady: true
  });
  const firstRelease = harness.admission.claimMembershipOperation('Accepted Join');

  const relocating = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  await until(() => !harness.admission.isMembershipAdmissionOpen, 'Expected step 2 close');
  harness.setTargetReady(false);
  firstRelease();

  await until(() => harness.rollbackCalls === 1, 'Expected retiring rollback after step 3 recheck');
  assert.equal(harness.admission.isMembershipAdmissionOpen, true);
  assert.equal(harness.state, ZLinkFrameworkRuntimeState.Serving);
  assert.equal(harness.relocateCalls, 0);

  // Admission accepts new membership work while waiting for a target again.
  const duringRetryRelease = harness.admission.claimMembershipOperation('Retry Window Create');
  duringRetryRelease();

  harness.setTargetReady(true);
  const result = await relocating;
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
  assert.equal(harness.prepareCalls, 2);
  assert.equal(harness.rollbackCalls, 1);
  assert.equal(harness.relocateCalls, 1);
});

test('repeated step 3 target unavailability waits one poll interval between attempts', async (t) => {
  const pollIntervalMs = 40;
  const harness = await createPreflightLoopHost(t, {
    initialWork: true,
    initialTargetReady: true,
    pollingIntervalMs: pollIntervalMs
  });
  let checkInIteration = 0;
  harness.hooks.onPeerCheck = async () => {
    checkInIteration += 1;
    // Step 1 observes a ready target; step 3 observes it absent.
    return checkInIteration % 2 === 1;
  };

  const result = await harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 130
  });

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.TargetUnavailable);
  assert.equal(harness.admission.isMembershipAdmissionOpen, true);
  assert.equal(harness.state, ZLinkFrameworkRuntimeState.Serving);
  assert.equal(harness.relocateCalls, 0);
  assert.equal(harness.rollbackCalls, harness.prepareCalls);
  assert.ok(
    harness.prepareCalls >= 1 && harness.prepareCalls <= 5,
    `Expected poll-paced retries within deadline, got ${harness.prepareCalls} prepare calls`
  );
});

test('last object closing during post-rollback poll wait completes at deadline with Relocated', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: true,
    initialTargetReady: true,
    pollingIntervalMs: 500
  });
  const release = harness.admission.claimMembershipOperation('Accepted Create');

  let now = 1_000;
  let armedForPollWait = false;
  let observedPollWait = false;
  const originalNow = performance.now;
  const originalSetTimeout = globalThis.setTimeout;
  performance.now = () => now;
  harness.hooks.onRollback = async () => {
    armedForPollWait = true;
  };
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (armedForPollWait && delay === 200) {
      armedForPollWait = false;
      observedPollWait = true;
      harness.setCommittedWork(false);
      now = 1_200;
      queueMicrotask(() => callback(...args));
      return 0;
    }
    return originalSetTimeout(callback, delay, ...args);
  };
  try {
    const relocating = harness.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 200
    });

    await until(() => !harness.admission.isMembershipAdmissionOpen, 'Expected step 2 close');
    harness.setTargetReady(false);
    release();

    const result = await relocating;
    assert.equal(observedPollWait, true);
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.None);
    assert.equal(harness.rollbackCalls, 1);
    assert.equal(harness.prepareCalls, 2);
    assert.equal(harness.relocateCalls, 1);
  } finally {
    globalThis.setTimeout = originalSetTimeout;
    performance.now = originalNow;
  }
});

test('target disappearing after step 2 drain past deadline reopens admission and returns TargetUnavailable', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: true,
    initialTargetReady: true
  });
  const release = harness.admission.claimMembershipOperation('Accepted Create');

  let now = 1_000;
  const originalNow = performance.now;
  performance.now = () => now;
  try {
    const relocating = harness.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 500
    });

    await until(() => !harness.admission.isMembershipAdmissionOpen, 'Expected step 2 close');
    harness.setTargetReady(false);
    now = 1_500;
    release();

    const result = await relocating;
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.TargetUnavailable);
    assert.equal(harness.rollbackCalls, 1);
    assert.equal(harness.admission.isMembershipAdmissionOpen, true);
    assert.equal(harness.state, ZLinkFrameworkRuntimeState.Serving);
    assert.equal(harness.relocateCalls, 0);
  } finally {
    performance.now = originalNow;
  }
});

test('local target awaiting publication blocks Host relocation after Store cleanup', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: true,
    initialTargetReady: true,
    initialUnfinished: false
  });
  const runtime = harness.host.serviceRelocation;
  delete runtime.hasUnfinishedRelocation;
  runtime.targetStages.set('publishing', { committedRows: [], terminal: new Promise(() => {}) });
  try {
    const result = await harness.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 5000
    });
    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.OperationInProgress);
    assert.equal(harness.relocateCalls, 0);
  } finally {
    runtime.targetStages.delete('publishing');
  }
});

test('unfinished relocation detected after step 2 drain rolls back retiring and reopens admission', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialWork: true,
    initialTargetReady: true,
    initialUnfinished: false
  });
  const release = harness.admission.claimMembershipOperation('Accepted LeaveActor');

  const relocating = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  await until(() => !harness.admission.isMembershipAdmissionOpen, 'Expected step 2 close');
  assert.equal(harness.unfinishedCalls, 1);
  harness.setUnfinished(true);
  release();

  const result = await relocating;
  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.OperationInProgress);
  assert.equal(harness.unfinishedCalls, 2);
  assert.equal(harness.rollbackCalls, 1);
  assert.equal(harness.admission.isMembershipAdmissionOpen, true);
  assert.equal(harness.state, ZLinkFrameworkRuntimeState.Serving);
  assert.equal(harness.relocateCalls, 0);
});

test('automatic peer readiness checks every object-hosting mesh and skips non-object meshes', async (t) => {
  const queried = [];
  const servingPeer = (rid, gen) => ({
    rid,
    lifecycleGeneration: gen,
    state: ZLinkFrameworkRuntimeState.Serving,
    applicationVersion: 1n,
    objectRole: framework.ZLinkObjectRole.Server
  });
  const readyPeer = (rid, gen) => ({
    routingId: rid,
    lifecycleGeneration: gen,
    state: 3
  });
  const peersByMesh = new Map();
  const { host } = await createFakeRelocationHost({
    spotNodes: {
      'channel-only': {
        objectRole: 'none',
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' }
      },
      'object-a': {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' }
      },
      'object-b': {
        objectRole: 'server',
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'source' }
      }
    },
    pollingIntervalMs: 50,
    peersForMesh: (meshName) => peersByMesh.get(meshName)?.peers ?? []
  });
  t.after(() => host.stop());

  host.serviceRelocation.hasUnfinishedRelocation = async () => false;
  host.routeMeshCoordinator.prepareHostRetire = async () => 'prepared';
  host.routeMeshCoordinator.rollbackHostRetire = async () => {};
  host.routeMeshCoordinator.clearHostRetiringPrepared = () => {};
  host.routeMeshCoordinator.relocateHost = async () => ({ kind: 'drained' });
  host.publishHostRelocated = async () => {};
  host.setSpotManager({
    relocationActivations: () => [{ spotId: 'room-1', domain: { kind: 'user' } }],
    isSpotClosing: () => false,
    formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} }
  });
  host.setActorManager({ snapshotStates: () => [] });
  host.locationOwner.currentRuntime.listLiveMeshNodes = async (meshName) => {
    queried.push(meshName);
    return peersByMesh.get(meshName)?.descriptors ?? [];
  };

  peersByMesh.set('object-a', {
    descriptors: [servingPeer('source', 1n), servingPeer('target-a', 2n)],
    peers: [readyPeer('target-a', 2n)]
  });
  peersByMesh.set('object-b', {
    descriptors: [servingPeer('source', 1n), servingPeer('target-b', 3n)],
    peers: [readyPeer('target-b', 2n)]
  });
  const blocked = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 25
  });
  assert.equal(blocked.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(blocked.reason, ZLinkFrameworkRelocationReason.TargetUnavailable);
  assert.deepEqual([...new Set(queried)], ['object-a', 'object-b']);

  queried.length = 0;
  peersByMesh.set('object-b', {
    descriptors: [servingPeer('source', 1n), servingPeer('target-b', 3n)],
    peers: [readyPeer('target-b', 3n)]
  });
  const moved = await host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 1_000
  });
  assert.equal(moved.outcome, ZLinkFrameworkRelocationOutcome.Relocated);
  assert.deepEqual([...new Set(queried)], ['object-a', 'object-b']);
});

for (const failurePath of ['relocateHost', 'rollbackRetiring']) {
  test(`Host relocation keeps admission closed and terminates ForceStopped/TeardownFailed when Serving rollback fails (${failurePath})`, async (t) => {
    const harness = await createPreflightLoopHost(t, {
      initialCommittedWork: true,
      initialTargetReady: true
    });
    if (failurePath === 'relocateHost') {
      harness.host.routeMeshCoordinator.relocateHost = async () => {
        throw new ZLinkRetiringRollbackError();
      };
    } else {
      harness.host.routeMeshCoordinator.relocateHost = async () => {
        throw new Error('injected relocation drain failure');
      };
      harness.host.routeMeshCoordinator.rollbackHostRetire = async () => {
        throw new ZLinkRetiringRollbackError();
      };
    }

    const result = await harness.host.relocate({
      mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 1_000
    });

    assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
    assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
    assert.equal(harness.admission.isMembershipAdmissionOpen, false);
    assert.equal(harness.host.status.state, ZLinkFrameworkRuntimeState.Stopped);
    assert.equal(harness.host.status.acceptingWork, false);
    assert.deepEqual(harness.host.status.terminationResult, {
      outcome: ZLinkFrameworkTerminationOutcome.ForceStopped,
      reason: ZLinkFrameworkTerminationReason.TeardownFailed
    });
  });
}

test('Host relocation rollback failure during concurrent shutdown returns ShutdownRequested without deadlock (rollbackRetiring)', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialCommittedWork: true,
    initialTargetReady: true
  });
  let rollbackEnteredResolve;
  const rollbackEntered = new Promise((resolve) => {
    rollbackEnteredResolve = resolve;
  });
  let rollbackFinishReject;
  const rollbackFinish = new Promise((_, reject) => {
    rollbackFinishReject = reject;
  });

  harness.host.routeMeshCoordinator.shutdownHost = async () => ({ kind: 'drained' });
  harness.host.routeMeshCoordinator.relocateHost = async () => {
    throw new Error('injected relocation drain failure');
  };
  harness.host.routeMeshCoordinator.rollbackHostRetire = async () => {
    rollbackEnteredResolve();
    return await rollbackFinish;
  };

  const relocatePromise = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });
  await rollbackEntered;

  const shutdownPromise = harness.host.shutdown(5_000);
  rollbackFinishReject(new ZLinkRetiringRollbackError());

  let timer;
  const [relocateResult, shutdownResult] = await Promise.race([
    Promise.all([relocatePromise, shutdownPromise]),
    new Promise((_, reject) => {
      timer = setTimeout(
        () => reject(new Error('deadlock between rollback failure and shutdown')),
        30_000
      );
    })
  ]).finally(() => clearTimeout(timer));

  assert.equal(relocateResult.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(relocateResult.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
  assert.equal(shutdownResult.outcome, ZLinkFrameworkTerminationOutcome.Stopped);
  assert.equal(shutdownResult.reason, ZLinkFrameworkTerminationReason.None);
});

test('Host relocation rollback failure after shutdown already started returns ShutdownRequested without deadlock (relocateHost)', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialCommittedWork: true,
    initialTargetReady: true
  });
  harness.host.routeMeshCoordinator.shutdownHost = async () => ({ kind: 'drained' });
  let shutdownPromise;
  harness.host.routeMeshCoordinator.relocateHost = async () => {
    shutdownPromise = harness.host.shutdown(5_000);
    throw new ZLinkRetiringRollbackError();
  };

  const relocatePromise = harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  let timer;
  const [relocateResult, shutdownResult] = await Promise.race([
    relocatePromise.then(async (r) => [r, await shutdownPromise]),
    new Promise((_, reject) => {
      timer = setTimeout(
        () => reject(new Error('deadlock between relocateHost rollback failure and shutdown')),
        30_000
      );
    })
  ]).finally(() => clearTimeout(timer));

  assert.equal(relocateResult.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(relocateResult.reason, ZLinkFrameworkRelocationReason.ShutdownRequested);
  assert.equal(shutdownResult.outcome, ZLinkFrameworkTerminationOutcome.Stopped);
  assert.equal(shutdownResult.reason, ZLinkFrameworkTerminationReason.None);
});

test('Host relocation blocked with StateIncompatible keeps initial reason when Serving rollback succeeds', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialCommittedWork: true,
    initialTargetReady: true
  });
  harness.host.routeMeshCoordinator.relocateHost = async () => {
    throw new ZLinkRelocationStateIncompatibleError('incompatible state schema');
  };

  const result = await harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.StateIncompatible);
  assert.equal(harness.host.status.state, ZLinkFrameworkRuntimeState.Serving);
  assert.equal(harness.host.status.terminationResult, undefined);
});

test('Host relocation blocked with StateIncompatible returns RelocationFailed when Serving rollback fails', async (t) => {
  const harness = await createPreflightLoopHost(t, {
    initialCommittedWork: true,
    initialTargetReady: true
  });
  harness.host.routeMeshCoordinator.shutdownHost = async () => ({ kind: 'drained' });
  harness.host.routeMeshCoordinator.relocateHost = async () => {
    throw new ZLinkRelocationStateIncompatibleError('incompatible state schema');
  };
  harness.host.routeMeshCoordinator.rollbackHostRetire = async () => {
    throw new ZLinkRetiringRollbackError();
  };

  const result = await harness.host.relocate({
    mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 5_000
  });

  assert.equal(result.outcome, ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(result.reason, ZLinkFrameworkRelocationReason.RelocationFailed);
  assert.equal(harness.host.status.state, ZLinkFrameworkRuntimeState.Stopped);
  assert.equal(
    harness.host.status.terminationResult?.outcome,
    ZLinkFrameworkTerminationOutcome.ForceStopped
  );
  assert.equal(
    harness.host.status.terminationResult?.reason,
    ZLinkFrameworkTerminationReason.TeardownFailed
  );
});
