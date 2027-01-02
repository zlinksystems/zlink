'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const { randomUUID } = require('node:crypto');
const { Module, Injectable, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const n = require('../../packages/nestjs/dist');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const telemetry = require('./helpers/telemetry-log-capture');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

class FirstRequest {}

test(
  'new ready host gets Existing Spot and sends its first remote request once',
  { timeout: 15000 },
  async (t) => {
    const hostClock = fixedRidHostClock(t);
    const store = createEmptyInMemoryLocationStoreForTesting();
    const mesh = `first-${randomUUID()}`;
    const apps = [];
    let received = 0;
    class Room {
      configure() {}
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: false };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    Injectable({ scope: Scope.TRANSIENT })(Room);
    class FirstHandler {
      handle() {
        received++;
        return { received };
      }
    }
    n.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'FirstRequest' })(FirstHandler);
    async function start(role) {
      const builder = n.zlinkFramework().addLocationStore(store);
      builder.configureDispatch().messageFlow('normal');
      builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
      builder
        .addRouteMesh(mesh)
        .listen('tcp://127.0.0.1:0')
        .routingId(`${role}-${mesh}`)
        .objects()
        .server()
        .addSpotFactory('Room', Room, (factory) => factory.disableRelocation());
      class AppModule {}
      Module({
        imports: [n.ZLinkModule.forRoot(builder.build())],
        providers: [Room, FirstHandler]
      })(AppModule);
      const app = await NestFactory.createApplicationContext(AppModule, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      await finishFixedRidHostStartup(
        app.get(n.ZLINK_FRAMEWORK_RUNTIME),
        hostClock,
        framework.ZLinkFrameworkRuntimeState.Preparing
      );
      return app;
    }
    try {
      const owner = await start('owner');
      const created = await owner
        .get(n.ZLINK_SPOT_MANAGER)
        .getOrCreate('room', 'Room')
        .inMesh(mesh)
        .submit();
      assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
      // Application-context startup completes the host READY barrier. No peer warm-up is used.
      const requester = await start('requester');
      const existing = await requester
        .get(n.ZLINK_SPOT_MANAGER)
        .getOrCreate('room', 'Room')
        .inMesh(mesh)
        .submit();
      assert.equal(existing.state, framework.ZLinkSpotCreateState.Existing);
      // Telemetry bootstrap is asynchronous and message processing does not wait for it.
      await telemetry.observed();
      const reply = await requester
        .get(n.ZLINK_SPOT_OUTBOUND)
        .requestToSpot('room', new FirstRequest())
        .timeout(5000)
        .submit();
      assert.deepEqual(reply, { received: 1 });
      assert.equal(received, 1);
      await telemetry.observed();
      const terminals = telemetry.records.filter(
        (record) => record.packetName === 'FirstRequest' && record.phase === 'reply_received'
      );
      assert.equal(terminals.length, 1);
      assert.equal(terminals[0].outcome, 'succeeded');
      if (process.env.ZLINK_NODE_BOOTSTRAP_FLOW_DIR !== undefined) {
        const fs = require('node:fs');
        const path = require('node:path');
        fs.writeFileSync(
          path.join(
            process.env.ZLINK_NODE_BOOTSTRAP_FLOW_DIR,
            `${process.pid}.public-first.flow.jsonl`
          ),
          telemetry.records.map((record) => JSON.stringify(record)).join('\n') + '\n'
        );
      }
    } finally {
      for (const app of apps.reverse()) await app.close();
    }
  }
);

test(
  'remote Spot requests decode protobuf handler replies with submit and yield',
  { timeout: 15000 },
  async (t) => {
    const hostClock = fixedRidHostClock(t);
    const store = createEmptyInMemoryLocationStoreForTesting();
    const mesh = `first-${randomUUID()}`;
    const apps = [];
    const { root } = require('protobufjs').parse(
      'syntax = "proto3"; message Reply { string value = 1; }'
    );
    const Reply = root.lookupType('Reply').ctor;
    const {
      ZLinkSpotSerialTurnExecutor
    } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
    const serial = new ZLinkSpotSerialTurnExecutor(true);
    class Room {
      configure() {}
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: false };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    Injectable({ scope: Scope.TRANSIENT })(Room);
    class FirstHandler {
      handle() {
        return Reply.create({ value: 'spot' });
      }
    }
    n.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'FirstRequest' })(FirstHandler);
    async function start(role) {
      const builder = n.zlinkFramework().addLocationStore(store);
      builder.configureDispatch().messageFlow('normal');
      builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
      builder
        .addRouteMesh(mesh)
        .listen('tcp://127.0.0.1:0')
        .routingId(`${role}-${mesh}`)
        .objects()
        .server()
        .addSpotFactory('Room', Room, (factory) => factory.disableRelocation());
      class AppModule {}
      Module({
        imports: [n.ZLinkModule.forRoot(builder.build())],
        providers: [Room, FirstHandler]
      })(AppModule);
      const app = await NestFactory.createApplicationContext(AppModule, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      await finishFixedRidHostStartup(
        app.get(n.ZLINK_FRAMEWORK_RUNTIME),
        hostClock,
        framework.ZLinkFrameworkRuntimeState.Preparing
      );
      return app;
    }
    try {
      const owner = await start('owner');
      const created = await owner
        .get(n.ZLINK_SPOT_MANAGER)
        .getOrCreate('room', 'Room')
        .inMesh(mesh)
        .submit();
      assert.equal(created.state, framework.ZLinkSpotCreateState.Created);
      const requester = await start('requester');
      const outbound = requester.get(n.ZLINK_SPOT_OUTBOUND);
      const call = () => outbound.requestToSpot('room', new FirstRequest()).timeout(5000);
      for (const reply of [
        await call().submit(Reply),
        await serial.execute(() => call().yield(Reply))
      ]) {
        assert.ok(reply instanceof Reply);
        assert.equal(reply.value, 'spot');
      }
    } finally {
      serial.closeAdmission();
      for (const app of apps.reverse()) await app.close();
    }
  }
);

for (const phase of ['initialization', 'handler', 'paused', 'during-read']) {
  test(
    `the first Instance request returns the ${phase} failure once`,
    { timeout: 15000 },
    async (t) => {
      const hostClock = fixedRidHostClock(t);
      const store = createEmptyInMemoryLocationStoreForTesting();
      const mesh = 'first-' + randomUUID();
      const apps = [];
      let handled = 0;
      let initialized = 0;
      let factories = 0;
      let reservations = 0;
      const paused = phase === 'paused' || phase === 'during-read';
      let targetRight;
      let targetStore;
      let pause;
      let reads = 0;
      if (paused) {
        const {
          ZLinkLocationStoreRepository
        } = require('../../packages/framework/dist/runtime/locations/location-store-repository');
        const repository = ZLinkLocationStoreRepository.prototype;
        const {
          ZLinkExecutionRight
        } = require('../../packages/framework/dist/runtime/locations/execution-right');
        const publish = ZLinkExecutionRight.prototype.descriptorPublished;
        t.mock.method(ZLinkExecutionRight.prototype, 'descriptorPublished', function (token) {
          targetRight ??= this;
          return publish.call(this, token);
        });
        const {
          encodeAuthorityKey
        } = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
        const roomKey = encodeAuthorityKey('instance_spot', 'room-id');
        const read = repository.readAuthority;
        t.mock.method(repository, 'readAuthority', async function (key, ...rest) {
          const result = await read.call(this, key, ...rest);
          if (
            this === targetStore &&
            key.value === roomKey.value &&
            ++reads === 1 &&
            phase === 'during-read'
          )
            pause();
          return result;
        });
        const reserve = repository.reserve;
        t.mock.method(repository, 'reserve', function (request, ...rest) {
          if (request.key.globalId === 'room-id') reservations++;
          return reserve.call(this, request, ...rest);
        });
      }
      function refuse() {
        handled++;
        throw new framework.ZLinkFrameworkException(
          framework.ZLinkFrameworkErrorKind.Unavailable,
          'room closed'
        );
      }

      class Room {
        constructor() {
          factories++;
        }
        async onInitialize() {
          initialized++;
          if (phase === 'initialization') refuse();
        }
      }
      Injectable({ scope: Scope.TRANSIENT })(Room);
      class FirstHandler {
        handle() {
          refuse();
        }
      }
      Injectable()(FirstHandler);
      n.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'FirstRequest' })(FirstHandler);

      async function start(role, withInstance) {
        const builder = n.zlinkFramework().addLocationStore(store);
        builder.configureDispatch().messageFlow('normal');
        builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
        const route = builder
          .addRouteMesh(mesh)
          .listen('tcp://127.0.0.1:0')
          .routingId(role + '-' + mesh)
          .objects()
          .server();
        if (withInstance) route.addInstanceSpotFactory('room', Room, (f) => f.disableRelocation());
        else route.addSpotFactory('RoomUser', Room, (f) => f.disableRelocation());
        class AppModule {}
        Module({
          imports: [n.ZLinkModule.forRoot(builder.build())],
          providers: [Room, FirstHandler]
        })(AppModule);
        const app = await NestFactory.createApplicationContext(AppModule, {
          logger: false,
          abortOnError: false
        });
        apps.push(app);
        await finishFixedRidHostStartup(
          app.get(n.ZLINK_FRAMEWORK_RUNTIME),
          hostClock,
          framework.ZLinkFrameworkRuntimeState.Preparing
        );
        return app;
      }

      try {
        const target = await start('target', true);
        const source = await start('source', false);
        const query = source.get(n.ZLINK_LOCATION_RUNTIME_QUERY);
        const targetRid = 'target-' + mesh;
        const deadline = Date.now() + 10000;
        for (;;) {
          const listed = await query.listMeshNodeDescriptors(mesh);
          const found = listed.items.find(
            (item) => String(item.rid) === targetRid && item.state === 1
          );
          if (found) break;
          if (Date.now() > deadline)
            throw new Error(
              'target descriptor not discovered: ' +
                JSON.stringify(listed.items.map((i) => ({ rid: String(i.rid), state: i.state })))
            );
          await new Promise((r) => setTimeout(r, 20));
        }
        const sourceNode = source.get(n.ZLINK_FRAMEWORK_RUNTIME).spotNodeRuntime.meshNode(mesh);
        const peerDeadline = Date.now() + 10000;
        while (!sourceNode.stateful.raw.isPeerRouteReady(targetRid)) {
          if (Date.now() > peerDeadline) throw new Error('peer route not ready');
          await new Promise((r) => setTimeout(r, 20));
        }
        if (paused) {
          telemetry.reset();
          const runtime = target.get(n.ZLINK_FRAMEWORK_RUNTIME).locationOwner.currentRuntime;
          const beforeRequest = factories;
          targetStore = target.get(n.ZLINK_FRAMEWORK_RUNTIME).locationOwner.currentStores
            .locationStore;
          const token = runtime.currentOwnerToken;
          pause = () => {
            const now = new Date();
            targetRight.leaseLost(token);
            targetRight.leaseClaimed(targetRight.startAttempt(), token, {
              leaseExpiresAt: new Date(now.getTime() + 60000),
              storeNow: now
            });
            assert.equal(runtime.ownerAdmissionOpen, false);
            assert.deepEqual(runtime.currentOwnerToken, token);
          };
          if (phase === 'paused') pause();
          await assert.rejects(
            source
              .get(n.ZLINK_SPOT_OUTBOUND)
              .requestToSpot('room-id', new FirstRequest())
              .instanceSpot('room')
              .inMesh(mesh)
              .timeout(5000)
              .submit(),
            { kind: framework.ZLinkFrameworkErrorKind.ShuttingDown }
          );
          await source
            .get(n.ZLINK_SPOT_OUTBOUND)
            .sendToSpot('room-id', new FirstRequest())
            .instanceSpot('room')
            .inMesh(mesh)
            .submit();
          const drops = () =>
            telemetry.records.filter(
              (record) => record.spotId === 'room-id' && record.phase === 'dropped'
            );
          while (drops().length === 0) {
            if (Date.now() > peerDeadline) throw new Error('no activation drop observed');
            await new Promise((resolve) => setImmediate(resolve));
          }
          await telemetry.observed();
          assert.equal(drops().length, 1);
          assert.equal(drops()[0].reason, 'shutdown');
          assert.equal(reads, phase === 'paused' ? 0 : 1);
          assert.equal(factories, beforeRequest);
          assert.equal(reservations, 0);
          assert.equal(initialized, 0);
          assert.equal(handled, 0);
          return;
        }
        const request = () =>
          assert.rejects(
            source
              .get(n.ZLINK_SPOT_OUTBOUND)
              .requestToSpot('room-id', new FirstRequest())
              .instanceSpot('room')
              .inMesh(mesh)
              .timeout(5000)
              .submit(),
            { kind: framework.ZLinkFrameworkErrorKind.Unavailable, message: 'room closed' }
          );
        await request();
        assert.equal(handled, 1);
        if (phase === 'handler') {
          // A separate request now reaches Ready. Only this caller can start a second turn.
          await request();
          assert.equal(handled, 2);
        }
      } finally {
        for (const app of apps.reverse()) await app.close();
      }
    }
  );
}
