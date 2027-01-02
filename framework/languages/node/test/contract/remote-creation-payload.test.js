'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { parse } = require('protobufjs');
const {
  ZLinkFrameworkRuntimeState,
  ZLinkMessage,
  ZLinkPeerState
} = require('../../packages/framework/dist');
const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const telemetry = require('./helpers/telemetry-log-capture');

const { root } = parse('syntax = "proto3"; message CreateRequest { string name = 1; }');
const CreateRequest = root.lookupType('CreateRequest').ctor;

for (const kind of ['Actor', 'User Spot']) {
  test(`remote ${kind} creation decodes protobuf with the callback's declared type`, {
    timeout: 15_000
  }, async (t) => {
    const started = performance.now();
    const phase = (label) => t.diagnostic(`${label} +${Math.round(performance.now() - started)}ms`);
    const hostClock = fixedRidHostClock(t);
    const mesh = 'remote-creation-payload';
    const store = createEmptyInMemoryLocationStoreForTesting();
    const apps = [];
    const received = [];
    function receive(request) {
      assert.ok(request instanceof ZLinkMessage);
      const decoded = request.decode(CreateRequest);
      assert.ok(decoded instanceof CreateRequest);
      received.push(decoded.name);
      return { accepted: true };
    }
    class Entry {
      onCreateActor(_actor, request) {
        return receive(request);
      }
    }
    class PlayerFactory {
      create(context) {
        return { context };
      }
    }
    class Room {
      onCreate(request) {
        return receive(request);
      }
    }

    async function start(role, ownerEndpoint) {
      phase(`start ${role}`);
      const builder = nest.zlinkFramework().addLocationStore(store);
      builder.configureDispatch().messageFlow('normal');
      builder.configureLocations().pollingIntervalMs(20).ownerLeaseFencingMarginMs(1_100);
      const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(role);
      if (role === 'owner') {
        route.objects().server()
          .addEntrySpot(Entry, 'player')
          .addActorFactory('player', PlayerFactory, (factory) => factory.disableRelocation())
          .addSpotFactory('room', Room, (factory) => factory.disableRelocation());
      } else {
        route.objects().client();
        route.peerConnections().connect('owner', ownerEndpoint);
      }
      class App {}
      Module({
        imports: [nest.ZLinkModule.forRoot(builder.build())],
        providers: role === 'owner' ? [PlayerFactory] : []
      })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      phase(`started ${role}`);
      apps.push(app);
      return app;
    }

    try {
      await telemetry.observed();
      const owner = await start('owner');
      await finishFixedRidHostStartup(
        owner.get(nest.ZLINK_FRAMEWORK_RUNTIME), hostClock, ZLinkFrameworkRuntimeState.Preparing);
      phase('owner lease recovered');
      const query = owner.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
      let descriptor;
      for (let attempt = 0; attempt < 250; attempt++) {
        descriptor = (await query.listMeshNodeDescriptors(mesh)).items.find(
          (item) => String(item.rid) === 'owner' && item.state === 1
        );
        if (descriptor !== undefined) break;
        await delay(20);
      }
      assert.ok(descriptor, 'owner must publish its Serving descriptor');
      const caller = await start('caller', descriptor.endpoint);
      let ownerReady = false;
      for await (const { status } of caller.get(nest.ZLINK_ROUTE_MESH_RUNTIME)
        .observe(mesh, 64, AbortSignal.timeout(5_000))) {
        if (status.peers.some(
          (peer) => String(peer.nodeRid) === 'owner' && peer.state === ZLinkPeerState.Ready
        )) {
          ownerReady = true;
          break;
        }
      }
      phase('owner observed');
      assert.ok(ownerReady, 'caller must admit the owner');
      for (const name of [kind, '']) {
        phase(`submit ${name || 'empty'}`);
        const payload = CreateRequest.create(name === '' ? {} : { name });
        const id = name === '' ? 'empty-payload' : 'named-payload';
        if (kind === 'Actor') {
          const result = await caller.get(nest.ZLINK_ACTOR_MANAGER)
            .create(id, 'player').inMesh(mesh).request(payload).submit();
          assert.equal(result.status, 'created');
          assert.equal(String(result.actor.nodeRid), 'owner');
        } else {
          const result = await caller.get(nest.ZLINK_SPOT_MANAGER)
            .getOrCreate(id, 'room').inMesh(mesh).request(payload).submit();
          assert.equal(result.state, 'created');
          assert.equal(String(result.spot.nodeRid), 'owner');
        }
      }
      assert.deepEqual(received, [kind, '']);
    } finally {
      for (const app of apps.reverse()) {
        phase('closing host');
        await app.close();
        phase('closed host');
      }
    }
  });
}
