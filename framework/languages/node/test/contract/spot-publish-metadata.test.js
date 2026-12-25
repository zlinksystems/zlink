'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');
const { ZLinkPeerState } = require('../../packages/framework/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const { fixedRidHostClock } = require('../helpers/fixed-rid-host-clock');

const mesh = 'spot-publish-metadata';

test('Spot subscribers on the publishing node and on another node read the same metadata', {
  timeout: 30000
}, async (t) => {
  const store = new ZLinkInMemoryProviderLocationStore();
  const received = [];
  let notify = () => {};
  class Changed {
    constructor(value) {
      this.value = value;
    }
  }
  class Subscription {
    handle(spot, event, context) {
      received.push({
        node: spot.node,
        value: event.value,
        metadata: Object.fromEntries(context.metadata.values)
      });
      notify();
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(Subscription);
  const hostClock = fixedRidHostClock(t);

  async function start(rid, remote) {
    class Room {
      node = rid;
      async configure() {
        this.context.handlers.addSubscribe(Subscription, 'events', 'changed');
      }
      async onCreate() {
        return { accepted: true };
      }
    }
    Injectable({ scope: Scope.TRANSIENT })(Room);
    const builder = nest.zlinkFramework().addLocationStore(store);
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(500)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(rid);
    route.channel('events').server();
    route
      .objects()
      .server()
      .addSpotFactory(`room-${rid}`, Room, (factory) => factory.disableRelocation());
    if (remote !== undefined) route.peerConnections().connect(remote.rid, remote.endpoint);
    class AppModule {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [Room, Subscription]
    })(AppModule);
    const app = await NestFactory.createApplicationContext(AppModule, {
      logger: false,
      abortOnError: false
    });
    t.after(() => app.close());
    hostClock.passRidRelease(500);
    const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      const { items } = await query.listMeshNodeDescriptors(mesh);
      const descriptor = items.find((item) => String(item.rid) === rid && item.state === 1);
      if (descriptor !== undefined) return { app, rid, endpoint: descriptor.endpoint };
      await delay(20);
    }
    throw new Error(`${rid} did not publish its Serving descriptor`);
  }

  async function connected(node, peer) {
    for await (const { status } of node.app
      .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
      .observe(mesh, 64, AbortSignal.timeout(10000))) {
      const ready = status.peers.some(
        ({ nodeRid, state }) => String(nodeRid) === peer.rid && state === ZLinkPeerState.Ready
      );
      if (ready) return;
    }
    throw new Error(`${node.rid} did not reach ${peer.rid}`);
  }

  const left = await start('left');
  const right = await start('right', left);
  await Promise.all([connected(left, right), connected(right, left)]);
  for (const node of [left, right]) {
    const { state } = await node.app
      .get(nest.ZLINK_SPOT_MANAGER)
      .create(`room-${node.rid}`)
      .inMesh(mesh)
      .submit();
    assert.equal(state, 'created');
  }

  const metadata = { zeta: 'z', 가: '나', empty: '' };
  for (const [value, publisher, entries] of [
    ['from-left', left, metadata],
    ['from-right', right, metadata],
    ['without-metadata', left, {}]
  ]) {
    received.length = 0;
    const delivered = new Promise((resolve) => {
      notify = () => {
        if (received.length === 2) resolve();
      };
    });
    const call = publisher.app
      .get(nest.ZLINK_SPOT_PUBLISHER_CLIENT)
      .publish(mesh, 'events', 'changed', new Changed(value));
    for (const [key, entry] of Object.entries(entries)) call.metadata(key, entry);
    await call.submit();
    await delivered;
    assert.deepEqual(
      received.sort((a, b) => a.node.localeCompare(b.node)),
      ['left', 'right'].map((node) => ({ node, value, metadata: entries }))
    );
  }
});
