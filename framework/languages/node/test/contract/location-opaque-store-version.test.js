'use strict';

const { EmptyLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCreateState
} = require('../../packages/framework/dist');
const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist/internal');
const { etcdFixture } = require('./helpers/etcd-fixture');

const meshName = 'opaque-version';
const versionPrefix = 'e1:0123456789abcdef:';

// Etcd spec §3.4: the Framework does not interpret a Store version.
class OpaqueVersionStore extends EmptyLocationStoreForTesting {
  async read(key, signal) {
    const result = await super.read(key, signal);
    return result.kind === 'found' ? { ...result, value: withOpaqueVersion(result.value) } : result;
  }

  async write(request, signal) {
    const conditions = request.conditions.map((condition) => {
      if (condition.kind !== 'version') return condition;
      const version = condition.expected.value;
      assert.ok(version.startsWith(versionPrefix), `Unknown Store version '${version}'`);
      return { ...condition, expected: { value: version.slice(versionPrefix.length) } };
    });
    const result = await super.write({ ...request, conditions }, signal);
    return result.kind === 'applied'
      ? { ...result, putVersions: result.putVersions.map(withOpaqueVersion) }
      : result;
  }

  async scan(request, signal) {
    const result = await super.scan(request, signal);
    if (result.kind !== 'page') return result;
    const items = result.value.items.map((item) => ({
      ...item,
      value: withOpaqueVersion(item.value)
    }));
    return { ...result, value: { ...result.value, items } };
  }
}

function withOpaqueVersion(entry) {
  return { ...entry, version: { value: versionPrefix + entry.version.value } };
}

async function serveUserSpot(store) {
  class Ping {}
  class Room {
    requests = 0;
  }
  Injectable({ scope: Scope.TRANSIENT })(Room);
  class PingHandler {
    async handle(room) {
      room.requests += 1;
      return { requests: room.requests };
    }
  }
  nestjs.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Ping' })(PingHandler);

  const builder = nestjs.zlinkFramework().addLocationStore(store);
  const objects = builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').objects();
  objects.client();
  objects.server().addSpotFactory('room', Room, (factory) => factory.disableRelocation());
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [Room, PingHandler]
  })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  try {
    const host = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
    const placement = app.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME_OPTIONS).mesh(meshName);
    const query = app.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY);
    const outbound = app.get(nestjs.ZLINK_SPOT_OUTBOUND);
    const publishedDescriptor = async () =>
      (await query.listMeshNodeDescriptors(meshName)).items.at(0);
    assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Serving);

    const created = await app
      .get(nestjs.ZLINK_SPOT_MANAGER)
      .create('room')
      .inMesh(meshName)
      .timeout(10_000)
      .submit();
    assert.equal(created.state, ZLinkSpotCreateState.Created);
    const ping = () =>
      outbound.requestToSpot(created.spot.spotId, new Ping()).timeout(10_000).submit();
    assert.deepEqual(await ping(), { requests: 1 });

    let previous = await publishedDescriptor();
    for (let round = 1; round <= 3; round += 1) {
      assert.equal(await host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
      placement.placementWeight = 100 + round;
      let current = await publishedDescriptor();
      const deadline = performance.now() + 10_000;
      while (current.placementWeight !== 100 + round) {
        assert.ok(performance.now() < deadline, `descriptor update ${round} was not published`);
        await delay(10);
        current = await publishedDescriptor();
      }
      assert.ok(current.descriptorRevision > previous.descriptorRevision);
      assert.equal(current.state, ZLinkFrameworkRuntimeState.Serving);
      assert.equal(host.status.state, ZLinkFrameworkRuntimeState.Serving);
      assert.deepEqual(await ping(), { requests: 1 + round });
      previous = current;
    }
  } finally {
    await app.close();
  }
}

test('a host serves a User Spot through a Store whose versions are not numbers', async () => {
  await serveUserSpot(new OpaqueVersionStore());
});

test('a host serves a User Spot through a Store whose versions are numbers', async () => {
  await serveUserSpot(new ZLinkInMemoryLocationStore());
});

test('a host serves a User Spot through the etcd Location Store', async (t) => {
  const fixture = await etcdFixture(t);
  if (fixture === undefined) return;
  await serveUserSpot(fixture.location);
});
