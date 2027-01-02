'use strict';
// Spot messaging §4: a request to a Ready Instance Spot that has no local application makes the
// application again. The caller on the same host gets the reply or the failure.
const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const nestjs = require('../../packages/nestjs/dist');

const MESH = 'ready-materialization';

// Node 20 is a required runtime (scripts/verify_node_abi_matrix.js:16) and it has no
// Promise.withResolvers; that arrived in Node 22.
function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function startHost(t) {
  const made = [];
  const room = { failure: undefined };
  class Ping {}
  class Room {
    onInitialize() {
      if (room.failure !== undefined) throw room.failure;
      made.push(this);
      this.number = made.length;
    }
  }
  class PingHandler {
    handle(spot) {
      return { number: spot.number };
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(Room);
  Injectable()(PingHandler);
  nestjs.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Ping' })(PingHandler);
  const builder = nestjs
    .zlinkFramework()
    .options({ locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() } });
  builder
    .addRouteMesh(MESH)
    .listen('tcp://127.0.0.1:0')
    .objects()
    .server()
    .addInstanceSpotFactory('room', Room, (factory) => factory.disableRelocation());
  class App {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [Room, PingHandler]
  })(App);
  const app = await NestFactory.createApplicationContext(App, {
    logger: false,
    abortOnError: false
  });
  t.after(() => app.close());
  const outbound = app.get(nestjs.ZLINK_SPOT_OUTBOUND);
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  const location = runtime.locationOwner.currentRuntime;
  return {
    runtime,
    made,
    room,
    ping: (spotId) =>
      outbound.requestToSpot(spotId, new Ping()).instanceSpot('room').inMesh(MESH).submit(),
    /** Drops the local application as a lost execution right does. The Ready record stays. */
    dropApplication: (spot) => location.discardExecution(spot)
  };
}

test('a local request to a Ready Instance Spot without its application gets the reply', async (t) => {
  const host = await startHost(t);
  assert.deepEqual(await host.ping('room-1'), { number: 1 });
  host.dropApplication(host.made[0]);

  assert.deepEqual(await host.ping('room-1'), { number: 2 });
  assert.deepEqual(await host.ping('room-1'), { number: 2 });
  assert.equal(host.made.length, 2);
});

test('a local request gets the failure of making the application again', async (t) => {
  const host = await startHost(t);
  assert.deepEqual(await host.ping('room-1'), { number: 1 });
  host.dropApplication(host.made[0]);

  host.room.failure = new Error('The Room is not available.');
  const expected = { kind: framework.ZLinkFrameworkErrorKind.InternalFailure };
  await assert.rejects(host.ping('room-1'), expected);
  await assert.rejects(host.ping('room-2'), expected);

  host.room.failure = undefined;
  assert.deepEqual(await host.ping('room-3'), { number: 2 });
  assert.deepEqual(await host.ping('room-1'), { number: 3 });
});

test(
  'host shutdown ends an unanswered Instance Ready write at its deadline',
  { timeout: 10000 },
  async (t) => {
    const { runtime, ping } = await startHost(t);
    const store = runtime.locationOwner.currentStores.locationStore;
    const entered = deferred();
    const reply = deferred();
    const commit = store.commit.bind(store);
    t.mock.method(store, 'commit', async (request, signal) => {
      entered.resolve(signal);
      await reply.promise;
      return commit(request, signal);
    });

    const request = assert.rejects(ping('held'));
    const signal = await entered.promise;
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const deadlineMs = 1000;
    const shutdown = runtime.shutdown({ deadlineMs });
    try {
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(signal.aborted, false);
      t.mock.timers.tick(deadlineMs);
      assert.equal(signal.aborted, true);
      t.mock.timers.reset();
      const result = await shutdown;
      assert.equal(result.reason, framework.ZLinkFrameworkTerminationReason.DeadlineExceeded);
      await request;
    } finally {
      // Let a broken host finish teardown even when the deadline assertion fails.
      reply.resolve();
    }
  }
);
