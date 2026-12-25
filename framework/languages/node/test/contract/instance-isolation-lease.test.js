'use strict';
// Location runtime §3.5: an unreadable authority record stops only its own ID. The host keeps its
// lease and creates other IDs. The record stays until the old Spot has ended, and then goes away.
const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist/internal');
const nestjs = require('../../packages/nestjs/dist');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const { fixedRidHostClock } = require('../helpers/fixed-rid-host-clock');
const deferred = require('./helpers/deferred.cjs');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');

const MESH = 'isolation-lease';
const TTL_MS = 30_000;
const RENEW_MS = 5_000;

async function startHost(t) {
  const clock = fixedRidHostClock(t);
  let made = 0;
  let hold;
  const cleanup = { failure: undefined, failed: 0, ended: 0 };
  class Ping {}
  class Room {
    onInitialize() {
      this.number = ++made;
    }
  }
  class PingHandler {
    async handle(spot) {
      const current = hold;
      hold = undefined;
      current?.entered.resolve();
      await current?.released.promise;
      return { number: spot.number };
    }
    dispose() {
      const { failure } = cleanup;
      if (failure === undefined) {
        cleanup.ended++;
        return;
      }
      cleanup.failure = undefined;
      cleanup.failed++;
      throw failure;
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(Room);
  Injectable()(PingHandler);
  nestjs.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Ping' })(PingHandler);
  const storeNow = () => new Date(performance.timeOrigin + performance.now());
  const provider = new framework.ZLinkInMemoryProviderLocationStore(storeNow);
  const builder = nestjs
    .zlinkFramework()
    .addLocationStore(provider)
    .addRelocationStore(new MemoryRelocationStore());
  builder.configureLocations().ownerLeaseTtlMs(TTL_MS).ownerLeaseRenewIntervalMs(RENEW_MS);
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
  const location = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).locationOwner.currentRuntime;
  const record = { value: 'authority\0spot\0broken' };
  const marker = { value: 'authority-isolation\0spot\0broken' };
  const found = async (key) => (await provider.read(key)).kind === 'found';
  const ping = (spotId) =>
    outbound
      .requestToSpot(spotId, new Ping())
      .instanceSpot('room')
      .inMesh(MESH)
      .timeout(10 * TTL_MS)
      .submit();
  return {
    ping,
    found,
    record,
    cleanup,
    /** Starts a request whose handler runs until `release`. */
    async pingAndHold(spotId) {
      const current = (hold = { entered: deferred(), released: deferred() });
      const reply = ping(spotId);
      await Promise.race([current.entered.promise, reply]);
      return { reply, release: () => current.released.resolve() };
    },
    async breakRecord() {
      const row = JSON.parse(Buffer.from((await provider.read(record)).value.bytes));
      row.payload = Buffer.from('broken').toString('base64');
      const mutations = [{ kind: 'put', key: record, bytes: Buffer.from(JSON.stringify(row)) }];
      assert.equal((await provider.write({ conditions: [], mutations })).kind, 'applied');
      const reader = new framework.ZLinkLocationStoreRepository(provider, storeNow);
      await assert.rejects(reader.readAuthority(encodeAuthorityKey('user_spot', 'broken')), {
        kind: framework.ZLinkFrameworkErrorKind.DataLost
      });
      assert.equal(await found(marker), true);
    },
    /** One heartbeat, one renew interval after the last. */
    async heartbeat() {
      clock.advance(RENEW_MS);
      const renewed = await location.renewOwnerLeaseOnce();
      await turn();
      return renewed;
    },
    /** Heartbeats until the record is gone, within the longest removal wait. */
    async untilRemoved() {
      for (let passed = 0; passed <= 3 * TTL_MS; passed += RENEW_MS) {
        assert.equal(await this.heartbeat(), true);
        if (!(await found(record))) return;
      }
      assert.fail('The unreadable record was not removed.');
    }
  };
}

/** The host outlives its first lease by renewals, and creates another ID after each one. */
async function assertHostServes(host) {
  for (let passed = 0; passed <= 2 * TTL_MS; passed += RENEW_MS) {
    assert.equal(await host.heartbeat(), true);
    await host.ping(`other-${passed}`);
    assert.equal(await host.found(host.record), true);
  }
}

test('other IDs are created while the first handler of an unreadable ID runs', async (t) => {
  const host = await startHost(t);
  const first = await host.pingAndHold('broken');
  await host.breakRecord();
  await assertHostServes(host);
  first.release();
  assert.deepEqual(await first.reply, { number: 1 });
  await host.untilRemoved();
  assert.ok((await host.ping('broken')).number > 1);
});

test('other IDs are created while a later handler of an unreadable ID outlasts the lease', async (t) => {
  const host = await startHost(t);
  assert.deepEqual(await host.ping('broken'), { number: 1 });
  const second = await host.pingAndHold('broken');
  await host.breakRecord();
  await assertHostServes(host);
  second.release();
  assert.deepEqual(await second.reply, { number: 1 });
  await host.untilRemoved();
  assert.ok((await host.ping('broken')).number > 1);
});

test('other IDs are created after the cleanup of an unreadable ID failed once', async (t) => {
  const host = await startHost(t);
  assert.deepEqual(await host.ping('broken'), { number: 1 });
  await host.breakRecord();
  host.cleanup.failure = new Error('The handler cleanup failed.');
  assert.equal(await host.heartbeat(), true);
  assert.equal(host.cleanup.failed, 1);
  assert.equal(host.cleanup.ended, 0);
  await host.ping('other');
  await host.untilRemoved();
  assert.equal(host.cleanup.ended, 1);
  assert.ok((await host.ping('broken')).number > 1);
});
