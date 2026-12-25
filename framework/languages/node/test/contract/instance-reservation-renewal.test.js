'use strict';
// Location runtime §7.1: the owner lease renewal of the host deletes a reservation that the Store
// applied after its request had failed.
const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const nestjs = require('../../packages/nestjs/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

const TIMEOUT_MS = 10_000;
const LIMIT = { timeout: 60_000 };

const isAuthority = ({ value }) => value.startsWith('authority\0');

/** Loses the first reservation write and every read of the record until `applyLate` runs it. */
class LateWriteStore extends ZLinkInMemoryProviderLocationStore {
  #late;
  #lost = false;
  #reportDeleted;
  deleted = new Promise((resolve) => {
    this.#reportDeleted = resolve;
  });

  async applyLate() {
    this.#lost = false;
    return super.write(this.#late);
  }

  async read(key, signal) {
    if (this.#lost && isAuthority(key)) throw new Error('read failed');
    return super.read(key, signal);
  }

  async write(request, signal) {
    const reserves = request.mutations.some(({ kind, key }) => kind === 'put' && isAuthority(key));
    if (reserves && this.#late === undefined) {
      this.#late = request;
      this.#lost = true;
      throw new Error('write failed');
    }
    const result = await super.write(request, signal);
    if (request.mutations.some(({ kind, key }) => kind === 'delete' && isAuthority(key)))
      this.#reportDeleted();
    return result;
  }
}

test('a host deletes its late reservation when it renews the owner lease', LIMIT, async (t) => {
  // Only the test moves the date, so no step has to end before a deadline of real time.
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const clock = fixedRidHostClock(t);
  class Ping {}
  class Probe {}
  class PingHandler {
    handle() {
      return { ok: true };
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(Probe);
  Injectable()(PingHandler);
  nestjs.zlinkSpotPacketHandler({ spot: () => Probe, packetName: 'Ping' })(PingHandler);
  const store = new LateWriteStore();
  const builder = nestjs
    .zlinkFramework()
    .addLocationStore(store)
    .addRelocationStore(new MemoryRelocationStore());
  builder.configureLocations().ownerLeaseFencingMarginMs(1_100).ownerLeaseRenewIntervalMs(50);
  builder
    .addRouteMesh('renewal')
    .listen('tcp://127.0.0.1:0')
    .routingId('renewal-node')
    .objects()
    .server()
    .addInstanceSpotFactory('probe', Probe, (factory) => factory.disableRelocation());
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [Probe, PingHandler]
  })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  t.after(() => app.close());
  await finishFixedRidHostStartup(
    app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
    clock,
    framework.ZLinkFrameworkRuntimeState.Preparing
  );
  const request = () =>
    app
      .get(nestjs.ZLINK_SPOT_OUTBOUND)
      .requestToSpot('tenant', new Ping())
      .instanceSpot('probe')
      .timeout(TIMEOUT_MS);

  await assert.rejects(request().submit(), {
    kind: framework.ZLinkFrameworkErrorKind.Unavailable
  });
  assert.equal((await store.applyLate()).kind, 'applied');
  t.mock.timers.setTime(Date.now() + TIMEOUT_MS + 1);
  await store.deleted;
  await request().submit();
});
