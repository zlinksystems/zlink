const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');
const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

test('Public User Spot creation exposes its generation as bigint', async (t) => {
  const hostClock = fixedRidHostClock(t);
  let contextGeneration;
  class GenerationSpot {
    async onInitialize() {
      contextGeneration = this.context.objectGeneration;
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(GenerationSpot);
  const builder = nestjs.zlinkFramework().options({ locations: { storeInstance: new ZLinkInMemoryLocationStore() } });
  builder.configureLocations().ownerLeaseFencingMarginMs(1_100);
  builder
    .addRouteMesh('generation-boundary-public')
    .listen('tcp://127.0.0.1:0')
    .routingId('generation-boundary-public-node')
    .objects()
    .server()
    .addSpotFactory('generation-boundary', GenerationSpot, (factory) =>
      factory.disableRelocation()
    );
  class AppModule {}
  Module({ imports: [nestjs.ZLinkModule.forRoot(builder.build())], providers: [GenerationSpot] })(
    AppModule
  );
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  try {
    await finishFixedRidHostStartup(
      app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
      hostClock,
      framework.ZLinkFrameworkRuntimeState.Preparing
    );
    const spots = app.get(nestjs.ZLINK_SPOT_MANAGER);
    const created = await spots
      .create('generation-boundary')
      .inMesh('generation-boundary-public')
      .submit();
    assert.equal(contextGeneration, created.spot.objectGeneration);
    assert.equal(typeof contextGeneration, 'bigint');
  } finally {
    await app.close();
  }
});

for (const generation of [9007199254740992n, 9223372036854775807n]) {
  test(`Instance context preserves object generation ${generation}`, async () => {
    let contextGeneration;
    class GenerationSpot {
      async onInitialize() {
        contextGeneration = this.context.objectGeneration;
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      spotFactories: [],
      detachedTaskRunner,
      instanceSpotFactories: new Map([
        ['generation-boundary.mesh', new Map([['generation-boundary', GenerationSpot]])]
      ])
    });
    const spotId = zlink.RoutingId.from(`generation-boundary-${generation}`);
    try {
      await manager.materializeInstance(
        'generation-boundary.mesh',
        'generation-boundary',
        spotId,
        generation
      );
      assert.equal(contextGeneration, generation);
    } finally {
      await manager.close('generation-boundary.mesh', spotId);
    }
  });
}
