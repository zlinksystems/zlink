'use strict';
// Temporary probe: replays a received Spot record while the host stops.
const test = require('node:test');
const { Message } = require('@zlink-systems/zlink');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkEntrySpotActivation,
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/internal');
const {
  ZLinkSpotNodeRuntimeManager
} = require('../../packages/framework/dist/runtime/spots/spot-node-runtime-manager');

for (const how of ['shutdown', 'stop']) {
  for (const kind of ['entry', 'user']) {
    test(`probe ${how} ${kind}`, { timeout: 30000 }, async (t) => {
      const ran = [];
      let phase = 'running';
      let entry;
      class Player { constructor(context) { this.context = context; } }
      class Factory { async create(context) { return new Player(context); } }
      class Entry { async onCreateActor() { entry = this; return { accepted: true }; } }
      class Room {}
      class Ask {}
      class EntryAsk { async handle() { ran.push(phase); return { ok: true }; } }
      class RoomAsk { async handle() { ran.push(phase); return { ok: true }; } }
      nestjs.zlinkEntrySpotPacketHandler({ entrySpot: () => Entry, packetName: 'Ask' })(EntryAsk);
      nestjs.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Ask' })(RoomAsk);
      const captured = [];
      const dispatch = ZLinkSpotNodeRuntimeManager.prototype.dispatchMeshRecord;
      t.mock.method(ZLinkSpotNodeRuntimeManager.prototype, 'dispatchMeshRecord', function (mesh, owner, record) {
        if (owner.spotId !== null && record.parts?.length > 0)
          captured.push({ manager: this, mesh, owner, record, bytes: record.parts.map((p) => Buffer.from(p.data())) });
        return dispatch.call(this, mesh, owner, record);
      });
      const builder = nestjs.zlinkFramework().addLocationStore(new ZLinkInMemoryProviderLocationStore());
      builder.addRouteMesh('play').listen('tcp://127.0.0.1:0').objects().server()
        .addEntrySpot(Entry, 'player')
        .addActorFactory('player', Factory, (f) => f.disableRelocation())
        .addSpotFactory('room', Room, (f) => f.disableRelocation());
      class AppModule {}
      Module({ imports: [nestjs.ZLinkModule.forRoot(builder.build())], providers: [Factory, EntryAsk, RoomAsk] })(AppModule);
      const app = await NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
      t.after(() => app.close());
      await app.get(nestjs.ZLINK_ACTOR_MANAGER).create('alice', 'player').inMesh('play').submit();
      await app.get(nestjs.ZLINK_SPOT_MANAGER).getOrCreate('room-1', 'room').inMesh('play').submit();
      const spotId = kind === 'entry' ? entry.context.spotId : 'room-1';
      await app.get(nestjs.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Ask()).submit();
      const source = captured.findLast((c) => String(c.owner.spotId) === String(spotId));
      const outcomes = [];
      const replay = async (name) => {
        phase = name;
        let reply = 'no reply';
        const record = Object.create(source.record, {
          parts: { value: source.bytes.map((b) => Message.from(b)) },
          reply: { value: (parts) => {
            reply = Buffer.concat([].concat(parts).map((p) => Buffer.from(p.data?.() ?? p))).toString('latin1').replace(/[^\x20-\x7e]+/g, ' ').slice(0, 260);
            return 0;
          } }
        });
        const result = await Promise.race([
          Promise.resolve().then(() => dispatch.call(source.manager, source.mesh, source.owner, record)).then(() => 'done', (e) => `threw ${e.kind} ${e.message}`),
          new Promise((r) => setTimeout(r, 1500, 'no outcome'))
        ]);
        outcomes.push([name, result, reply]);
      };
      await replay('replay while running');
      const dispose = ZLinkEntrySpotActivation.prototype.dispose;
      t.mock.method(ZLinkEntrySpotActivation.prototype, 'dispose', async function (...args) {
        await replay('before Entry Spot dispose');
        await dispose.apply(this, args);
        await replay('after Entry Spot dispose');
      });
      await app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME)[how]();
      console.log('PROBE ' + JSON.stringify({ how, kind, ran, outcomes }));
    });
  }
}
