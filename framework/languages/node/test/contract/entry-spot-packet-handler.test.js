'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const { createEmptyInMemoryLocationStoreForTesting } = require('../../packages/framework/dist/internal');

test(
  'an Entry Spot handler receives a send and replies to a request',
  { timeout: 20000 },
  async (t) => {
    class EntryNote {
      constructor(value) {
        this.value = value;
      }
    }
    class EntryAsk extends EntryNote {}
    class Player {
      constructor(context) {
        this.context = context;
      }
    }
    class Factory {
      async create(context) {
        return new Player(context);
      }
    }
    let entrySpot;
    class Entry {
      async onCreateActor() {
        entrySpot = this;
        return { accepted: true };
      }
    }
    let received;
    const noted = new Promise((resolve) => {
      received = resolve;
    });
    class NoteHandler {
      async handle(spot, message) {
        received({ spot, value: message.value });
      }
    }
    class AskHandler {
      async handle(spot, message) {
        return { value: message.value + 1, spotId: spot.context.spotId };
      }
    }
    const handler = (packetName) =>
      nestjs.zlinkEntrySpotPacketHandler({ entrySpot: () => Entry, packetName });
    handler('EntryNote')(NoteHandler);
    handler('EntryAsk')(AskHandler);
    const builder = nestjs
      .zlinkFramework()
      .addLocationStore(createEmptyInMemoryLocationStoreForTesting());
    builder
      .addRouteMesh('play')
      .listen('tcp://127.0.0.1:0')
      .objects()
      .server()
      .addEntrySpot(Entry, 'player')
      .addActorFactory('player', Factory, (factory) => factory.disableRelocation());
    class AppModule {}
    Module({
      imports: [nestjs.ZLinkModule.forRoot(builder.build())],
      providers: [Factory, NoteHandler, AskHandler]
    })(AppModule);
    const app = await NestFactory.createApplicationContext(AppModule, {
      logger: false,
      abortOnError: false
    });
    t.after(() => app.close());
    await app.get(nestjs.ZLINK_ACTOR_MANAGER).create('alice', 'player').inMesh('play').submit();
    const { spotId } = entrySpot.context;
    const outbound = app.get(nestjs.ZLINK_SPOT_OUTBOUND);

    assert.deepEqual(await outbound.requestToSpot(spotId, new EntryAsk(2)).submit(), {
      value: 3,
      spotId
    });
    await outbound.sendToSpot(spotId, new EntryNote(1)).submit();
    assert.deepEqual(await noted, { spot: entrySpot, value: 1 });
  }
);
