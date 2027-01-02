'use strict';

// Spot and Actor membership §4: OnJoinedActor runs after the Join commit, so its exception is
// reported and does not change the committed Accepted. The Actor keeps working at its target.
const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const telemetry = require('./helpers/telemetry-log-capture');

const MESH = 'joined-callback-failure';

for (const { from, to, remote } of [
  { from: 'entry', to: 'room', remote: false },
  { from: 'room', to: 'room', remote: false },
  { from: 'room', to: 'entry', remote: false },
  { from: 'entry', to: 'room', remote: true },
  { from: 'room', to: 'room', remote: true }
])
  for (const throws of [false, true])
    test(
      `${remote ? 'remote' : 'same-node'} Join ${from} to ${to}, OnJoinedActor ${throws ? 'throws' : 'returns'}`,
      { timeout: 40_000 },
      async () => {
        const locations = new ZLinkInMemoryProviderLocationStore();
        const apps = [];
        const events = [];
        let armed = false;
        telemetry.reset();
        let context;

        class Join {
          constructor(spotId) {
            this.spotId = spotId;
          }
        }
        class Probe {}
        class Player {
          constructor(actorContext) {
            this.context = actorContext;
            context = actorContext;
          }
          async onJoinCompleted(completion) {
            const failure =
              completion.error === undefined
                ? (completion.kind ?? '')
                : `${completion.error?.name}: ${completion.error?.message}`;
            events.push(`completed:${completion.status}${failure === '' ? '' : `(${failure})`}`);
          }
        }
        class Factory {
          create(actorContext) {
            return new Player(actorContext);
          }
        }
        const joined = (name) => {
          events.push(`joined:${name}`);
          if (armed && throws) throw new Error('application joined failure');
        };
        class Entry {
          async onJoinedActor() {
            joined('entry');
          }
          async onLeaveActor() {
            events.push('left:entry');
          }
        }
        class Room {
          async onActorJoin() {
            return { accepted: true };
          }
          async onJoinedActor() {
            joined('room');
          }
          async onLeaveActor() {
            events.push('left:room');
          }
        }
        class JoinHandler {
          async handle(_spot, actor, _context, message) {
            if (message.spotId === undefined) actor.context.joinEntrySpot().defer();
            else actor.context.joinSpot(message.spotId).defer();
          }
        }
        class RoomJoinHandler extends JoinHandler {}
        class ProbeHandler {
          async handle(spot, actor) {
            return {
              spot: spot instanceof Room ? 'room' : 'entry',
              spotId: String(actor.context.spotId)
            };
          }
        }
        class RoomProbeHandler extends ProbeHandler {}
        nest.zlinkEntrySpotActorSendHandler({
          entrySpot: () => Entry,
          actor: () => Player,
          packetName: 'Join'
        })(JoinHandler);
        nest.zlinkSpotActorSendHandler({
          spot: () => Room,
          actor: () => Player,
          packetName: 'Join'
        })(RoomJoinHandler);
        nest.zlinkEntrySpotActorRequestHandler({
          entrySpot: () => Entry,
          actor: () => Player,
          packetName: 'Probe'
        })(ProbeHandler);
        nest.zlinkSpotActorRequestHandler({
          spot: () => Room,
          actor: () => Player,
          packetName: 'Probe'
        })(RoomProbeHandler);

        async function start(name) {
          const builder = nest
            .zlinkFramework()
            .addLocationStore(locations);
          builder.configureLocations().pollingIntervalMs(20);
          const mesh = builder
            .addRouteMesh(MESH)
            .setRoutingIdPrefix(name)
            .listen('tcp://127.0.0.1:0');
          mesh
            .objects()
            .server()
            .addEntrySpot(Entry, 'Player')
            .addActorFactory('Player', Factory, (factory) => factory.recreateOnRelocation())
            .addSpotFactory(name, Room, (factory) => factory.disableRelocation());
          class Host {}
          Module({
            imports: [nest.ZLinkModule.forRoot(builder.build())],
            providers: [JoinHandler, RoomJoinHandler, ProbeHandler, RoomProbeHandler]
          })(Host);
          const app = await NestFactory.createApplicationContext(Host, {
            logger: false,
            abortOnError: false
          });
          apps.push(app);
          return app;
        }
        async function room(app, name, spotId) {
          await app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, name).inMesh(MESH).submit();
        }
        async function waitFor(condition, milliseconds) {
          const until = performance.now() + milliseconds;
          while (!condition() && performance.now() < until) await delay(10);
          return condition();
        }

        try {
          const source = await start('source');
          const actors = source.get(nest.ZLINK_ACTOR_MANAGER);
          const client = source.get(nest.ZLINK_ACTOR_CLIENT);
          await actors.create('player', 'Player').inMesh(MESH).submit();
          await room(source, 'source', 'first-room');
          if (from === 'room') {
            await client.sendToActor('player', new Join('first-room')).submit();
            assert.ok(
              await waitFor(
                () =>
                  events.some((event) => event.startsWith('completed:')) &&
                  events.includes('joined:room') &&
                  events.includes('left:entry'),
                5_000
              ),
              `setup: ${events}`
            );
          }
          const target = remote ? await start('target') : source;
          if (remote)
            for (const app of apps)
              assert.ok(
                await waitFor(
                  () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount === 1,
                  10_000
                ),
                'setup: peer'
              );
          if (to === 'room') await room(target, remote ? 'target' : 'source', 'second-room');
          await delay(100);
          events.length = 0;
          armed = true;

          await client
            .sendToActor('player', new Join(to === 'room' ? 'second-room' : undefined))
            .submit();
          assert.ok(
            await waitFor(
              () =>
                events.some((event) => event.startsWith('completed:')) &&
                events.includes(`joined:${to}`) &&
                events.includes(`left:${from}`),
              10_000
            ),
            `callbacks: ${JSON.stringify(events)}`
          );
          const authority = await new ZLinkLocationStoreRepository(locations).readAuthority(
            encodeAuthorityKey('actor', 'player')
          );
          const stored = decodeActorAuthorityIdentity(
            authority.payload,
            authority.objectGeneration
          );
          const reply = await client
            .requestToActor('player', new Probe())
            .timeout(4_000)
            .submit()
            .catch((error) => ({ failed: `${error.kind ?? error.name}: ${error.message}` }));
          const facts = {
            join: `${remote ? 'remote' : 'same-node'} ${from}->${to} ${throws ? 'throws' : 'returns'}`,
            events: [...events],
            memorySpot: String(context.spotId),
            storeSpot: String(stored.spotId),
            storeNode: String(stored.actor.nodeRid).split('-')[0],
            reply
          };
          await telemetry.observed();
          facts.reports = telemetry.records.filter((record) =>
            JSON.stringify(record).includes('OnJoinedActor')
          );
          const line = JSON.stringify(facts);
          assert.deepEqual(
            events.filter((event) => event.startsWith('completed:')),
            ['completed:accepted'],
            line
          );
          for (const callback of [`joined:${to}`, `left:${from}`])
            assert.equal(events.filter((event) => event === callback).length, 1, line);
          assert.equal(facts.reports.length, throws ? 1 : 0, line);
          assert.equal(reply.spot, to, line);
          assert.equal(reply.spotId, facts.memorySpot, line);
          if (to === 'room') assert.equal(facts.storeSpot, 'second-room', line);
          else assert.ok(!['first-room', 'second-room'].includes(facts.storeSpot), line);
          assert.equal(facts.storeNode, remote ? 'target' : 'source', line);
        } finally {
          for (const app of apps.reverse())
            await Promise.race([app.close(), delay(5_000, undefined, { ref: false })]);
        }
      }
    );

test.after(() => telemetry.close());
