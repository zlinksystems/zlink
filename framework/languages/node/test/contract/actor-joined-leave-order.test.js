'use strict';

// Spot and Actor membership §4.1: leaveActor called from OnJoinedActor commits
// inside that lifecycle turn, and OnLeaveActor runs only after OnJoinedActor returns.
const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../../packages/nestjs/dist');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');

const MESH = 'joined-leave-order';

function deferred() {
  let resolve;
  const promise = new Promise((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

async function waitFor(condition, milliseconds) {
  const until = performance.now() + milliseconds;
  while (!condition() && performance.now() < until) await delay(10);
  return condition();
}

async function awaitWithTimeout(promise, milliseconds, label) {
  const timer = delay(milliseconds, undefined, { ref: false }).then(() => {
    throw new Error(`Timed out waiting for ${label}`);
  });
  return await Promise.race([promise, timer]);
}

for (const mode of ['SpotWide', 'PerActor']) {
  test(
    `remote Join OnJoinedActor leaveActor completes before OnLeaveActor (${mode})`,
    { timeout: 40_000 },
    async () => {
      const locations = new ZLinkInMemoryProviderLocationStore();
      const apps = [];
      const events = [];
      const entryJoined = deferred();

      class Join {
        constructor(spotId) {
          this.spotId = spotId;
        }
      }
      class Probe {}
      class Ping {}
      class Player {
        constructor(actorContext) {
          this.context = actorContext;
        }
        async onJoinCompleted(completion) {
          events.push(
            `completed:${completion.status}:${this.context.spotId === undefined ? 'entry' : String(this.context.spotId)}`
          );
        }
      }
      class Factory {
        create(actorContext) {
          return new Player(actorContext);
        }
      }
      class Entry {
        async onJoinedActor() {
          events.push('target:entry-joined');
          entryJoined.resolve();
        }
        async onLeaveActor() {
          events.push('entry-left');
        }
      }
      class Helper {
        async onActorJoin() {
          return { accepted: true };
        }
      }
      class Room {
        constructor(spotContext) {
          this.context = spotContext;
        }
        async onActorJoin() {
          return { accepted: true };
        }
        async onJoinedActor(actor) {
          events.push('room:joined-start');
          await this.context.leaveActor(actor);
          events.push('room:leave-ended');
          await delay(50);
          events.push('room:joined-end');
        }
        async onLeaveActor() {
          events.push('room:left');
        }
      }
      class PingHandler {
        async handle() {
          await entryJoined.promise;
          await delay(50);
          return { ok: true };
        }
      }
      class JoinHandler {
        async handle(_spot, actor, _context, message) {
          actor.context.joinSpot(message.spotId).defer();
        }
      }
      class ProbeHandler {
        async handle(spot, actor) {
          return {
            spot: spot instanceof Room ? 'room' : 'entry',
            spotId: String(actor.context.spotId)
          };
        }
      }
      class RoomProbeHandler extends ProbeHandler {}
      nest.zlinkSpotPacketHandler({
        spot: () => Helper,
        packetName: 'Ping'
      })(PingHandler);
      nest.zlinkEntrySpotActorSendHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);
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
        const builder = nest.zlinkFramework().addLocationStore(locations);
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
          .addSpotFactory(`${name}-helper`, Helper, (factory) => factory.disableRelocation())
          .addSpotFactory(name, Room, (factory) => {
            if (mode === 'PerActor') {
              factory.recreateOnRelocation();
              factory.executionMode(framework.ZLinkUserSpotExecutionMode.PerActor);
            } else {
              factory.disableRelocation();
            }
          });
        class Host {}
        Module({
          imports: [nest.ZLinkModule.forRoot(builder.build())],
          providers: [PingHandler, JoinHandler, ProbeHandler, RoomProbeHandler]
        })(Host);
        const app = await NestFactory.createApplicationContext(Host, {
          logger: false,
          abortOnError: false
        });
        apps.push(app);
        return app;
      }

      try {
        const source = await start('source');
        await source.get(nest.ZLINK_ACTOR_MANAGER).create('player', 'Player').inMesh(MESH).submit();
        const target = await start('target');
        for (const app of apps) {
          assert.ok(
            await waitFor(
              () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount === 1,
              10_000
            ),
            'peer ready'
          );
        }
        await target
          .get(nest.ZLINK_SPOT_MANAGER)
          .getOrCreate('helper', 'target-helper')
          .inMesh(MESH)
          .submit();
        await target
          .get(nest.ZLINK_SPOT_MANAGER)
          .getOrCreate('room', 'target')
          .inMesh(MESH)
          .submit();

        events.length = 0;
        const client = source.get(nest.ZLINK_ACTOR_CLIENT);
        await client.sendToActor('player', new Join('room')).submit();
        assert.ok(
          await waitFor(
            () =>
              events.includes('room:left') &&
              events.includes('room:joined-end') &&
              events.some((event) => event.startsWith('completed:')),
            15_000
          ),
          `events: ${JSON.stringify(events)}`
        );
        assert.deepEqual(
          events.filter((event) =>
            ['room:joined-start', 'room:leave-ended', 'room:joined-end', 'room:left'].includes(
              event
            )
          ),
          ['room:joined-start', 'room:leave-ended', 'room:joined-end', 'room:left'],
          `events: ${JSON.stringify(events)}`
        );
        assert.ok(
          events.includes('completed:accepted:entry'),
          `expected Accepted completion on Entry Spot, got ${JSON.stringify(events)}`
        );
        assert.ok(
          events.indexOf('room:joined-end') < events.indexOf('completed:accepted:entry'),
          `completion must run after OnJoinedActor: ${JSON.stringify(events)}`
        );
        const reply = await client.requestToActor('player', new Probe()).timeout(5_000).submit();
        assert.equal(reply.spot, 'entry');
      } finally {
        entryJoined.resolve();
        for (const app of apps.reverse()) {
          await Promise.race([app.close(), delay(5_000, undefined, { ref: false })]);
        }
      }
    }
  );

  test(
    `remote Join next Actor message runs after OnJoinedActor and completion (${mode})`,
    { timeout: 40_000 },
    async () => {
      const locations = new ZLinkInMemoryProviderLocationStore();
      const apps = [];
      const events = [];
      const appEntered = deferred();
      const releaseApp = deferred();
      const joinedEntered = deferred();
      const releaseJoined = deferred();

      class Join {
        constructor(spotId) {
          this.spotId = spotId;
        }
      }
      class Probe {}
      class HoldApp {}
      class Player {
        constructor(actorContext) {
          this.context = actorContext;
        }
        async onJoinCompleted(completion) {
          events.push(
            `completed:${completion.status}:${this.context.spotId === undefined ? 'entry' : String(this.context.spotId)}`
          );
        }
      }
      class Factory {
        create(actorContext) {
          return new Player(actorContext);
        }
      }
      class Entry {
        async onJoinedActor() {}
        async onLeaveActor() {}
      }
      class Room {
        constructor(spotContext) {
          this.context = spotContext;
        }
        async onActorJoin() {
          return { accepted: true };
        }
        async onJoinedActor() {
          events.push('room:joined-start');
          joinedEntered.resolve();
          await releaseJoined.promise;
          events.push('room:joined-end');
        }
        async onLeaveActor() {}
      }
      class HoldAppHandler {
        async handle() {
          appEntered.resolve();
          await releaseApp.promise;
        }
      }
      class JoinHandler {
        async handle(_spot, actor, _context, message) {
          actor.context.joinSpot(message.spotId).defer();
        }
      }
      class ProbeHandler {
        async handle(spot, actor) {
          events.push(spot instanceof Room ? 'room:probe' : 'entry:probe');
          return {
            spot: spot instanceof Room ? 'room' : 'entry',
            spotId: String(actor.context.spotId)
          };
        }
      }
      class RoomProbeHandler extends ProbeHandler {}
      nest.zlinkSpotPacketHandler({
        spot: () => Room,
        packetName: 'HoldApp'
      })(HoldAppHandler);
      nest.zlinkEntrySpotActorSendHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);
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
        const builder = nest.zlinkFramework().addLocationStore(locations);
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
          .addSpotFactory(name, Room, (factory) => {
            if (mode === 'PerActor') {
              factory.recreateOnRelocation();
              factory.executionMode(framework.ZLinkUserSpotExecutionMode.PerActor);
            } else {
              factory.disableRelocation();
            }
          });
        class Host {}
        Module({
          imports: [nest.ZLinkModule.forRoot(builder.build())],
          providers: [HoldAppHandler, JoinHandler, ProbeHandler, RoomProbeHandler]
        })(Host);
        const app = await NestFactory.createApplicationContext(Host, {
          logger: false,
          abortOnError: false
        });
        apps.push(app);
        return app;
      }

      try {
        const source = await start('source');
        await source.get(nest.ZLINK_ACTOR_MANAGER).create('player', 'Player').inMesh(MESH).submit();
        const target = await start('target');
        for (const app of apps) {
          assert.ok(
            await waitFor(
              () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount === 1,
              10_000
            ),
            'peer ready'
          );
        }
        await target
          .get(nest.ZLINK_SPOT_MANAGER)
          .getOrCreate('room', 'target')
          .inMesh(MESH)
          .submit();

        await target.get(nest.ZLINK_SPOT_OUTBOUND).sendToSpot('room', new HoldApp()).submit();
        await appEntered.promise;

        events.length = 0;
        const client = source.get(nest.ZLINK_ACTOR_CLIENT);
        await client.sendToActor('player', new Join('room')).submit();
        releaseApp.resolve();
        await joinedEntered.promise;

        const probeTask = client
          .requestToActor('player', new Probe())
          .timeout(5_000)
          .submit();
        releaseJoined.resolve();

        const reply = await probeTask;
        assert.equal(reply.spot, 'room');
        assert.ok(
          await waitFor(() => events.includes('completed:accepted:room'), 5_000),
          `events: ${JSON.stringify(events)}`
        );
        const joinedEnd = events.indexOf('room:joined-end');
        const completed = events.indexOf('completed:accepted:room');
        const probe = events.indexOf('room:probe');
        assert.ok(
          joinedEnd >= 0 && completed >= 0 && probe >= 0,
          `events: ${JSON.stringify(events)}`
        );
        assert.ok(joinedEnd < probe && completed < probe, `events: ${JSON.stringify(events)}`);
      } finally {
        releaseApp.resolve();
        releaseJoined.resolve();
        for (const app of apps.reverse()) {
          await Promise.race([app.close(), delay(5_000, undefined, { ref: false })]);
        }
      }
    }
  );
}

test(
  'remote Join external leaveActor waits for relocation instead of bypassing it (PerActor)',
  { timeout: 40_000 },
  async () => {
    const locations = new ZLinkInMemoryProviderLocationStore();
    const apps = [];
    const events = [];
    const joinedEntered = deferred();
    const releaseJoined = deferred();
    let joinedActor;

    class Join {
      constructor(spotId) {
        this.spotId = spotId;
      }
    }
    class ExternalLeave {}
    class Probe {}
    class Player {
      constructor(actorContext) {
        this.context = actorContext;
      }
      async onJoinCompleted(completion) {
        events.push(`completed:${completion.status}`);
      }
    }
    class Factory {
      create(actorContext) {
        return new Player(actorContext);
      }
    }
    class Entry {
      async onJoinedActor() {}
      async onLeaveActor() {}
    }
    class Room {
      constructor(spotContext) {
        this.context = spotContext;
      }
      async onActorJoin() {
        return { accepted: true };
      }
      async onJoinedActor(actor) {
        joinedActor = actor;
        events.push('room:joined-start');
        joinedEntered.resolve();
        await releaseJoined.promise;
        events.push('room:joined-end');
      }
      async onLeaveActor() {
        events.push('room:left');
      }
    }
    class JoinHandler {
      async handle(_spot, actor, _context, message) {
        actor.context.joinSpot(message.spotId).defer();
      }
    }
    class ExternalLeaveHandler {
      async handle(spot) {
        events.push('external-leave:start');
        await spot.context.leaveActor(joinedActor);
        events.push('external-leave:end');
        return { ok: true };
      }
    }
    class ProbeHandler {
      async handle(spot) {
        return { spot: spot instanceof Room ? 'room' : 'entry' };
      }
    }
    class RoomProbeHandler extends ProbeHandler {}
    nest.zlinkEntrySpotActorSendHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(JoinHandler);
    nest.zlinkSpotPacketHandler({
      spot: () => Room,
      packetName: 'ExternalLeave'
    })(ExternalLeaveHandler);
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
      const builder = nest.zlinkFramework().addLocationStore(locations);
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
        .addSpotFactory(name, Room, (factory) => {
          factory.recreateOnRelocation();
          factory.executionMode(framework.ZLinkUserSpotExecutionMode.PerActor);
        });
      class Host {}
      Module({
        imports: [nest.ZLinkModule.forRoot(builder.build())],
        providers: [JoinHandler, ExternalLeaveHandler, ProbeHandler, RoomProbeHandler]
      })(Host);
      const app = await NestFactory.createApplicationContext(Host, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      return app;
    }

    try {
      const source = await start('source');
      await source.get(nest.ZLINK_ACTOR_MANAGER).create('player', 'Player').inMesh(MESH).submit();
      const target = await start('target');
      for (const app of apps) {
        assert.ok(
          await waitFor(
            () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount === 1,
            10_000
          ),
          'peer ready'
        );
      }
      await target
        .get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate('room', 'target')
        .inMesh(MESH)
        .submit();

      events.length = 0;
      const client = source.get(nest.ZLINK_ACTOR_CLIENT);
      await client.sendToActor('player', new Join('room')).submit();
      await joinedEntered.promise;

      let externalDone = false;
      const externalLeaveTask = target
        .get(nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot('room', new ExternalLeave())
        .timeout(10_000)
        .submit()
        .then((reply) => {
          externalDone = true;
          return reply;
        });

      await delay(80);
      assert.equal(externalDone, false, `external leave must wait: ${JSON.stringify(events)}`);
      releaseJoined.resolve();

      const leaveReply = await externalLeaveTask;
      assert.equal(leaveReply.ok, true);
      assert.ok(
        await waitFor(() => events.includes('room:left'), 10_000),
        `events: ${JSON.stringify(events)}`
      );
      assert.ok(
        events.indexOf('room:joined-end') < events.indexOf('external-leave:end'),
        `events: ${JSON.stringify(events)}`
      );
      const probe = await client.requestToActor('player', new Probe()).timeout(5_000).submit();
      assert.equal(probe.spot, 'entry');
    } finally {
      releaseJoined.resolve();
      for (const app of apps.reverse()) {
        await Promise.race([app.close(), delay(5_000, undefined, { ref: false })]);
      }
    }
  }
);

test(
  'detached leaveActor from remote Join OnJoinedActor is rejected when Store read resumes after callback ends',
  { timeout: 60_000 },
  async () => {
    const locations = new ZLinkInMemoryProviderLocationStore();
    const actorAuthorityKey = 'authority\0actor\0player';
    let holdCommitRead = false;
    let holdNormalizeWrite = false;
    const commitReadEntered = deferred();
    const releaseCommitRead = deferred();
    const normalizeWriteEntered = deferred();
    const releaseNormalizeWrite = deferred();

    const targetLocations = Object.create(locations);
    targetLocations.read = async (key, signal) => {
      const holdThisRead = holdCommitRead && String(key?.value ?? key) === actorAuthorityKey;
      if (holdThisRead) holdCommitRead = false;
      const result = await locations.read(key, signal);
      if (holdThisRead) {
        commitReadEntered.resolve();
        await releaseCommitRead.promise;
      }
      return result;
    };
    targetLocations.write = async (request, signal) => {
      const touchesPlayerAuthority =
        request?.mutations?.some((m) => String(m?.key?.value ?? m?.key ?? '') === actorAuthorityKey) ??
        false;
      if (holdNormalizeWrite && touchesPlayerAuthority) {
        holdNormalizeWrite = false;
        normalizeWriteEntered.resolve();
        await releaseNormalizeWrite.promise;
      }
      return await locations.write(request, signal);
    };

    const events = [];
    const apps = [];
    const detachedLeaveResult = deferred();

    class Join {
      constructor(spotId = '') {
        this.spotId = spotId;
      }
    }
    class Probe {}

    class Player {
      constructor(context) {
        this.context = context;
      }
      async onJoinCompleted(result) {
        events.push(`completed:${result.status}`);
      }
    }
    class Factory {
      create(context) {
        return new Player(context);
      }
    }
    class Entry {
      constructor(context) {
        this.context = context;
      }
      async onJoinedActor() {
        events.push('entry:joined');
      }
      async onLeaveActor() {}
    }
    class Room {
      constructor(context) {
        this.context = context;
      }
      async onActorJoin() {
        return { accepted: true };
      }
      async onJoinedActor(actor) {
        events.push('room:joined-start');
        holdCommitRead = true;
        this.context
          .leaveActor(actor)
          .then(
            () => detachedLeaveResult.resolve({ status: 'left' }),
            (error) => detachedLeaveResult.resolve({ status: 'failed', error })
          );
        await awaitWithTimeout(commitReadEntered.promise, 15_000, 'commitReadEntered');
        holdNormalizeWrite = true;
        events.push('room:joined-end');
      }
      async onLeaveActor() {
        events.push('room:left');
      }
    }
    class JoinHandler {
      async handle(_spot, actor, _context, message) {
        actor.context.joinSpot(message.spotId).defer();
      }
    }
    class ProbeHandler {
      async handle(spot) {
        return { spot: spot instanceof Room ? 'room' : 'entry' };
      }
    }
    class RoomProbeHandler extends ProbeHandler {}
    nest.zlinkEntrySpotActorSendHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(JoinHandler);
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
        .addLocationStore(name === 'target' ? targetLocations : locations);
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
        .addSpotFactory(name, Room, (factory) => {
          factory.recreateOnRelocation();
          factory.executionMode(framework.ZLinkUserSpotExecutionMode.SpotWide);
        });
      class Host {}
      Module({
        imports: [nest.ZLinkModule.forRoot(builder.build())],
        providers: [JoinHandler, ProbeHandler, RoomProbeHandler]
      })(Host);
      const app = await NestFactory.createApplicationContext(Host, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      return app;
    }

    try {
      const source = await start('source');
      await source.get(nest.ZLINK_ACTOR_MANAGER).create('player', 'Player').inMesh(MESH).submit();
      const target = await start('target');
      for (const app of apps) {
        assert.ok(
          await waitFor(
            () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount === 1,
            10_000
          ),
          'peer ready'
        );
      }
      await target
        .get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate('room', 'target')
        .inMesh(MESH)
        .submit();

      events.length = 0;
      const client = source.get(nest.ZLINK_ACTOR_CLIENT);
      await client.sendToActor('player', new Join('room')).submit();

      await awaitWithTimeout(normalizeWriteEntered.promise, 15_000, 'normalizeWriteEntered');
      releaseCommitRead.resolve();
      const outcome = await awaitWithTimeout(
        detachedLeaveResult.promise,
        15_000,
        'detachedLeaveResult'
      );
      assert.equal(outcome.status, 'failed', `detached leave must fail: ${JSON.stringify(events)}`);
      assert.ok(outcome.error instanceof framework.ZLinkFrameworkException);
      assert.equal(outcome.error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
      assert.match(outcome.error.message, /relocation has not finished/);
      releaseNormalizeWrite.resolve();

      assert.ok(
        await waitFor(() => events.includes('completed:accepted'), 10_000),
        `events: ${JSON.stringify(events)}`
      );
      assert.equal(events.includes('room:left'), false, `events: ${JSON.stringify(events)}`);
      const probe = await client.requestToActor('player', new Probe()).timeout(5_000).submit();
      assert.equal(probe.spot, 'room');
    } finally {
      releaseCommitRead.resolve();
      releaseNormalizeWrite.resolve();
      for (const app of apps.reverse()) {
        await Promise.race([app.close(), delay(5_000, undefined, { ref: false })]);
      }
    }
  }
);
