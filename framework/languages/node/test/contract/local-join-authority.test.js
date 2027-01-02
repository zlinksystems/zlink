if (process.env.ZLINK_JOIN_TEST_FLOW_FILE) {
  const fs = require('node:fs');
  const { logs } = require('@opentelemetry/api-logs');
  const { LoggerProvider, SimpleLogRecordProcessor } = require('@opentelemetry/sdk-logs');
  logs.setGlobalLoggerProvider(
    new LoggerProvider({
      processors: [
        new SimpleLogRecordProcessor({
          exporter: {
            export(records, done) {
              for (const record of records)
                fs.appendFileSync(
                  process.env.ZLINK_JOIN_TEST_FLOW_FILE,
                  JSON.stringify({ body: record.body, ...record.attributes }) + '\n'
                );
              done({ code: 0 });
            },
            async shutdown() {},
            async forceFlush() {}
          }
        })
      ]
    })
  );
}

const assert = require('node:assert/strict');
const test = require('node:test');
const PUBLIC_OPERATION_TIMEOUT_MS = 5_000;
const OBSERVATION_INTERVAL_MS = 10;
const RELOCATION_TEST_TIMEOUT_MS = 30_000;
// This test checks safe-status publication, not the elapsed Message Follow duration.
// Leave time for follow expiry and observer delivery within the operation budget.
const SOURCE_FOLLOW_DURATION_MS = 1_000;
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const nestjs = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const { actorAuthorityPayload, userSpotAuthorityPayload } = require('./helpers/location-aggregate-fixture');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  ZLinkActorLocationClaims
} = require('../../packages/framework/dist/runtime/locations/actor-location-claims');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
// Creation and Join use public managers, typed dispatch and completion callbacks.
// The Store contract assertion checks membership, which the public object query
// does not expose (it only returns the object's owner and generation).
for (const failure of ['none', 'missing', 'generation', 'internal'])
  test(
    failure === 'none'
      ? 'placement-created same-node Player commits Table and Entry membership before Accepted'
      : `public deferred Join preserves ${failure} failure kind`,
    { timeout: 15000 },
    async () => {
      const completions = [];
      let failCommit = async () => {};
      let completed;
      class Join {
        constructor(spotId) {
          this.spotId = spotId;
        }
      }
      class Player {
        constructor(context) {
          this.context = context;
        }
        async onJoinCompleted(completion) {
          completions.push(completion);
          completed(completion);
        }
      }
      class PlayerFactory {
        async create(context) {
          return new Player(context);
        }
      }
      class Entry {
        constructor(context) {
          this.context = context;
        }
        configure() {}
      }
      class Table {
        constructor(context) {
          this.context = context;
        }
        configure() {}
        async onActorJoin() {
          await failCommit();
          return { accepted: true };
        }
        async onJoinedActor() {}
        async onLeaveActor() {}
      }
      class JoinHandler {
        async handle(_spot, actor, _context, request) {
          if (request.spotId === undefined) actor.context.joinEntrySpot().defer();
          else actor.context.joinSpot(request.spotId).defer();
        }
      }
      nestjs.zlinkEntrySpotActorSendHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Join'
      })(JoinHandler);
      class LeaveHandler extends JoinHandler {}
      nestjs.zlinkSpotActorSendHandler({
        spot: () => Table,
        actor: () => Player,
        packetName: 'Join'
      })(LeaveHandler);
      const provider = createEmptyInMemoryLocationStoreForTesting();
      const builder = nestjs.zlinkFramework().addLocationStore(provider);
      builder
        .addRouteMesh('play')
        .listen(`inproc://join-authority-${process.pid}`)
        .objects()
        .server()
        .addEntrySpot(Entry, 'Player')
        .addActorFactory('Player', PlayerFactory, (f) => f.disableRelocation())
        .addSpotFactory('Table', Table, (f) => f.disableRelocation());
      class TestModule {}
      Module({
        imports: [nestjs.ZLinkModule.forRoot(builder.build())],
        providers: [JoinHandler, LeaveHandler]
      })(TestModule);
      const app = await NestFactory.createApplicationContext(TestModule, {
        logger: false,
        abortOnError: false
      });
      try {
        const actors = app.get(nestjs.ZLINK_ACTOR_MANAGER);
        const spots = app.get(nestjs.ZLINK_SPOT_MANAGER);
        const client = app.get(nestjs.ZLINK_ACTOR_CLIENT);
        const query = app.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY);
        const table = await spots.getOrCreate('table', 'Table').inMesh('play').submit();
        await actors.create('player', 'Player').inMesh('play').submit();
        const repository = new ZLinkLocationStoreRepository(provider);
        const key = encodeAuthorityKey('actor', 'player');
        const before = await repository.readAuthority(key);
        const entry = decodeActorAuthorityIdentity(before.payload, before.objectGeneration);
        if (failure !== 'none') {
          failCommit = async () => {
            if (failure === 'internal') throw new Error('factory/staging fault');
            const spotKey = encodeAuthorityKey('user_spot', String(table.spot.spotId));
            const current = await repository.readAuthority(spotKey);
            const result = await repository.compareExchangeAuthority(
              spotKey,
              current.storeVersion,
              failure === 'missing'
                ? { kind: 'delete' }
                : {
                    kind: 'put',
                    generationTransition: 'reincarnate',
                    payload: current.payload
                  }
            );
            assert.equal(result.kind, failure === 'missing' ? 'deleted' : 'stored');
          };
          const completion = new Promise((resolve) => {
            completed = resolve;
          });
          await client.sendToActor('player', new Join(String(table.spot.spotId))).submit();
          const terminal = await completion;
          assert.equal(terminal.status, 'failed');
          assert.equal(
            terminal.kind,
            framework.ZLinkFrameworkErrorKind[
              failure === 'missing'
                ? 'NotFound'
                : failure === 'generation'
                  ? 'Unavailable'
                  : 'InternalFailure'
            ]
          );
          assert.equal(completions.length, 1);
          const current = await repository.readAuthority(key);
          const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
          assert.equal(identity.spotKind, entry.spotKind);
          assert.equal(String(identity.spotId), String(entry.spotId));
          return;
        }
        for (const [spotId, generation, kind] of [
          [table.spot.spotId, table.spot.objectGeneration, framework.ZLinkSpotKind.User],
          [entry.spotId, entry.spotGeneration, framework.ZLinkSpotKind.Entry]
        ]) {
          const completion = new Promise((resolve) => {
            completed = resolve;
          });
          await client
            .sendToActor(
              'player',
              new Join(kind === framework.ZLinkSpotKind.User ? String(spotId) : undefined)
            )
            .submit();
          assert.equal((await completion).status, 'accepted');
          const location = await query.findActorLocation('player');
          assert.equal(location.objectGeneration, before.objectGeneration);
          const membership = await actors.findSpot('player');
          if (kind === framework.ZLinkSpotKind.User) {
            assert.equal(String(membership.spotId), String(spotId));
            assert.equal(
              (await query.findSpotLocation(membership.spotId)).objectGeneration,
              generation
            );
          } else {
            assert.equal(membership, undefined);
          }
          const current = await repository.readAuthority(key);
          const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
          assert.equal(String(identity.spotId), String(spotId));
          assert.equal(identity.spotGeneration, generation);
          assert.equal(identity.spotKind, kind);
        }
        assert.equal(completions.length, 2);
      } finally {
        await app.close();
      }
    }
  );

function authorityFixture() {
  const actor = { actorId: 'player', objectGeneration: 3n, nodeRid: 'node', meshName: 'play' };
  const owner = { ownerId: 'owner', leaseGeneration: 2n };
  const identity = {
    actor,
    actorType: 'Player',
    meshName: 'play',
    owner,
    ownerNodeGeneration: 7n,
    spotId: 'entry',
    spotGeneration: 7n,
    spotKind: framework.ZLinkSpotKind.Entry
  };
  const snapshot = {
    kind: 'snapshot',
    objectGeneration: 3n,
    authorityOwnerGeneration: 5n,
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    storeVersion: { value: 'v1' },
    storeNow: new Date(0),
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'play', rid: 'node' },
      descriptorLifecycleGeneration: 7n,
      capacity: { actors: 1, spots: 0 }
    },
    payload: encodeActorAuthorityIdentity(identity)
  };
  return { actor, owner, identity, snapshot };
}

for (const variant of [
  'same-node',
  'cross-node',
  'relocated Entry',
  'relocated Table with a cached source route',
  'safe status',
  'Spot generation',
  'target shutdown',
  'Session relocation',
  'Session shutdown'
]) {
  test(
    `${variant} public Join and PlannedMaintenance preserve canonical Table inventory`,
    { timeout: RELOCATION_TEST_TIMEOUT_MS },
    async (t) => {
      const hostClock = fixedRidHostClock(t);
      const provider = createEmptyInMemoryLocationStoreForTesting();
      const restored = [];
      const cachedSourceRoute = variant === 'relocated Table with a cached source route';
      let acceptTableJoin = !cachedSourceRoute;
      let complete;
      class Move {
        constructor(spotId) {
          this.spotId = spotId;
        }
      }
      class Player {
        constructor(context) {
          this.context = context;
        }
        async onJoinCompleted(value) {
          complete(value);
        }
      }
      class PlayerFactory {
        async create(context) {
          return new Player(context);
        }
      }
      class PlayerState {
        async capture() {
          return new Uint8Array();
        }
        async restore(actor) {
          restored.push(`Player:${actor.context.actorId}`);
        }
      }
      class Entry {
        constructor(context) {
          this.context = context;
        }
        configure() {}
      }
      class Table {
        constructor(context) {
          this.context = context;
        }
        configure() {}
        async onActorJoin() {
          return { accepted: acceptTableJoin };
        }
        async onJoinedActor() {}
        async onLeaveActor() {}
      }
      class TableState {
        async capture() {
          return new Uint8Array();
        }
        async restore(spot) {
          restored.push(`Table:${spot.context.spotId}`);
        }
      }
      class MoveHandler {
        async handle(_entry, actor, _context, request) {
          actor.context.joinSpot(request.spotId).defer();
        }
      }
      nestjs.zlinkEntrySpotActorSendHandler({
        entrySpot: () => Entry,
        actor: () => Player,
        packetName: 'Move'
      })(MoveHandler);
      const apps = [];
      let client;
      let sessionActor;
      class SessionFactory {
        async create(context) {
          return {
            context,
            async onDispatch(dispatch) {
              if (dispatch.packetName === 'Bind') await context.actors.bindOrGet(sessionActor);
              await context.client
                .reply({ nodeRid: String(context.actors.find('player')?.ref.nodeRid) })
                .submit();
            }
          };
        }
      }
      const localTable = variant !== 'cross-node' && variant !== 'relocated Entry';
      async function start(node) {
        const builder = nestjs
          .zlinkFramework()
          .addLocationStore(provider);
        if (process.env.ZLINK_JOIN_TEST_FLOW_FILE)
          builder.configureDispatch().messageFlow('normal');
        const locations = builder
          .configureLocations()
          .pollingIntervalMs(OBSERVATION_INTERVAL_MS)
          .routeCacheMaxAgeMs(cachedSourceRoute ? 15_000 : 0)
          .ownerLeaseFencingMarginMs(1_100);
        if (variant === 'safe status') locations.messageFollowDurationMs(SOURCE_FOLLOW_DURATION_MS);
        const mesh = builder.addRouteMesh('play').listen('tcp://127.0.0.1:0').routingId(node);
        if (node === 'session') mesh.objects().client();
        else
          mesh
            .objects()
            .server()
            .addEntrySpot(Entry, 'Player')
            .addActorFactory('Player', PlayerFactory, (f) => f.preserveStateWith(PlayerState))
            .addSpotFactory('Table', Table, (f) => f.preserveStateWith(TableState));
        class TestModule {}
        if (variant.startsWith('Session') && node === 'session') {
          builder
            .addStreamNode('sessions')
            .enableActorDispatch()
            .bind('ws://127.0.0.1:*')
            .registerSession(SessionFactory);
        }
        Module({
          imports: [nestjs.ZLinkModule.forRoot(builder.build())],
          providers: node === 'session' ? [SessionFactory] : [MoveHandler, PlayerState, TableState]
        })(TestModule);
        const createApp = () =>
          NestFactory.createApplicationContext(TestModule, {
            logger: false,
            abortOnError: false
          });
        const app =
          variant.startsWith('Session') && node === 'session'
            ? await createBrowserSafeStreamApp(createApp, 'sessions')
            : await createApp();
        apps.push(app);
        await finishFixedRidHostStartup(
          app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
          hostClock,
          framework.ZLinkFrameworkRuntimeState.Preparing
        );
        return app;
      }
      try {
        const source = await start('source');
        const actors = source.get(nestjs.ZLINK_ACTOR_MANAGER);
        const query = source.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY);
        if (!cachedSourceRoute) await actors.create('player', 'Player').inMesh('play').submit();
        let table;
        if (localTable)
          table = await source
            .get(nestjs.ZLINK_SPOT_MANAGER)
            .getOrCreate('table', 'Table')
            .inMesh('play')
            .submit();
        const target = await start('target');
        source.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME_OPTIONS).mesh('play').placementWeight = 0;
        const deadline = Date.now() + PUBLIC_OPERATION_TIMEOUT_MS;
        while (
          (await query.listMeshNodeDescriptors('play')).items.find(
            (d) => String(d.rid) === 'source'
          )?.placementWeight !== 0 ||
          source.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME).snapshot('play').readyPeerCount < 1 ||
          target.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME).snapshot('play').readyPeerCount < 1
        ) {
          assert.ok(Date.now() < deadline, 'placement publication and public peer readiness');
          await new Promise((resolve) => setTimeout(resolve, OBSERVATION_INTERVAL_MS));
        }
        if (cachedSourceRoute) {
          const targetActors = target.get(nestjs.ZLINK_ACTOR_MANAGER);
          const targetClient = target.get(nestjs.ZLINK_ACTOR_CLIENT);
          await targetActors.create('probe', 'Player').inMesh('play').submit();
          const warmingJoin = new Promise((resolve) => {
            complete = resolve;
          });
          await targetClient.sendToActor('probe', new Move('table')).submit();
          assert.equal((await warmingJoin).status, 'rejected');
          acceptTableJoin = true;
          const terminal = await source.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).relocate({
            mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
            deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS
          });
          assert.equal(terminal.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
          assert.ok(restored.includes('Table:table'));
          await targetActors.create('player', 'Player').inMesh('play').submit();
          const relocatedJoin = new Promise((resolve) => {
            complete = resolve;
          });
          await targetClient.sendToActor('player', new Move('table')).submit();
          const result = await relocatedJoin;
          assert.equal(
            result.status,
            'accepted',
            `Join on target returned ${result.status} (kind ${result.kind})`
          );
          assert.equal(String((await targetActors.find('player')).nodeRid), 'target');
          assert.equal(String((await targetActors.findSpot('player')).spotId), 'table');
          return;
        }
        let owner = source;
        if (variant === 'relocated Entry') {
          const terminal = await source.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).relocate({
            mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
            deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS
          });
          assert.equal(terminal.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
          assert.ok(restored.includes('Player:player'));
          assert.equal(
            String(
              (await target.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY).findActorLocation('player'))
                .nodeRid
            ),
            'target'
          );
          owner = target;
        }
        if (table === undefined)
          table = await target
            .get(nestjs.ZLINK_SPOT_MANAGER)
            .getOrCreate('table', 'Table')
            .inMesh('play')
            .submit();
        if (variant.startsWith('Session')) {
          const gateway = await start('session');
          const sessionDeadline = Date.now() + PUBLIC_OPERATION_TIMEOUT_MS;
          while (gateway.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME).snapshot('play').readyPeerCount < 2) {
            assert.ok(Date.now() < sessionDeadline, 'Session owner peer readiness');
            await new Promise((resolve) => setTimeout(resolve, OBSERVATION_INTERVAL_MS));
          }
          sessionActor = await actors.find('player');
          client = connector.zlinkStreamConnectorFactory.create({
            endpoint: gateway
              .get(nestjs.ZLINK_FRAMEWORK_RUNTIME)
              .getListenerStatus('stream', 'sessions').endpoint,
            dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
          });
          await client.connect();
          assert.deepEqual(await client.request({}).packetName('Bind').submit(), {
            nodeRid: 'source'
          });
        }
        const completion = new Promise((resolve) => {
          complete = resolve;
        });
        await owner
          .get(nestjs.ZLINK_ACTOR_CLIENT)
          .sendToActor('player', new Move('table'))
          .submit();
        assert.equal((await completion).status, 'accepted');
        const repository = new ZLinkLocationStoreRepository(provider);
        const current = await repository.readAuthority(encodeAuthorityKey('actor', 'player'));
        const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
        assert.equal(identity.spotId, 'table');
        assert.equal(identity.spotGeneration, table.spot.objectGeneration);
        assert.equal(String(identity.actor.nodeRid), localTable ? 'source' : 'target');
        if (variant === 'Spot generation') {
          assert.equal(
            (await actors.findSpot('player')).objectGeneration,
            table.spot.objectGeneration
          );
        }
        if (localTable) {
          const runtime = source.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
          if (variant === 'Session shutdown') {
            assert.deepEqual(await runtime.shutdown({ deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS }), {
              outcome: framework.ZLinkFrameworkTerminationOutcome.Stopped,
              reason: framework.ZLinkFrameworkTerminationReason.None
            });
            return;
          }
          const observation = new AbortController();
          const statuses = [];
          let onStatus;
          async function waitForStatus(predicate) {
            const published = statuses.findLast(predicate);
            if (published !== undefined) return published;
            return new Promise((resolve, reject) => {
              const timeout = setTimeout(() => {
                onStatus = undefined;
                reject(new Error('Host status observation deadline exceeded'));
              }, PUBLIC_OPERATION_TIMEOUT_MS);
              onStatus = (status) => {
                if (!predicate(status)) return;
                clearTimeout(timeout);
                onStatus = undefined;
                resolve(status);
              };
            });
          }
          const observer =
            variant === 'safe status'
              ? (async () => {
                  for await (const event of runtime.observe(observation.signal)) {
                    statuses.push(event.status);
                    onStatus?.(event.status);
                  }
                })()
              : Promise.resolve();
          try {
            const terminal = await source.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).relocate({
              mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
              deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS
            });
            assert.equal(terminal.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
            assert.ok(restored.includes('Table:table'));
            assert.ok(restored.includes('Player:player'));
            if (variant === 'Session relocation') {
              const routeDeadline = Date.now() + PUBLIC_OPERATION_TIMEOUT_MS;
              while (
                (await client.request({}).packetName('Status').submit()).nodeRid !== 'target'
              ) {
                assert.ok(Date.now() < routeDeadline, 'Session route observes the relocated Actor');
                await new Promise((resolve) => setTimeout(resolve, OBSERVATION_INTERVAL_MS));
              }
              assert.deepEqual(
                await target
                  .get(nestjs.ZLINK_FRAMEWORK_RUNTIME)
                  .shutdown({ deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS }),
                {
                  outcome: framework.ZLinkFrameworkTerminationOutcome.Stopped,
                  reason: framework.ZLinkFrameworkTerminationReason.None
                }
              );
            }
            if (variant === 'target shutdown') {
              assert.deepEqual(
                await target.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).shutdown({
                  deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS
                }),
                {
                  outcome: framework.ZLinkFrameworkTerminationOutcome.Stopped,
                  reason: framework.ZLinkFrameworkTerminationReason.None
                }
              );
            }
            if (variant === 'safe status') {
              await waitForStatus(
                (status) =>
                  status.state === framework.ZLinkFrameworkRuntimeState.Relocated &&
                  status.safeToShutdown
              );
              // A query can publish changed capacity before the observer receives it.
              // Reset through the public API to exercise that publication deterministically.
              runtime.resetCapacityMetrics();
              const current = runtime.status;
              assert.equal(current.safeToShutdown, true, 'source quiescence is queryable');
              const published = await waitForStatus(
                (status) => status.sequence >= current.sequence
              );
              assert.equal(published.sequence, current.sequence);
              assert.equal(published, current);
              assert.ok(
                statuses.some(
                  (status) => !status.safeToShutdown && status.sequence < published.sequence
                )
              );
            }
          } finally {
            observation.abort();
            await observer;
          }
        }
        if (variant === 'cross-node') {
          const destination = await start('restore');
          const peerDeadline = Date.now() + PUBLIC_OPERATION_TIMEOUT_MS;
          while (target.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME).snapshot('play').readyPeerCount < 2) {
            assert.ok(Date.now() < peerDeadline, 'relocation destination peer readiness');
            await new Promise((resolve) => setTimeout(resolve, OBSERVATION_INTERVAL_MS));
          }
          const restoreStart = restored.length;
          const terminal = await target.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).relocate({
            mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
            deadlineMs: PUBLIC_OPERATION_TIMEOUT_MS
          });
          assert.equal(terminal.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
          assert.ok(restored.slice(restoreStart).includes('Table:table'));
          assert.ok(restored.slice(restoreStart).includes('Player:player'));
          assert.equal(
            String(
              (
                await destination
                  .get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY)
                  .findActorLocation('player')
              ).nodeRid
            ),
            'restore'
          );
        }
      } finally {
        await client?.close();
        for (const app of apps.reverse()) await app.close();
      }
    }
  );
}

test('same-Spot Join without a target flow reads current authority once', async () => {
  const { ZLinkLocalNativeActorJoin } = require('../../packages/framework/dist/runtime/actors/actor-local-native-join');
  const f = authorityFixture();
  let reads = 0;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      async readAuthority() {
        reads++;
        return f.snapshot;
      }
    })
  });
  const join = new ZLinkLocalNativeActorJoin({ actorJoinRelocation: runtime });
  const result = join.joinSpot(
    { status: () => ({ routingId: 'node' }), actorLookup: () => ({ spotId: 'entry' }) },
    { context: { actorId: 'player', meshName: 'play' } },
    {},
    { actorId: 'player', generation: 3n, nodeRid: 'node' },
    'entry',
    { targetNodeRid: 'node', spotId: 'entry', targetSpotGeneration: 7n },
    {}
  );
  assert.equal((await result).accepted, true);
  assert.equal(reads, 1);
});

for (const orphaned of [false, true]) {
  test(`same-node Join reads Actor authority once (orphaned=${orphaned})`, async () => {
    const f = authorityFixture();
    let reads = 0;
    let writes = 0;
    const store = {
      async readAuthority() {
        reads++;
        return f.snapshot;
      },
      async compareExchangeAuthority(_key, _expected, mutation) {
        writes++;
        return { ...f.snapshot, ...mutation, kind: 'stored' };
      }
    };
    if (orphaned) {
      f.snapshot.relocation = {
        relocationId: '11111111111111111111111111111111',
        phase: 'committed'
      };
    }
    const runtime = new ZLinkHostServiceRelocationRuntime({ locationStore: () => store });
    if (orphaned) {
      await assert.rejects(runtime.awaitPreviousActorRelocation(f.actor.actorId), {
        kind: framework.ZLinkFrameworkErrorKind.Unavailable
      });
      assert.equal(reads, 2);
      assert.equal(writes, 0);
    } else {
      await runtime.awaitPreviousActorRelocation(f.actor.actorId);
      assert.equal(reads, 1);
    }
    const claims = new ZLinkActorLocationClaims({ currentOwnerToken: f.owner }, {}, 'play', store);
    const commit = claims.commitMembership(
      'Player',
      f.actor,
      5n,
      'table',
      11n,
      framework.ZLinkSpotKind.User,
      7n
    );
    if (orphaned) {
      await assert.rejects(commit, { kind: framework.ZLinkFrameworkErrorKind.Unavailable });
      assert.equal(reads, 3);
      assert.equal(writes, 0);
      return;
    }
    await commit;
    assert.equal(reads, 2);
    assert.equal(writes, 1);
  });
}

test('same-node Join waits before accepting the current Spot publication', async () => {
  const { ZLinkLocalNativeActorJoin } = require('../../packages/framework/dist/runtime/actors/actor-local-native-join');
  const actorId = 'player';
  const relocationId = '11111111111111111111111111111111';
  let current = {
    ...authorityFixture().snapshot,
    relocation: { relocationId, phase: 'committed' }
  };
  let finish;
  const terminal = new Promise((resolve, reject) => {
    finish = { resolve, reject };
  });
  let spotId = 'table';
  let membershipEpoch = 4n;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      async readAuthority() {
        return current;
      }
    })
  });
  const targetStageKey = `${BigInt(`0x${relocationId.slice(0, 16)}`)}:${BigInt(`0x${relocationId.slice(16)}`)}:1`;
  runtime.targetStages.set(targetStageKey, {
    committedRows: [],
    terminal,
    staging: { hidden: new Map([[encodeAuthorityKey('actor', actorId).value, {}]]) }
  });
  const actorState = {
    actorType: 'Player',
    meshName: 'play',
    spotId: 'entry',
    locationGeneration: 5n,
    nativeActorRef: undefined,
    setNativeActorRef(value) { this.nativeActorRef = value; },
    setJoinedSpot(value, _spot, epoch) { this.spotId = value; this.membershipEpoch = epoch; },
    setRemoteActorPacketTarget() {}
  };
  const actor = { context: { actorId, meshName: 'play' } };
  const node = {
    status: () => ({ routingId: 'node', lifecycleGeneration: 7n }),
    actorLookup: () => ({ spotId, membershipEpoch }),
    entrySpot: () => ({ status: () => ({ lifecycleGeneration: 7n }) }),
    restoreActorAuthority(_id, _type, generation, _ownerGeneration, _spot, _spotGeneration, epoch) {
      actorState.membershipEpoch = epoch;
      return { actorId, generation, nodeRid: 'node' };
    }
  };
  let commitMembership = 0;
  const join = new ZLinkLocalNativeActorJoin({
    actorJoinRelocation: runtime,
    locationLifecycle: {
      async commitActorMembership() { commitMembership++; }
    },
    async localSpotJoin(_spot, _actor, _request, commit) {
      await commit();
      return { accepted: true };
    }
  });
  let settled = false;
  const joining = join.joinSpot(
    node,
    actor,
    actorState,
    { actorId, generation: 3n, nodeRid: 'node' },
    'table',
    {
      targetNodeRid: 'node',
      spotId: 'table',
      spotKind: framework.ZLinkSpotKind.User,
      targetSpotGeneration: 8n
    },
    {}
  ).finally(() => { settled = true; });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, false, 'same-Spot Join must wait for prior publication');
  finish.reject(new Error('prior target publication failed'));
  await assert.rejects(joining, /prior target publication failed/);
  assert.equal(commitMembership, 0);

  // A fresh actual Join reads the membership epoch only after the next prior
  // target publication has completed.
  const nextRelocationId = '22222222222222222222222222222222';
  current = { ...current, relocation: { relocationId: nextRelocationId, phase: 'committed' } };
  let finishNext;
  const nextTerminal = new Promise((resolve) => { finishNext = resolve; });
  const nextStageKey = `${BigInt(`0x${nextRelocationId.slice(0, 16)}`)}:${BigInt(`0x${nextRelocationId.slice(16)}`)}:1`;
  runtime.targetStages.set(nextStageKey, {
    committedRows: [],
    terminal: nextTerminal,
    staging: { hidden: new Map([[encodeAuthorityKey('actor', actorId).value, {}]]) }
  });
  spotId = 'entry';
  membershipEpoch = 4n;
  let nextSettled = false;
  const acceptedPromise = join.joinSpot(
    node,
    actor,
    actorState,
    { actorId, generation: 3n, nodeRid: 'node' },
    'table',
    {
      targetNodeRid: 'node',
      spotId: 'table',
      spotKind: framework.ZLinkSpotKind.User,
      targetSpotGeneration: 8n
    },
    {}
  ).finally(() => { nextSettled = true; });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(nextSettled, false);
  current = { ...current, relocation: undefined, storeVersion: { value: 'v3' } };
  membershipEpoch = 9n;
  finishNext();
  const accepted = await acceptedPromise;
  assert.equal(accepted.accepted, true);
  assert.equal(actorState.membershipEpoch, 10n);
  assert.equal(commitMembership, 1);
});

for (const mismatch of [
  'missing',
  'object',
  'authorityOwner',
  'owner',
  'lease',
  'node',
  'nodeGeneration',
  'identity'
]) {
  test(`local membership rejects ${mismatch} authority before Store CAS`, async () => {
    const f = authorityFixture();
    let snapshot = f.snapshot;
    if (mismatch === 'missing') snapshot = { kind: 'missing' };
    if (mismatch === 'object') snapshot.objectGeneration++;
    if (mismatch === 'authorityOwner') snapshot.authorityOwnerGeneration++;
    if (mismatch === 'owner') snapshot.ownerId = 'other';
    if (mismatch === 'lease') snapshot.ownerLeaseGeneration++;
    if (mismatch === 'node') snapshot.allocation.descriptor.rid = 'other';
    if (mismatch === 'nodeGeneration') snapshot.allocation.descriptorLifecycleGeneration++;
    if (mismatch === 'identity')
      snapshot.payload = encodeActorAuthorityIdentity({ ...f.identity, ownerNodeGeneration: 8n });
    let writes = 0;
    const claims = new ZLinkActorLocationClaims({ currentOwnerToken: f.owner }, {}, 'play', {
      async readAuthority() {
        return snapshot;
      },
      async compareExchangeAuthority() {
        writes++;
        throw new Error('unexpected CAS');
      }
    });
    await assert.rejects(
      () =>
        claims.commitMembership(
          'Player',
          f.actor,
          5n,
          'table',
          11n,
          framework.ZLinkSpotKind.User,
          7n
        ),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind ===
          (mismatch === 'object'
            ? framework.ZLinkFrameworkErrorKind.InvalidOperation
            : framework.ZLinkFrameworkErrorKind.Unavailable) &&
        /authority (fence|identity) does not match/.test(error.message)
    );
    assert.equal(writes, 0);
  });
}

test('untracked local membership uses one exact CAS and reports Store conflict', async () => {
  const f = authorityFixture();
  const writes = [];
  const claims = new ZLinkActorLocationClaims({ currentOwnerToken: f.owner }, {}, 'play', {
    async readAuthority(key) {
      assert.deepEqual(key, encodeAuthorityKey('actor', 'player'));
      return f.snapshot;
    },
    async compareExchangeAuthority(key, version, mutation) {
      writes.push({ key, version, mutation });
      return { kind: 'conflict', current: f.snapshot };
    }
  });
  await assert.rejects(
    () =>
      claims.commitMembership(
        'Player',
        f.actor,
        5n,
        'table',
        11n,
        framework.ZLinkSpotKind.User,
        7n
      ),
    /commit.*conflict/
  );
  assert.equal(writes.length, 1);
  assert.equal(writes[0].version, f.snapshot.storeVersion);
  const candidate = decodeActorAuthorityIdentity(writes[0].mutation.payload, 3n);
  assert.equal(candidate.spotId, 'table');
  assert.equal(candidate.spotGeneration, 11n);
  assert.deepEqual(candidate.actor, f.actor);
  assert.deepEqual(candidate.owner, f.owner);
});

for (const membership of [
  'current',
  'other Entry membership',
  'stale Spot incarnation',
  'stale root incarnation'
]) {
  test(`canonical relocation inventory validates ${membership}`, async () => {
    const f = authorityFixture();
    const primary = {
      ...f.snapshot,
      objectGeneration: 11n,
      authorityOwnerGeneration: 13n,
      allocation: {
        ...f.snapshot.allocation,
        objectKind: 'user_spot',
        stableType: 'Table',
        capacity: { actors: 0, spots: 1 }
      },
      payload: encodeServiceUserSpotAuthorityPayload({
        state: 'ready',
        stableType: 'Table',
        spotId: 'table',
        ownerId: f.owner.ownerId,
        ownerLeaseGeneration: f.owner.leaseGeneration,
        ownerMeshName: f.identity.meshName,
        ownerNodeRid: String(f.actor.nodeRid),
        ownerNodeGeneration: f.identity.ownerNodeGeneration
      })
    };
    if (membership !== 'other Entry membership') {
      f.snapshot.payload = encodeActorAuthorityIdentity({
        ...f.identity,
        spotId: 'table',
        spotKind: framework.ZLinkSpotKind.User,
        spotGeneration:
          membership === 'stale Spot incarnation'
            ? primary.objectGeneration - 1n
            : primary.objectGeneration
      });
    }
    const primaryKey = encodeAuthorityKey('user_spot', 'table').value;
    const actorKey = encodeAuthorityKey('actor', 'player').value;
    const aggregateId = '12345678-1234-4123-8123-123456789abc';
    const aggregateHex = aggregateId.replaceAll('-', '');
    const wireRelocation = {
      high: BigInt(`0x${aggregateHex.slice(0, 16)}`),
      low: BigInt(`0x${aggregateHex.slice(16)}`)
    };
    const relocation = {
      relocationId: aggregateId,
      phase: 'captured',
      sourceInventorySha256: '1'.repeat(64),
      coordinator: { expectedStoreVersion: primary.storeVersion.value }
    };
    const runtime = new ZLinkHostServiceRelocationRuntime({
      spotManager: () => ({}),
      locationStore: () => ({
        async readAuthority(key) {
          return key.value === primaryKey ? { ...primary, relocation } : f.snapshot;
        },
        async readAggregateInventory() {
          return [
            ...(membership === 'current' || membership === 'stale root incarnation'
              ? [
                  {
                    authorityKey: actorKey,
                    ownerTransition: 'newOwner',
                    expectedStoreVersion: f.snapshot.storeVersion.value
                  }
                ]
              : []),
            {
              authorityKey: primaryKey,
              ownerTransition: 'newOwner',
              expectedStoreVersion: primary.storeVersion.value
            }
          ];
        }
      })
    });
    const root = {
      participantId: 2n,
      rootSpotId: 'table',
      rootObjectKind: 'user_spot',
      rootSpotGeneration:
        membership === 'stale root incarnation'
          ? primary.objectGeneration - 1n
          : primary.objectGeneration,
      rootOwnerGeneration: primary.authorityOwnerGeneration
    };
    const resolve = () =>
      runtime.resolveTargetParticipantInventory(
        'play',
        {
          relocation: wireRelocation,
          object: { kind: 'userSpot', spotId: 'table', objectGeneration: primary.objectGeneration }
        },
        { aggregateId, aggregateGeneration: 1n, participants: [{ participantId: 1n }, root] }
      );
    if (membership === 'current') {
      const { envelope: result } = await resolve();
      assert.equal(result.participants.length, 2);
      assert.equal(result.memberships.length, 1);
      assert.equal(result.memberships[0].spotObjectGeneration, primary.objectGeneration);
    } else {
      await assert.rejects(
        resolve,
        membership === 'stale root incarnation' ? /root object projection/ : /participant inventory/
      );
    }
  });
}

for (const backend of ['authority-memory', 'provider-memory']) {
  for (const failure of [
    'none',
    'missing',
    'generation',
    'expiredLease',
    'otherLeaseGeneration',
    'notReady',
    'prepared',
    'actorGeneration'
  ]) {
    test(`${backend} membership commit classifies ${failure} at Store and claim boundary`, async () => {
      const f = await membershipFailureFixture(backend);
      let generation = f.spot.objectGeneration;
      if (failure === 'missing') {
        const deleted = await f.store.compareExchangeAuthority(
          encodeAuthorityKey('user_spot', 'table'),
          f.spot.storeVersion,
          { kind: 'delete' }
        );
        assert.equal(deleted.kind, 'deleted');
      }
      if (failure === 'generation') generation++;
      if (failure === 'expiredLease') await f.expire();
      if (failure === 'otherLeaseGeneration') await f.replaceLease();
      if (failure === 'notReady') {
        assert.equal(
          (
            await f.store.compareExchangeAuthority(
              encodeAuthorityKey('user_spot', 'table'),
              f.spot.storeVersion,
              { kind: 'put', generationTransition: 'preserve', payload: f.closingSpotPayload }
            )
          ).kind,
          'stored'
        );
      }
      if (failure === 'prepared') await f.prepareSpot();
      assert.notEqual(f.actor.objectGeneration, f.spot.objectGeneration);
      const actorRef =
        failure === 'actorGeneration'
          ? { ...f.actor, objectGeneration: f.actor.objectGeneration + 1n }
          : f.actor;
      let result;
      let writes = 0;
      const claims = new ZLinkActorLocationClaims({ currentOwnerToken: f.owner }, {}, 'play', {
        readAuthority: (...args) => f.store.readAuthority(...args),
        async compareExchangeAuthority(...args) {
          writes++;
          result = await f.store.compareExchangeAuthority(...args);
          return result;
        }
      });
      const commit = () =>
        claims.commitMembership(
          'Player',
          actorRef,
          f.actorSnapshot.authorityOwnerGeneration,
          'table',
          generation,
          framework.ZLinkSpotKind.User,
          7n
        );
      if (failure === 'none') {
        await commit();
        assert.equal(result.kind, 'stored');
        const identity = decodeActorAuthorityIdentity(result.payload, result.objectGeneration);
        assert.equal(identity.spotKind, framework.ZLinkSpotKind.User);
        assert.equal(identity.spotGeneration, generation);
      } else {
        const expected =
          failure === 'missing'
            ? framework.ZLinkFrameworkErrorKind.NotFound
            : failure === 'actorGeneration'
              ? framework.ZLinkFrameworkErrorKind.InvalidOperation
              : framework.ZLinkFrameworkErrorKind.Unavailable;
        await assert.rejects(
          commit,
          (error) => error instanceof framework.ZLinkFrameworkException && error.kind === expected
        );
        if (failure !== 'actorGeneration') {
          assert.equal(result.kind, 'conflict');
          assert.equal(result.membershipFailure, expected);
        }
        const current = await f.store.readAuthority(encodeAuthorityKey('actor', 'player'));
        assert.equal(current.storeVersion.value, f.actorSnapshot.storeVersion.value);
        assert.deepEqual(current.payload, f.actorSnapshot.payload);
      }
      assert.equal(writes, failure === 'actorGeneration' ? 0 : 1);
    });
  }
}

for (const backend of ['authority-memory', 'provider-memory']) {
  for (const change of ['actorGeneration', 'actorVersion']) {
    test(`${backend} membership CAS classifies late ${change}`, async () => {
      const f = await membershipFailureFixture(backend);
      const key = encodeAuthorityKey('actor', 'player');
      const compareExchange = f.store.compareExchangeAuthority.bind(f.store);
      assert.notEqual(f.actor.objectGeneration, 0n);
      assert.notEqual(f.spot.objectGeneration, 0n);
      assert.notEqual(f.actor.objectGeneration, f.spot.objectGeneration);
      let writes = 0;
      let reads = 0;
      let result;
      let changed;
      let joined = 0;
      const claims = new ZLinkActorLocationClaims({ currentOwnerToken: f.owner }, {}, 'play', {
        async readAuthority(...args) {
          reads++;
          return f.store.readAuthority(...args);
        },
        async compareExchangeAuthority(...args) {
          writes++;
          assert.equal(writes, 1, 'membership must not retry after the Actor fence changes');
          changed = await compareExchange(key, f.actorSnapshot.storeVersion, {
            kind: 'put',
            generationTransition: change === 'actorGeneration' ? 'reincarnate' : 'preserve',
            payload: f.actorSnapshot.payload
          });
          assert.equal(changed.kind, 'stored');
          assert.notEqual(changed.storeVersion.value, f.actorSnapshot.storeVersion.value);
          assert.equal(
            changed.objectGeneration,
            f.actor.objectGeneration + (change === 'actorGeneration' ? 1n : 0n)
          );
          result = await compareExchange(...args);
          assert.equal(result.kind, 'conflict');
          assert.equal(result.membershipFailure, undefined);
          assert.equal(result.current.kind, 'snapshot');
          assert.equal(result.current.objectGeneration, changed.objectGeneration);
          assert.equal(result.current.storeVersion.value, changed.storeVersion.value);
          return result;
        }
      });
      const operation = claims
        .commitMembership(
          'Player',
          f.actor,
          f.actorSnapshot.authorityOwnerGeneration,
          'table',
          f.spot.objectGeneration,
          framework.ZLinkSpotKind.User,
          7n
        )
        .then(() => joined++);
      let failure;
      await assert.rejects(operation, (error) => {
        failure = error;
        return error instanceof framework.ZLinkFrameworkException;
      });
      assert.equal(reads, 1, 'Conflict.current supplies the terminal classification');
      assert.equal(writes, 1);
      assert.equal(joined, 0);
      const current = await f.store.readAuthority(key);
      assert.equal(current.storeVersion.value, changed.storeVersion.value);
      assert.deepEqual(current.payload, f.actorSnapshot.payload);
      const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
      assert.equal(identity.spotKind, framework.ZLinkSpotKind.Entry);
      assert.equal(identity.spotId, f.actor.nodeRid);
      assert.equal(identity.spotGeneration, 7n);
      assert.equal(
        failure.kind,
        change === 'actorGeneration'
          ? framework.ZLinkFrameworkErrorKind.InvalidOperation
          : framework.ZLinkFrameworkErrorKind.Unavailable
      );
    });
  }
}

async function membershipFailureFixture(backend) {
  const internal = require('../../packages/framework/dist/internal');
  const {
    ZLinkInMemoryAuthorityStore
  } = require('../../packages/framework/dist/runtime/locations/in-memory-authority-store');
  let now = Date.now();
  const live = new Map([
    ['actor-owner', 1n],
    ['spot-owner', 1n]
  ]);
  const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(now));
  const store =
    backend === 'authority-memory'
      ? new ZLinkInMemoryAuthorityStore(
          {
            isOwnerLive: (token) => live.get(token.ownerId) === token.leaseGeneration,
            isTargetLive: (_descriptor, _generation, token) =>
              live.get(token.ownerId) === token.leaseGeneration
          },
          () => new Date(now)
        )
      : new ZLinkLocationStoreRepository(provider, () => new Date(now), undefined, undefined, 0);
  const targets = {};
  for (const name of ['actor', 'spot']) {
    const ownerId = `${name}-owner`;
    const owner =
      backend === 'authority-memory'
        ? { ownerId, leaseGeneration: 1n }
        : (await store.claimOwnerLease(ownerId, name === 'spot' ? 1000 : 60000)).token;
    assert.ok(owner);
    const target = {
      meshName: 'play',
      nodeRid: `${name}-node`,
      nodeLifecycleGeneration: 7n,
      owner
    };
    targets[name] = target;
    if (backend === 'provider-memory') {
      const descriptor = {
        meshName: 'play',
        rid: target.nodeRid,
        lifecycleGeneration: 7n,
        descriptorRevision: 1n,
        endpoint: `tcp://${name}`,
        objectRole: internal.ZLinkObjectRole.Server,
        placementWeight: 1,
        populationCapacity: {
          actors: { active: 0, reserved: 0, limit: 10 },
          spots: { active: 0, reserved: 0, limit: 10 },
          spotTypes: []
        },
        activationConcurrency: { active: 0, limit: 10 },
        channelWeights: {},
        applicationVersion: 1n,
        spotTypes: [],
        objectCapabilities: [],
        state: internal.ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: 'test',
        ownerId,
        leaseGeneration: owner.leaseGeneration,
        updatedAt: new Date(now)
      };
      assert.equal(
        (await store.updateMeshNode(descriptor, internal.ZLinkLocationWriteIntent.NewClaim)).status,
        internal.ZLinkLocationWriteStatus.Stored
      );
    }
  }
  async function create(kind, id, target, payload) {
    const key = { kind, globalId: id };
    const requestToReserve = {
      key,
      intent: {
        stableType: kind === 'actor' ? 'Player' : 'Table',
        requestBytes: Buffer.alloc(1, 1)
      },
      target,
      creatingPayload:
        kind === 'actor'
          ? actorAuthorityPayload(id, target, 'creating', 'Player')
          : userSpotAuthorityPayload(id, target, 'creating', 'Table'),
      capacity: kind === 'actor' ? { actors: 1, spots: 0 } : { actors: 0, spots: 1 },
      actorRelocationPolicy: 'disabled'
    };
    // The membership tests distinguish generations across two identities. Reserve the
    // same Actor ID once before creation so the provider issues a second incarnation.
    if (backend === 'provider-memory' && kind === 'actor') {
      const abandoned = await store.reserve(requestToReserve);
      assert.equal(abandoned.kind, 'reserved');
      assert.equal(
        (
          await store.abort({
            key,
            target,
            reservationId: abandoned.reservationId,
            expectedStoreVersion: abandoned.creating.storeVersion.value
          })
        ).kind,
        'aborted'
      );
    }
    const reserved = await store.reserve(requestToReserve);
    assert.equal(reserved.kind, 'reserved');
    const readyPayload = payload(reserved.creating.objectGeneration);
    const request = {
      key,
      reservationId: reserved.reservationId,
      expectedStoreVersion: reserved.creating.storeVersion.value,
      target,
      readyPayload
    };
    const committed =
      kind === 'actor'
        ? await store.completeCreation({
            ...request,
            completion: {
              kind: 'created',
              readyPayload,
              terminal: {
                operation: {
                  sourceNodeRid: target.nodeRid,
                  sourceNodeGeneration: 7n,
                  operationId: { high: 1n, low: 1n }
                },
                terminalEnvelope: Buffer.from('created'),
                operationDeadline: new Date(now + 60000)
              }
            }
          })
        : await store.commit(request);
    assert.equal(committed.kind, kind === 'actor' ? 'created' : 'committed');
    return committed.ready;
  }
  const spot = await create('user_spot', 'table', targets.spot, () =>
    encodeServiceUserSpotAuthorityPayload({
      state: 'ready',
      stableType: 'Table',
      spotId: 'table',
      ownerId: targets.spot.owner.ownerId,
      ownerLeaseGeneration: targets.spot.owner.leaseGeneration,
      ownerMeshName: 'play',
      ownerNodeRid: targets.spot.nodeRid,
      ownerNodeGeneration: 7n
    })
  );
  let actor;
  const actorSnapshot = await create('actor', 'player', targets.actor, (generation) => {
    actor = {
      actorId: 'player',
      objectGeneration: generation,
      nodeRid: targets.actor.nodeRid,
      meshName: 'play'
    };
    return encodeActorAuthorityIdentity({
      actor,
      actorType: 'Player',
      meshName: 'play',
      owner: targets.actor.owner,
      ownerNodeGeneration: 7n,
      spotId: targets.actor.nodeRid,
      spotGeneration: 7n,
      spotKind: framework.ZLinkSpotKind.Entry
    });
  });
  return {
    store,
    provider,
    spot,
    closingSpotPayload: userSpotAuthorityPayload('table', targets.spot, 'closing', 'Table'),
    actor,
    actorSnapshot,
    async prepareSpot() {
      const prepared = await store.prepareAggregate({
        aggregateId: { value: '33333333-3333-4333-8333-333333333333' },
        aggregateGeneration: 1n,
        participants: [
          {
            authorityKey: encodeAuthorityKey('user_spot', 'table'),
            expectedStoreVersion: spot.storeVersion,
            ownerTransition: 'newOwner',
            authorityPayload: spot.payload,
            membershipMutation: Buffer.from('[]')
          }
        ],
        targetDescriptor: { meshName: 'play', rid: targets.actor.nodeRid },
        targetDescriptorLifecycleGeneration: 7n,
        targetOwner: targets.actor.owner,
        capacity: { actors: 0, spots: 1 }
      });
      assert.equal(prepared.kind, 'prepared');
    },
    owner: targets.actor.owner,
    async expire() {
      now += 1001;
      live.delete('spot-owner');
    },
    async replaceLease() {
      if (backend === 'authority-memory') live.set('spot-owner', 2n);
      else {
        assert.equal(await store.releaseOwnerLease(targets.spot.owner), 'released');
        const claimed = await store.claimOwnerLease('spot-owner', 1000);
        assert.equal(claimed.kind, 'claimed');
        assert.notEqual(claimed.token.leaseGeneration, targets.spot.owner.leaseGeneration);
      }
    }
  };
}

for (const fault of ['read', 'write', 'generationExhausted']) {
  test(`membership commit preserves internal ${fault} failure`, async () => {
    const f = authorityFixture();
    const internalError = new Error(`internal ${fault} fault`);
    const claims = new ZLinkActorLocationClaims({ currentOwnerToken: f.owner }, {}, 'play', {
      async readAuthority() {
        if (fault === 'read') throw internalError;
        return f.snapshot;
      },
      async compareExchangeAuthority() {
        if (fault === 'write') throw internalError;
        return { kind: 'generationExhausted' };
      }
    });
    await assert.rejects(
      () =>
        claims.commitMembership(
          'Player',
          f.actor,
          5n,
          'table',
          11n,
          framework.ZLinkSpotKind.User,
          7n
        ),
      (error) =>
        fault === 'generationExhausted'
          ? error instanceof framework.ZLinkFrameworkException &&
            error.kind === framework.ZLinkFrameworkErrorKind.InternalFailure
          : error === internalError
    );
  });
}

for (const change of [
  'revision',
  'spotMissing',
  'spotGeneration',
  'actorVersion',
  'deadline',
  'timerDeadline'
]) {
  test(`provider membership Conflict rebuilds only while qualified: ${change}`, async () => {
    const f = await membershipFailureFixture('provider-memory');
    const write = f.provider.write.bind(f.provider);
    let conflicts = 0;
    const controller = new AbortController();
    const timer = change === 'timerDeadline' ? setTimeout(() => controller.abort(), 20) : undefined;
    // Discover the actual conditioned keys rather than relying on the storage prefix.
    f.provider.write = async (request, signal) => {
      const actorMutation = request.mutations.find((m) =>
        m.key.value.endsWith('authority\0actor\0player')
      );
      if (actorMutation && (conflicts === 0 || change === 'timerDeadline')) {
        conflicts++;
        if (change === 'deadline') controller.abort();
        const condition = request.conditions.find((c) =>
          c.key.value.endsWith('authority\0spot\0table')
        );
        assert.ok(condition);
        if (change === 'revision' || change === 'spotMissing' || change === 'spotGeneration') {
          if (change === 'spotMissing') {
            await write({ conditions: [], mutations: [{ kind: 'delete', key: condition.key }] });
          } else if (change === 'spotGeneration') {
            const changed = await f.store.compareExchangeAuthority(
              encodeAuthorityKey('user_spot', 'table'),
              f.spot.storeVersion,
              { kind: 'put', generationTransition: 'reincarnate', payload: f.spot.payload }
            );
            assert.equal(changed.kind, 'stored');
          } else {
            const {
              decodeServiceReadySpotAuthority
            } = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
            const spotIdentity = decodeServiceReadySpotAuthority(f.spot.payload);
            const changed = await f.store.compareExchangeAuthority(
              encodeAuthorityKey('user_spot', 'table'),
              f.spot.storeVersion,
              {
                kind: 'put',
                generationTransition: 'preserve',
                payload: encodeServiceUserSpotAuthorityPayload({
                  ...spotIdentity,
                  state: 'ready',
                  ownerNodeGeneration: spotIdentity.ownerNodeGeneration + 1n
                })
              }
            );
            assert.equal(changed.kind, 'stored');
          }
        }
        if (change === 'actorVersion') {
          const read = await f.provider.read(actorMutation.key);
          await write({
            conditions: [],
            mutations: [{ kind: 'put', key: actorMutation.key, bytes: read.value.bytes }]
          });
        }
        return { kind: 'conflict', storeNow: new Date() };
      }
      return write(request, signal);
    };
    const claims = new ZLinkActorLocationClaims(
      { currentOwnerToken: f.owner },
      {},
      'play',
      f.store
    );
    try {
      const operation = () =>
        claims.commitMembership(
          'Player',
          f.actor,
          f.actorSnapshot.authorityOwnerGeneration,
          'table',
          f.spot.objectGeneration,
          framework.ZLinkSpotKind.User,
          7n,
          controller.signal
        );
      if (change === 'revision') {
        await operation();
        const current = await f.store.readAuthority(encodeAuthorityKey('actor', 'player'));
        assert.equal(
          decodeActorAuthorityIdentity(current.payload, current.objectGeneration).spotId,
          'table'
        );
      } else {
        await assert.rejects(operation, (error) =>
          change === 'deadline' || change === 'timerDeadline'
            ? error.name === 'AbortError'
            : error.kind ===
              (change === 'spotMissing'
                ? framework.ZLinkFrameworkErrorKind.NotFound
                : framework.ZLinkFrameworkErrorKind.Unavailable)
        );
        const current = await f.store.readAuthority(encodeAuthorityKey('actor', 'player'));
        assert.deepEqual(current.payload, f.actorSnapshot.payload);
      }
      assert.ok(conflicts >= 1);
    } finally {
      clearTimeout(timer);
    }
  });
}

for (const outcome of ['stored', 'same-version conflict', 'new-version conflict']) {
  const stored = outcome === 'stored';
  const changed = stored || outcome === 'new-version conflict';
  test(`membership authority observation updates the Actor route cache after ${outcome}`, async () => {
    const f = authorityFixture();
    const {
      ZLinkStoreLocationResolvers
    } = require('../../packages/framework/dist/runtime/locations/resolvers');
    const {
      inspectRuntime
    } = require('../../packages/framework/dist/runtime/internal-observation');
    let current = f.snapshot;
    const store = {
      async readAuthority(key) {
        assert.deepEqual(key, encodeAuthorityKey('actor', 'player'));
        return current;
      },
      async compareExchangeAuthority(_key, version, mutation) {
        assert.equal(version.value, 'v1');
        if (outcome === 'same-version conflict') return { kind: 'conflict', current };
        current = { ...current, payload: mutation.payload, storeVersion: { value: 'v2' } };
        return stored ? { ...current, kind: 'stored' } : { kind: 'conflict', current };
      }
    };
    const resolver = new ZLinkStoreLocationResolvers({
      stores: { authorityStore: store },
      leaseTracker: {
        async ownerTokenLeaseDeadlineMs() {
          return performance.now() + 60_000;
        }
      }
    });
    await resolver.resolveDirectActorRoute('player');
    const observed = [];
    const claims = new ZLinkActorLocationClaims(
      { currentOwnerToken: f.owner },
      {},
      'play',
      store,
      (actorId, version) => {
        observed.push(version);
        resolver.observeActorAuthorityVersion(actorId, version);
      }
    );
    const commit = () =>
      claims.commitMembership(
        'Player',
        f.actor,
        5n,
        'table',
        11n,
        framework.ZLinkSpotKind.User,
        7n
      );
    if (stored) await commit();
    else await assert.rejects(commit, /conflict/);
    assert.deepEqual(observed, ['v1', changed ? 'v2' : 'v1']);
    assert.deepEqual(resolver[inspectRuntime]().directActorRouteKeys, changed ? [] : ['player']);
    const route = (await resolver.resolveDirectActorRoute('player')).route;
    assert.equal(route.spotId, changed ? 'table' : undefined);
    if (stored) {
      claims.confirmAuthority('player', current);
      assert.deepEqual(
        resolver[inspectRuntime]().directActorRouteKeys,
        ['player'],
        'the same confirmed version stays cached'
      );
      for (const foreign of [
        { objectGeneration: current.objectGeneration - 1n },
        { authorityOwnerGeneration: current.authorityOwnerGeneration + 1n },
        { ownerId: 'another-owner' }
      ])
        claims.recordAuthorityWrite('player', { ...f.snapshot, ...foreign });
      assert.deepEqual(
        resolver[inspectRuntime]().directActorRouteKeys,
        ['player'],
        'an old confirmation cannot remove the current route'
      );
    }
  });
}
