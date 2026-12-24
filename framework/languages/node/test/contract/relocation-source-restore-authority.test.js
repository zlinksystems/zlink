'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  opaqueRecordPreimage
} = require('../../packages/framework/dist/runtime/locations/opaque-record-key');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const deferred = require('./helpers/deferred.cjs');
const { fixedRidHostClock } = require('../helpers/fixed-rid-host-clock');

const spotId = 'room';
const kinds = [
  { name: 'SpotWide', objectKind: 'user_spot', executionMode: 'spot_wide', timer: true },
  { name: 'PerActor', objectKind: 'user_spot', executionMode: 'per_actor', timer: false },
  { name: 'Instance Spot', objectKind: 'instance_spot', timer: true }
];

class Ask {
  constructor(token) {
    this.token = token;
  }
}

async function until(predicate, signal, description) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const found = await predicate();
    if (found) return found;
    await wait(5, undefined, { signal });
  }
  assert.fail(description);
}

/**
 * Two object hosts and one requester share a Location Store. The target prepares its aggregate only
 * after the cutover, so `afterPreserve` can order the target Store writes between the source
 * Preserve and the source restoration. One request waits in the source while its Spot is sealed.
 */
async function relocate(t, kind, afterPreserve, afterRelocation) {
  const hostClock = fixedRidHostClock(t);
  const mesh = `restore-${randomUUID()}`;
  const key = encodeAuthorityKey(kind.objectKind, spotId);
  const provider = new ZLinkInMemoryProviderLocationStore();
  const relocationStore = new MemoryRelocationStore();
  const handled = { source: [], target: [] };
  const ticks = { source: 0, target: 0 };
  const apps = [];
  let moving;
  t.after(async () => {
    try {
      await moving;
    } finally {
      for (const app of apps.reverse()) await app.close();
    }
  });

  async function start(rid) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(provider)
      .addRelocationStore(relocationStore);
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(200)
      .ownerLeaseTtlMs(15_000)
      .ownerLeaseFencingMarginMs(500)
      .ownerLeaseRenewTimeoutMs(500);
    const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(rid);
    route.channel(mesh).server();
    class App {}
    class Room {
      async configure() {
        if (kind.timer) await this.context.addTimer('tick', 20, Tick);
      }
      onCreate() {
        return { accepted: true };
      }
    }
    class Tick {
      handle() {
        ticks[rid] += 1;
      }
    }
    class AskHandler {
      handle(_spot, { token }) {
        handled[rid].push(token);
        return { rid, token };
      }
    }
    const providers = rid === 'caller' ? [] : [Room, Tick, AskHandler];
    for (const type of providers) Injectable()(type);
    if (rid === 'caller') route.objects().client();
    else {
      nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Ask' })(AskHandler);
      const server = route.objects().server();
      if (kind.objectKind === 'instance_spot')
        server.addInstanceSpotFactory('room', Room, (factory) => factory.recreateOnRelocation());
      else
        server.addSpotFactory('room', Room, (factory) =>
          factory.executionMode(kind.executionMode).recreateOnRelocation()
        );
    }
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    hostClock.passRidRelease(500);
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
    await until(
      async () =>
        (await query.listMeshNodeDescriptors(mesh)).items.some(
          (item) =>
            String(item.rid) === rid && item.state === framework.ZLinkFrameworkRuntimeState.Serving
        ),
      t.signal,
      `${rid} did not reach Serving`
    );
    return { app, host, node: host.spotNodeRuntime.meshNode(mesh) };
  }
  const ask = (host, token) => {
    const call = host.app
      .get(nest.ZLINK_SPOT_OUTBOUND)
      .requestToSpot(spotId, new Ask(token))
      .timeout(25_000);
    if (kind.objectKind === 'instance_spot') call.instanceSpot('room').inMesh(mesh);
    return call.submit();
  };

  const source = await start('source');
  if (kind.objectKind === 'user_spot')
    await source.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, 'room').inMesh(mesh).submit();
  assert.deepEqual(await ask(source, 'first'), { rid: 'source', token: 'first' });
  if (kind.timer) await until(() => ticks.source > 0, t.signal, 'the source timer did not tick');
  const target = await start('target');
  const caller = await start('caller');
  const hosts = { source, target, caller };
  await until(
    () =>
      Object.keys(hosts).every((from) =>
        Object.keys(hosts).every(
          (to) => from === to || hosts[from].node.stateful.raw.isPeerRouteReady(to)
        )
      ),
    t.signal,
    'the peer routes did not become ready'
  );
  handled.source.length = 0;

  const runtime = source.host.serviceRelocation;
  const store = runtime.options.locationStore();
  const targetStore = target.host.serviceRelocation.options.locationStore();

  const cutover = deferred();
  const lateCommit = deferred();
  const prepareAggregate = targetStore.prepareAggregate.bind(targetStore);
  const commitAggregate = targetStore.commitAggregate.bind(targetStore);
  const abortAggregate = targetStore.abortAggregate.bind(targetStore);
  let request;
  let prepared = false;
  t.mock.method(targetStore, 'prepareAggregate', async (value) => {
    request = value;
    return {
      kind: 'prepared',
      fence: { aggregateId: value.aggregateId, aggregateGeneration: value.aggregateGeneration }
    };
  });
  t.mock.method(targetStore, 'commitAggregate', async (...args) => {
    cutover.resolve(args);
    return await lateCommit.promise;
  });
  t.mock.method(targetStore, 'abortAggregate', (...args) =>
    prepared ? abortAggregate(...args) : Promise.resolve({ kind: 'alreadyAborted' })
  );
  const late = {
    key,
    provider,
    store,
    async prepare() {
      const { storeVersion } = await targetStore.readAuthority(key);
      const result = await prepareAggregate({
        ...request,
        participants: request.participants.map((participant) => ({
          ...participant,
          expectedStoreVersion: storeVersion
        }))
      });
      assert.equal(result.kind, 'prepared');
      prepared = true;
    },
    async commit() {
      const result = await commitAggregate(...(await cutover.promise));
      lateCommit.resolve(result);
      return result;
    },
    refuse() {
      lateCommit.resolve({ kind: 'stale' });
    }
  };

  const arrived = deferred();
  const ingress = source.node.stateful.ingress.bind(source.node.stateful);
  t.mock.method(source.node.stateful, 'ingress', async (record, ...rest) => {
    const result = await ingress(record, ...rest);
    if (String(record.sourceRoutingId) === 'caller') arrived.resolve();
    return result;
  });
  let held;
  let sealedTicks;
  const runCoordinator = runtime.runCoordinator.bind(runtime);
  t.mock.method(runtime, 'runCoordinator', async (...args) => {
    sealedTicks = ticks.source;
    held = ask(caller, 'held').then(
      (reply) => ({ reply }),
      (error) => ({ error })
    );
    await arrived.promise;
    return await runCoordinator(...args);
  });
  const settle = runtime.settleSourceAuthority.bind(runtime);
  let settlements = 0;
  t.mock.method(
    runtime,
    'settleSourceAuthority',
    async (envelope, primary, fence, _restoreDeadlineReached, ...rest) => {
      settlements += 1;
      const first = settlements === 1;
      if (first) await cutover.promise;
      const decision = await settle(envelope, primary, fence, () => true, ...rest);
      if (first) {
        assert.equal(decision, 'source', 'the source Preserve must be stored first');
        await afterPreserve(late);
      }
      return decision;
    }
  );

  moving = source.host.relocate({
    mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 20_000
  });
  const outcome = await moving;
  await afterRelocation?.(late);
  const timeout = new AbortController();
  const terminal = await Promise.race([
    held,
    wait(3_000, 'the held request has no result', { signal: timeout.signal })
  ]);
  timeout.abort();
  if (kind.timer) {
    // Two ticks of the host that kept the Spot bound the wait for a tick of the other host.
    const owner = terminal.reply?.rid;
    if (owner !== undefined) {
      const from = ticks[owner];
      await until(() => ticks[owner] >= from + 2, t.signal, `the ${owner} timer did not tick`);
    }
  }
  const authority = await targetStore.readAuthority(key);
  const observed = {
    outcome: framework.ZLinkFrameworkRelocationOutcome[outcome.outcome],
    reason: framework.ZLinkFrameworkRelocationReason[outcome.reason],
    owner:
      authority.kind === 'snapshot' ? String(authority.allocation.descriptor.rid) : authority.kind,
    phase: authority.relocation?.phase,
    terminal: terminal.error === undefined ? terminal : terminal.error.kind,
    handled,
    sourceTicksAfterSeal: ticks.source - sealedTicks
  };
  t.diagnostic(JSON.stringify(observed));
  return observed;
}

const relocated = { outcome: 'Relocated', reason: 'None', owner: 'target' };
const kept = { outcome: 'Blocked', reason: 'RelocationFailed', owner: 'source' };

function assertOutcome(observed, expected) {
  const { outcome, reason, owner } = observed;
  assert.deepEqual({ outcome, reason, owner }, expected);
  assert.equal(observed.phase, undefined, 'the relocation progress must be cleared');
}

for (const kind of kinds) {
  test(
    `${kind.name}: a relocation that committed is not restored on its source`,
    { timeout: 45_000 },
    async (t) => {
      const observed = await relocate(t, kind, async (target) => {
        await target.prepare();
        assert.equal((await target.commit()).kind, 'committed');
        await until(
          async () => (await target.store.readAuthority(target.key)).relocation === undefined,
          t.signal,
          'the target did not finish its relocation'
        );
      });
      assert.deepEqual(observed.handled, { source: [], target: ['held'] });
      assert.deepEqual(observed.terminal, { reply: { rid: 'target', token: 'held' } });
      assert.equal(observed.sourceTicksAfterSeal, 0, 'the source timers must stay stopped');
      assertOutcome(observed, relocated);
    }
  );

  test(
    `${kind.name}: the source Preserve ends the relocation for a late target`,
    { timeout: 45_000 },
    async (t) => {
      let seen;
      const observed = await relocate(t, kind, async (target) => {
        // The target continues only a relocation that is still Captured.
        seen = (await target.store.readAuthority(target.key)).relocation.phase;
        if (seen !== 'captured') return target.refuse();
        await target.prepare();
        await target.commit();
      });
      assert.equal(seen, 'aborted');
      assert.deepEqual(observed.handled, { source: ['held'], target: [] });
      assert.deepEqual(observed.terminal, { reply: { rid: 'source', token: 'held' } });
      if (kind.timer) assert.ok(observed.sourceTicksAfterSeal > 0, 'the source timers must resume');
      assertOutcome(observed, kept);
    }
  );

  test(
    `${kind.name}: the Store settles a target prepare that overlaps the source restoration`,
    { timeout: 45_000 },
    async (t) => {
      let committed;
      const observed = await relocate(
        t,
        kind,
        (target) => target.prepare(),
        async (target) => {
          committed = await target.commit();
        }
      );
      assert.equal(committed.kind, 'stale');
      assert.deepEqual(observed.handled, { source: ['held'], target: [] });
      assert.deepEqual(observed.terminal, { reply: { rid: 'source', token: 'held' } });
      assertOutcome(observed, kept);
    }
  );

  test(
    `${kind.name}: a source that cannot read its authority ends its held request`,
    { timeout: 45_000 },
    async (t) => {
      let failures = 0;
      const observed = await relocate(t, kind, async (target) => {
        target.refuse();
        const { store, provider, key } = target;
        const readAuthority = store.readAuthority.bind(store);
        t.mock.method(store, 'readAuthority', async (requested, ...rest) => {
          if (requested.value === key.value && failures < 2) {
            // The restoration and the next settlement cannot read the row, which then ends.
            failures += 1;
            if (failures === 2) {
              const row = { value: opaqueRecordPreimage('authority', 'spot', spotId) };
              const current = await provider.read(row);
              const removed = await provider.write({
                conditions: [{ kind: 'version', key: row, expected: current.value.version }],
                mutations: [{ kind: 'delete', key: row }]
              });
              assert.equal(removed.kind, 'applied');
            }
            throw new Error('Store read failed');
          }
          return readAuthority(requested, ...rest);
        });
      });
      assert.deepEqual(observed.handled, { source: [], target: [] });
      // The row is gone, so an Instance request that its caller resubmitted would run on the target.
      assert.equal(observed.terminal, framework.ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(observed.sourceTicksAfterSeal, 0, 'the source timers must stay stopped');
      assertOutcome(observed, { ...kept, owner: 'missing' });
    }
  );
}
