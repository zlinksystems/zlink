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
  ServiceRelocationAuthorityError,
  ServiceRelocationAuthorityUnsettledAtStopError
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-coordinator');
const {
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  opaqueRecordPreimage
} = require('../../packages/framework/dist/runtime/locations/opaque-record-key');
const {
  ZLinkSpotTimerRegistry
} = require('../../packages/framework/dist/runtime/spots/spot-timer');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const deferred = require('./helpers/deferred.cjs');

const spotId = 'room';
const laterSpotId = 'later';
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
  const mesh = `restore-${randomUUID()}`;
  const key = encodeAuthorityKey(kind.objectKind, spotId);
  const provider = new ZLinkInMemoryProviderLocationStore();
  const relocationStore = new MemoryRelocationStore();
  const handled = { source: [], target: [] };
  const ticks = { source: 0, target: 0, later: 0 };
  const apps = [];
  const cutover = deferred();
  const lateCommit = deferred();
  const arrived = deferred();
  let moving;
  t.after(async () => {
    // A test that failed early leaves the relocation at one of these points.
    cutover.resolve([]);
    lateCommit.resolve({ kind: 'stale' });
    arrived.resolve();
    await Promise.allSettled([moving]);
    const failures = [];
    for (const app of apps.reverse()) await app.close().catch((error) => failures.push(error));
    assert.deepEqual(failures, []);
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
      .ownerLeaseFencingMarginMs(1_100)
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
      handle(spot) {
        ticks[String(spot.context.spotId) === spotId ? rid : 'later'] += 1;
      }
    }
    class AskHandler {
      handle(spot, { token }) {
        if (String(spot.context.spotId) === spotId) handled[rid].push(token);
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
  const ask = (host, token, id = spotId) => {
    const call = host.app
      .get(nest.ZLINK_SPOT_OUTBOUND)
      .requestToSpot(id, new Ask(token))
      .timeout(25_000);
    if (kind.objectKind === 'instance_spot') call.instanceSpot('room').inMesh(mesh);
    return call.submit();
  };

  const open = async (host, token, id) => {
    if (kind.objectKind === 'user_spot')
      await host.app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(id, 'room').inMesh(mesh).submit();
    return await ask(host, token, id);
  };

  const source = await start('source');
  assert.deepEqual(await open(source, 'first', spotId), { rid: 'source', token: 'first' });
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
    runtime,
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

  const ingress = source.node.stateful.ingress.bind(source.node.stateful);
  t.mock.method(source.node.stateful, 'ingress', async (record, ...rest) => {
    const result = await ingress(record, ...rest);
    if (String(record.sourceRoutingId) === 'caller') arrived.resolve();
    return result;
  });
  let held;
  let sealedTicks;
  let failure;
  const runCoordinator = runtime.runCoordinator.bind(runtime);
  t.mock.method(runtime, 'runCoordinator', async (...args) => {
    sealedTicks = ticks.source;
    held = ask(caller, 'held').then(
      (reply) => ({ reply }),
      (error) => ({ error })
    );
    await arrived.promise;
    try {
      return await runCoordinator(...args);
    } catch (error) {
      failure = error;
      throw error;
    }
  });
  const settle = runtime.settleSourceAuthority.bind(runtime);
  let settlements = 0;
  t.mock.method(
    runtime,
    'settleSourceAuthority',
    async (envelope, primary, fence, _restoreDeadlineAtMs, ...rest) => {
      settlements += 1;
      const first = settlements === 1;
      if (first) await cutover.promise;
      const decision = await settle(envelope, primary, fence, () => -Infinity, ...rest);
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
  const terminal = await held;
  if (kind.timer) {
    if (source.host.status.state !== framework.ZLinkFrameworkRuntimeState.Serving) {
      const requestSources = target.host.spotNodeRuntime.locationAutoConnect.requestSources;
      await until(
        async () => {
          const descriptors = await requestSources.refreshLiveDescriptors(mesh, t.signal);
          const sourceDescriptor = descriptors.find((item) => String(item.rid) === 'source');
          return (
            sourceDescriptor === undefined ||
            sourceDescriptor.state !== framework.ZLinkFrameworkRuntimeState.Serving
          );
        },
        t.signal,
        'target did not observe source leave Serving after relocation'
      );
    }
    // Every host runs in this process: when a timer that starts now has completed two periods, a
    // source timer of the same period that restarted before it has ticked too.
    await open(target, 'later', laterSpotId);
    const from = ticks.later;
    await until(() => ticks.later >= from + 2, t.signal, 'the later timer did not tick');
    if (terminal.reply?.rid === 'source')
      await until(() => ticks.source > sealedTicks, t.signal, 'the source timers did not resume');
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
  return { ...observed, failure };
}

const relocated = { outcome: 'Relocated', reason: 'None', owner: 'target' };
const kept = { outcome: 'Blocked', reason: 'RelocationFailed', owner: 'source' };

function assertOutcome(observed, expected) {
  const { outcome, reason, owner } = observed;
  assert.deepEqual({ outcome, reason, owner }, expected);
  assert.equal(observed.phase, undefined, 'the relocation progress must be cleared');
}

/** The target commits and finishes its relocation. */
async function commitRelocation(t, target) {
  await target.prepare();
  assert.equal((await target.commit()).kind, 'committed');
  await until(
    async () => (await target.store.readAuthority(target.key)).relocation === undefined,
    t.signal,
    'the target did not finish its relocation'
  );
}

/** The restoration and the next settlement cannot read the source row, which then ends. */
function endSourceRow(t, { store, provider, key }) {
  let failures = 0;
  const readAuthority = store.readAuthority.bind(store);
  t.mock.method(store, 'readAuthority', async (requested, ...rest) => {
    if (requested.value === key.value && failures < 2) {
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
}

for (const kind of kinds) {
  test(
    `${kind.name}: a relocation that committed is not restored on its source`,
    { timeout: 90_000 },
    async (t) => {
      const observed = await relocate(t, kind, (target) => commitRelocation(t, target));
      assert.deepEqual(observed.handled, { source: [], target: ['held'] });
      assert.deepEqual(observed.terminal, { reply: { rid: 'target', token: 'held' } });
      assert.equal(observed.sourceTicksAfterSeal, 0, 'the source timers must stay stopped');
      assertOutcome(observed, relocated);
    }
  );

  test(
    `${kind.name}: the source Preserve ends the relocation for a late target`,
    { timeout: 90_000 },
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
    { timeout: 90_000 },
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
    { timeout: 90_000 },
    async (t) => {
      const observed = await relocate(t, kind, (target) => {
        target.refuse();
        endSourceRow(t, target);
      });
      assert.deepEqual(observed.handled, { source: [], target: [] });
      // The row is gone, so an Instance request that its caller resubmitted would run on the target.
      assert.equal(observed.terminal, framework.ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(observed.sourceTicksAfterSeal, 0, 'the source timers must stay stopped');
      assertOutcome(observed, { ...kept, owner: 'missing' });
    }
  );
}

test(
  'the source rests before it settles an unconfirmed restoration again',
  { timeout: 90_000 },
  async (t) => {
    const rested = [];
    const observed = await relocate(t, kinds[0], (target) => {
      target.refuse();
      const { runtime, store, key } = target;
      const settle = runtime.settleSourceAuthority.bind(runtime);
      const readAuthority = store.readAuthority.bind(store);
      let restoring = true;
      let intervalPassed;
      t.mock.method(runtime, 'settleSourceAuthority', async (...args) => {
        rested.push(intervalPassed);
        const decision = await settle(...args);
        assert.equal(decision, 'source');
        restoring = rested.length < 3;
        return decision;
      });
      t.mock.method(store, 'readAuthority', async (requested, ...rest) => {
        if (!restoring || requested.value !== key.value) return readAuthority(requested, ...rest);
        restoring = false;
        intervalPassed = false;
        // Timers of one duration end in their order, so this one ends before the source's own rest.
        setTimeout(() => {
          intervalPassed = true;
        }, 10);
        throw new Error('Store read failed');
      });
    });
    assert.deepEqual(rested, [true, true, true]);
    assert.deepEqual(observed.handled, { source: ['held'], target: [] });
    assert.deepEqual(observed.terminal, { reply: { rid: 'source', token: 'held' } });
    assertOutcome(observed, kept);
  }
);

for (const call of ['read', 'write']) {
  test(`the stop deadline cancels the authority ${call} that precedes a restoration`, async () => {
    const key = encodeAuthorityKey('user_spot', spotId);
    const relocationId = randomUUID();
    const row = {
      kind: 'snapshot',
      storeVersion: { value: '1' },
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: 'source',
      ownerLeaseGeneration: 1n,
      allocation: {
        state: 'active',
        objectKind: 'user_spot',
        stableType: 'room',
        descriptor: { meshName: 'mesh', rid: 'source' },
        descriptorLifecycleGeneration: 1n
      },
      payload: Buffer.from('opaque'),
      relocation: { relocationId, phase: 'captured' }
    };
    const stopDeadline = new AbortController();
    const pending = (signal) =>
      new Promise((_, reject) => {
        if (signal === undefined) {
          reject(new TypeError(`The authority ${call} has no stop deadline.`));
          return;
        }
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
        stopDeadline.abort(new Error('stop deadline'));
      });
    const runtime = new ZLinkHostServiceRelocationRuntime({
      shutdownDeadline: () => stopDeadline.signal,
      locationStore: () => ({
        readAuthority: async (_key, signal) => (call === 'read' ? await pending(signal) : row),
        compareExchangeAuthority: async (_key, _version, _change, signal) => await pending(signal)
      })
    });
    let restored = false;
    await assert.rejects(
      runtime.releaseSourceAuthority(
        {
          aggregateId: relocationId,
          aggregateGeneration: 1n,
          participants: [{ key: key.value, objectKind: 'user_spot' }],
          memberships: []
        },
        row,
        async () => {
          restored = true;
        }
      ),
      ServiceRelocationAuthorityUnsettledAtStopError
    );
    assert.equal(restored, false);
  });
}

for (const committed of [true, false]) {
  test(
    `a source timer cleanup failure ends the held request of a ${committed ? 'committed' : 'lost'} Spot`,
    { timeout: 90_000 },
    async (t) => {
      const commitTimers = ZLinkSpotTimerRegistry.prototype.commitRelocation;
      const cleanupFailure = new Error('Timer cleanup failed');
      const observed = await relocate(t, kinds[0], async (target) => {
        t.mock.method(ZLinkSpotTimerRegistry.prototype, 'commitRelocation', async function () {
          await commitTimers.call(this);
          throw cleanupFailure;
        });
        if (committed) return await commitRelocation(t, target);
        target.refuse();
        endSourceRow(t, target);
      });
      assert.deepEqual(observed.handled, { source: [], target: committed ? ['held'] : [] });
      if (committed) {
        assert.deepEqual(observed.terminal, { reply: { rid: 'target', token: 'held' } });
        assert.equal(observed.failure.cause, cleanupFailure);
      } else {
        assert.equal(observed.terminal, framework.ZLinkFrameworkErrorKind.Unavailable);
        // The cleanup failure neither stops the remaining units nor replaces the relocation result.
        assert.ok(observed.failure instanceof ServiceRelocationAuthorityError);
      }
    }
  );
}
