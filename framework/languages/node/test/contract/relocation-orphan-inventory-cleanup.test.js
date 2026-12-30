const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { setImmediate: nextTurn } = require('node:timers/promises');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const deferred = require('./helpers/deferred.cjs');
const { connectTestRedis, testRedisUrl } = require('./helpers/test-redis');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const {
  createFrameworkRegistration,
  ZLinkActorTransferRuntime,
  ZLinkFrameworkRuntimeHost,
  ZLinkHostServiceRelocationRuntime,
  ZLinkRouteMeshRuntimeCoordinator,
  ZLinkStreamBindingRuntime,
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationStoreRepository,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} = require('../../packages/framework/dist/internal');
const {
  ZLinkInMemoryLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-location-store');
const {
  AUTHORITY_PREIMAGE_PREFIX
} = require('../../packages/framework/dist/runtime/locations/authority-isolation');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkSpotActivation
} = require('../../packages/framework/dist/runtime/spots/spot-activation-state');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const {
  aggregateDescriptor,
  aggregateRequest,
  createReadyUserSpot,
  userSpotCapacity
} = require('./helpers/location-aggregate-fixture');

const {
  serviceSessionRelocationIdentityKey
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  messageFlowDelivery
} = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
const {
  createReadyActor,
  registerAggregateActorNode
} = require('./helpers/location-aggregate-actor-fixture');

const inventoryPrefix = 'zlink:v11:aggregate-inventory:';
const spotId = 'room-abort';
const key = encodeAuthorityKey('user_spot', spotId);

async function registerNode(store, nodeRid) {
  const lease = await store.claimOwnerLease(nodeRid, 60_000);
  assert.equal(lease.kind, 'claimed');
  const target = {
    meshName: 'mesh',
    nodeRid,
    nodeLifecycleGeneration: 1n,
    owner: lease.token
  };
  const registration = await store.updateMeshNode(
    aggregateDescriptor(target, 2),
    ZLinkLocationWriteIntent.NewClaim
  );
  assert.equal(registration.status, ZLinkLocationWriteStatus.Stored);
  return target;
}

async function inventoryKeys(provider) {
  const page = await provider.scan({ prefix: inventoryPrefix, limit: 64 });
  assert.equal(page.kind, 'page');
  assert.equal(page.value.nextCursor, undefined);
  return page.value.items.map(({ key }) => key.value);
}

function fixture(t, backend, beforeDelete = async () => {}) {
  const deletes = [];
  const provider = backend === 'InMemory' ? undefined : new ZLinkInMemoryProviderLocationStore();
  const store =
    provider === undefined
      ? new ZLinkInMemoryLocationStore()
      : new ZLinkLocationStoreRepository(provider);
  const writeTarget = provider ?? ZLinkInMemoryProviderLocationStore.prototype;
  const write = writeTarget.write;
  let inventoryProvider = provider;
  // The in-memory Store creates its own provider. Observe the receiver of its public inventory writes.
  t.mock.method(writeTarget, 'write', async function (batch, signal) {
    const inventory = batch.mutations.filter(({ key }) => key.value.startsWith(inventoryPrefix));
    if (inventory.length !== 0) {
      inventoryProvider ??= this;
      const keys = inventory.filter(({ kind }) => kind === 'delete').map(({ key }) => key.value);
      if (keys.length !== 0) {
        deletes.push(...keys);
        await beforeDelete();
      }
    }
    return write.call(this, batch, signal);
  });
  return {
    store,
    deletes,
    inventoryProvider: () => inventoryProvider
  };
}

function assertDeleteOrder(deleted, sealed) {
  assert.deepEqual([...deleted].sort(), [...sealed].sort());
  assert.equal(deleted.at(-1).endsWith(':root'), true);
}

for (const backend of ['InMemory', 'provider repository']) {
  for (const scenario of [
    'orphan',
    'delete failure',
    'blocked clear',
    'already aborted',
    'coordinator abort',
    'clear failure',
    'preparing progress failure'
  ]) {
    test(`${backend}: source resumes after abort with ${scenario}`, async (t) => {
      const clearGate = deferred();
      const clearEntered = deferred();
      const deleteGate = deferred();
      const deleteEntered = deferred();
      const deletionFailure = new Error('inventory delete unavailable');
      const clearFailure = new Error('progress CAS unavailable');
      const preparingFailure = new Error('preparing progress CAS unavailable');
      const captureFailure = new Error('abort after sealing inventory');
      const { store, deletes, inventoryProvider } = fixture(t, backend, async () => {
        if (scenario === 'delete failure') {
          deleteEntered.resolve();
          await deleteGate.promise;
          throw deletionFailure;
        }
      });
      const hostCase = ['blocked clear', 'already aborted', 'coordinator abort'].includes(scenario);
      const actorType = 'player';
      const source = hostCase
        ? (
            await registerAggregateActorNode(
              store,
              { meshName: 'mesh', nodeRid: 'source', nodeLifecycleGeneration: 1n },
              'source',
              actorType
            )
          ).allocation
        : await registerNode(store, 'source');
      await createReadyUserSpot(store, spotId, source);
      const actorId = 'bound-player';
      const actorAuthority = hostCase
        ? await createReadyActor(store, actorId, actorType, source)
        : undefined;
      const events = [];
      const sessionRoutes = new ZLinkStreamBindingRuntime().routes;
      const binding = {
        routerChannelId: 'mesh',
        targetNodeRid: 'session-owner',
        sessionNodeRid: 'session-owner',
        sessionOwnerNodeGeneration: 1n,
        sessionOwnerId: 'session-owner',
        sessionOwnerLeaseGeneration: 1n,
        sessionRid: 'client',
        bindingGeneration: 1n
      };
      const actor = { context: { actorId, meshName: source.meshName } };
      const actorState =
        actorAuthority === undefined
          ? undefined
          : {
              actor,
              actorId,
              actorType,
              meshName: source.meshName,
              locationGeneration: actorAuthority.authorityOwnerGeneration,
              nativeActorRef: {
                actorId,
                generation: actorAuthority.objectGeneration,
                nodeRid: source.nodeRid
              },
              boundSession: binding,
              remoteBoundSessionTarget: binding,
              beginMove() {},
              endMove() {
                events.push('actor restored');
              }
            };
      if (actorState !== undefined) {
        await sessionRoutes.bind(
          { routingId: binding.sessionRid, bindLocal() {}, unbindLocal() {} },
          {
            actorId,
            ref: { ...actorState.nativeActorRef, bindingGeneration: binding.bindingGeneration }
          },
          'binding'
        );
      }
      const meshStatus = () => ({ routingId: source.nodeRid, lifecycleGeneration: 1n });
      const transfer = new ZLinkActorTransferRuntime({
        authorityStore: () => store,
        currentOwner: () => source.owner,
        requireMeshNode: () => ({ status: meshStatus }),
        spotManager: () => undefined,
        actorHandoff: {
          begin() {},
          sealConnectionBoundIngress() {},
          snapshot: () => [],
          cancel() {}
        },
        sessionRelocationWire: () => ({
          async requestSessionRelocationSeal(_mesh, _node, message) {
            await sessionRoutes.seal(actorId, serviceSessionRelocationIdentityKey(message), {
              objectGeneration: message.actor.actor.generation,
              bindingGeneration: message.session.bindingGeneration
            });
            return { sealResult: 'sealed' };
          },
          async sendSessionRelocationRoute(_mesh, _node, message) {
            assert.equal(message.route.action, 'abort');
            assert.equal(
              await sessionRoutes.abortSeal(actorId, serviceSessionRelocationIdentityKey(message)),
              true
            );
            events.push('session abort');
          }
        })
      });
      const serial = new ZLinkSpotSerialTurnExecutor(true);
      const activation = new ZLinkSpotActivation({
        meshName: source.meshName,
        spotId,
        domain: {
          kind: 'user',
          executionMode: framework.ZLinkUserSpotExecutionMode.SpotWide
        },
        spotType: class {},
        spot: {},
        serial,
        timers: {
          captureRelocation: () => [],
          abortRelocation: () => events.push('timers resumed')
        },
        actorHandlers: {},
        handlers: {}
      });

      const diagnostics = [];
      const phases = [];
      const compareExchange = store.compareExchangeAuthority.bind(store);
      t.mock.method(store, 'compareExchangeAuthority', async (key, expected, mutation, signal) => {
        if (
          scenario === 'preparing progress failure' &&
          mutation.relocation?.phase === 'preparing'
        ) {
          sealed = await inventoryKeys(inventoryProvider());
          throw preparingFailure;
        }
        if (mutation.relocation === null) {
          events.push('clear started');
          if (scenario === 'clear failure') throw clearFailure;
          if (hostCase) {
            phases.push('clear started');
            clearEntered.resolve();
            await clearGate.promise;
          }
        }
        const result = await compareExchange(key, expected, mutation, signal);
        assert.equal(result.kind, 'stored');
        phases.push(mutation.relocation?.phase ?? 'cleared');
        return result;
      });
      const runtime = new ZLinkHostServiceRelocationRuntime({
        registration: {
          spotNodes: new Map([
            [
              source.meshName,
              {
                spotFactoryRegistrations: { lobby: { relocation: { kind: 'recreate' } } },
                actorFactoryRegistrations: { [actorType]: { relocation: { kind: 'recreate' } } }
              }
            ]
          ])
        },
        spotManager: () => ({
          isSpotClosing: () => false,
          pendingSpotCloseDecision: () => undefined
        }),
        meshNode: () => ({
          status: meshStatus,
          freezeSpotRelocationIngress: async () => [],
          sealSpotMessageFollowIngress: () => ({}),
          abortSpotMessageFollowIngress: () => true,
          commitSpotMessageFollowIngress: () => true
        }),
        actorTransfer: transfer,
        locationStore: () => store
      });
      runtime.waitForRelocationBudgetHeadroom = async () => {};
      const telemetry = messageFlowDelivery();
      const submit = telemetry.submit.bind(telemetry);
      t.mock.method(telemetry, 'submit', (lease, record) => {
        if (record.marker === '[zlink.runtime.relocation.inventory_cleanup_failed]') {
          diagnostics.push(record);
        }
        return submit(lease, record);
      });

      let sealed;
      let held;
      let sourceWorkRan = false;
      runtime.captureApplication = async (_policy, object) => {
        if (object === actor) return Buffer.alloc(0);
        if (actorState !== undefined) assert.equal(await sessionRoutes.isSealed(actorId), true);
        const provider = inventoryProvider();
        sealed = await inventoryKeys(provider);
        assert.equal(sealed.length, hostCase ? 6 : 4);
        const current = await store.readAuthority(key);
        assert.equal(current.relocation.phase, 'preparing');
        const aggregateKey = { value: `zlink:v11:aggregate:${current.relocation.relocationId}:1` };
        assert.equal((await provider.read(aggregateKey)).kind, 'missing');
        if (scenario === 'already aborted') {
          await store.compareExchangeAuthority(key, current.storeVersion, {
            kind: 'put',
            generationTransition: 'preserve',
            payload: current.payload,
            relocation: { ...current.relocation, phase: 'aborted' }
          });
        }
        held = serial.post(() => {
          sourceWorkRan = true;
        });
        if (scenario !== 'coordinator abort') throw captureFailure;
        return Buffer.alloc(0);
      };
      t.mock.method(runtime, 'sendControl', async () => {
        throw captureFailure;
      });
      const relocate = () =>
        assert.rejects(
          runtime.relocateSpotAggregate(
            source.meshName,
            activation,
            'user_spot',
            actorState === undefined ? [] : [actorState],
            {
              rid: 'destination',
              lifecycleGeneration: 1n,
              ownerId: 'destination',
              leaseGeneration: 1n,
              applicationVersion: 1n
            }
          ),
          (error) =>
            scenario === 'clear failure'
              ? error instanceof AggregateError &&
                error.message ===
                  'Relocation capture failed and source progress could not be cleared.' &&
                error.errors[0] === captureFailure &&
                error.errors[1] === clearFailure
              : error ===
                (scenario === 'preparing progress failure' ? preparingFailure : captureFailure)
        );
      let host;
      let unitRelocation;
      if (hostCase) {
        host = new ZLinkFrameworkRuntimeHost({ registration: createFrameworkRegistration() });
        await host.start();
        t.after(() => host.stop());
        t.mock.method(ZLinkRouteMeshRuntimeCoordinator.prototype, 'relocateHost', async () => {
          unitRelocation = relocate();
          await unitRelocation;
          throw captureFailure;
        });
      }
      let resultFinished = false;
      const relocating = (
        host === undefined
          ? relocate()
          : host
              .relocate({ mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance })
              .then((result) =>
                assert.equal(result.outcome, framework.ZLinkFrameworkRelocationOutcome.Blocked)
              )
      ).finally(() => {
        resultFinished = true;
      });
      const relocationDone = relocating.then(
        () => ({ kind: 'done' }),
        (error) => ({ kind: 'failed', error })
      );
      let beforeRelease;
      let newWork;
      let shutdown;
      let shutdownFinished = false;
      try {
        if (hostCase) {
          await Promise.race([clearEntered.promise, relocationDone]);
        } else if (scenario === 'delete failure') {
          await Promise.race([deleteEntered.promise, relocationDone]);
        }
        await nextTurn();
        let newWorkRan = false;
        newWork = serial.post(() => {
          newWorkRan = true;
        });
        await nextTurn();
        if (host !== undefined) {
          shutdown = host.shutdown().then((result) => {
            shutdownFinished = true;
            assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped);
          });
          await nextTurn();
        }
        const observed = await store.readAuthority(key);
        beforeRelease = {
          resultFinished,
          shutdownFinished,
          sessionSealed: await sessionRoutes.isSealed(actorId),
          events: [...events],
          sourceWorkRan,
          newWorkRan,
          sealed: activation.executionBarrier.isSealed,
          progress: observed.relocation?.phase,
          phases: [...phases],
          deletes: [...deletes]
        };
      } finally {
        clearGate.resolve();
        deleteGate.resolve();
        const outcome = await relocationDone;
        await shutdown;
        if (outcome.kind === 'failed') throw outcome.error;
        await unitRelocation;
        await held;
        await newWork;
      }

      if (scenario === 'preparing progress failure') {
        assert.equal((await store.readAuthority(key)).relocation, undefined);
        assert.deepEqual(await inventoryKeys(inventoryProvider()), []);
        assert.deepEqual(events, ['timers resumed']);
        return;
      }

      assert.equal(beforeRelease.sourceWorkRan, true, 'source released held work');
      assert.equal(beforeRelease.newWorkRan, true, 'source ran new work while Store was gated');
      assert.equal(beforeRelease.sealed, false);
      assert.equal(phases.filter((phase) => phase === 'aborted').length, 1);
      const provider = inventoryProvider();
      if (hostCase) {
        assert.deepEqual(
          { relocation: beforeRelease.resultFinished, shutdown: beforeRelease.shutdownFinished },
          { relocation: false, shutdown: false },
          'relocation result and host shutdown wait for progress CAS'
        );
        assert.equal(beforeRelease.sessionSealed, false);
        assert.deepEqual(beforeRelease.events, [
          'timers resumed',
          'actor restored',
          'session abort',
          'clear started'
        ]);
        assert.equal(beforeRelease.progress, 'aborted');
        assert.deepEqual(
          beforeRelease.phases,
          scenario === 'coordinator abort'
            ? ['preparing', 'captured', 'aborted', 'clear started']
            : ['preparing', 'aborted', 'clear started']
        );
        assert.deepEqual(beforeRelease.deletes, []);
      }
      if (scenario === 'clear failure') {
        assert.equal((await store.readAuthority(key)).relocation.phase, 'aborted');
        assert.deepEqual(deletes, []);
        assert.deepEqual(diagnostics, []);
        assert.deepEqual(await inventoryKeys(provider), sealed);
        assert.deepEqual(events, ['timers resumed', 'clear started']);
        return;
      }
      assert.equal((await store.readAuthority(key)).relocation, undefined);
      if (scenario === 'delete failure') {
        assert.equal(beforeRelease.progress, undefined);
        assert.equal(beforeRelease.deletes.length, 3);
        assert.equal(
          beforeRelease.resultFinished,
          false,
          'relocation waits for inventory deletion'
        );
        assert.equal(diagnostics.length, 1);
        assert.equal(diagnostics[0].level, 'warn');
        if (backend === 'InMemory') {
          assert.equal(diagnostics[0].error.errorMessage, deletionFailure.message);
        } else {
          assert.equal(
            diagnostics[0].error.errorMessage,
            'Location Store provider is unavailable.'
          );
          assert.equal(diagnostics[0].error.errorCauseMessage, deletionFailure.message);
        }
        assert.deepEqual(await inventoryKeys(provider), sealed);
      } else {
        assert.deepEqual(diagnostics, []);
        assertDeleteOrder(deletes, sealed);
        assert.deepEqual(await inventoryKeys(provider), []);
      }
    });
  }

  for (const state of ['committed', 'aborted']) {
    test(`${backend}: progress cleanup removes inventory after ${state}`, async (t) => {
      const { store, deletes, inventoryProvider } = fixture(t, backend);
      const source = await registerNode(store, 'source');
      const target = await registerNode(store, 'target');
      const spot = await createReadyUserSpot(store, spotId, source);
      const request = aggregateRequest(
        { value: '00000000-0000-4000-8000-000000005354' },
        1n,
        [spot],
        target
      );
      const digest = await store.storeAggregateInventory(request);
      const provider = inventoryProvider();
      const sealed = await inventoryKeys(provider);
      assert.equal(sealed.length, 4);
      const prepared = await store.prepareAggregate({ ...request, sealedInventoryDigest: digest });
      assert.equal(prepared.kind, 'prepared');
      const settle = state === 'committed' ? 'commitAggregate' : 'abortAggregate';
      assert.equal((await store[settle](prepared.fence)).kind, state);

      await store.deleteAggregateInventoryIfUnclaimed(prepared.fence);
      assertDeleteOrder(deletes, sealed);
      assert.deepEqual(await inventoryKeys(provider), []);
      assert.equal((await store[settle](prepared.fence)).kind, 'stale');
    });

    test(`${backend}: ${state} still settles when inventory deletion fails`, async (t) => {
      const deletionFailure = new Error('inventory delete rejected');
      const { store, inventoryProvider } = fixture(t, backend, async () => {
        throw deletionFailure;
      });
      const source = await registerNode(store, 'source');
      const target = await registerNode(store, 'target');
      const spot = await createReadyUserSpot(store, spotId, source);
      const request = aggregateRequest(
        { value: '00000000-0000-4000-8000-000000005355' },
        1n,
        [spot],
        target
      );
      const digest = await store.storeAggregateInventory(request);
      const provider = inventoryProvider();
      const sealed = await inventoryKeys(provider);
      const prepared = await store.prepareAggregate({ ...request, sealedInventoryDigest: digest });
      assert.equal(prepared.kind, 'prepared');

      const settle = state === 'committed' ? 'commitAggregate' : 'abortAggregate';
      assert.equal((await store[settle](prepared.fence)).kind, state);
      await assert.rejects(
        store.deleteAggregateInventoryIfUnclaimed(prepared.fence),
        (error) =>
          error.message ===
          (backend === 'InMemory'
            ? deletionFailure.message
            : 'Location Store provider is unavailable.')
      );
      assert.deepEqual(await inventoryKeys(provider), sealed);
      assert.equal((await store.readAggregateInventory(prepared.fence, digest)).length, 1);
      assert.equal(
        (await store[settle](prepared.fence)).kind,
        state === 'committed' ? 'alreadyCommitted' : 'alreadyAborted'
      );
    });
  }

  test(`${backend}: expired inventory scan restarts without duplicate deletes`, async (t) => {
    const { store, deletes, inventoryProvider } = fixture(t, backend);
    const source = await registerNode(store, 'source');
    const spot = await createReadyUserSpot(store, spotId, source);
    const request = aggregateRequest(
      { value: '00000000-0000-4000-8000-000000005354' },
      1n,
      [spot],
      source
    );
    await store.storeAggregateInventory(request);
    const provider = inventoryProvider();
    const sealed = await inventoryKeys(provider);
    assert.equal(sealed.length, 4);
    const scan = provider.scan.bind(provider);
    const cursors = [];
    let expirations = 0;
    t.mock.method(provider, 'scan', (page, signal) => {
      if (!page.prefix.startsWith(inventoryPrefix) || page.prefix === inventoryPrefix) {
        return scan(page, signal);
      }
      cursors.push(page.cursor);
      if (expirations === 0 || (expirations === 1 && page.cursor !== undefined)) {
        expirations += 1;
        return Promise.resolve({ kind: 'expired' });
      }
      return scan({ ...page, limit: 2 }, signal);
    });

    await store.deleteAggregateInventoryIfUnclaimed(request);
    assert.equal(expirations, 2);
    assert.deepEqual(
      cursors.map((cursor) => cursor === undefined),
      [true, true, false, true, false]
    );
    assertDeleteOrder(deletes, sealed);
    assert.deepEqual(await inventoryKeys(provider), []);
  });
}

test('Redis-backed repository deletes only the requested orphan inventory', async (t) => {
  const client = await connectTestRedis(t);
  if (client === undefined) return;
  const { ZLinkRedisLocationStore } = require('../../packages/framework-locations-redis/dist');
  const keyPrefix = `orphan-inventory:${randomUUID()}`;
  const provider = new ZLinkRedisLocationStore({ url: testRedisUrl, keyPrefix });
  const store = new ZLinkLocationStoreRepository(provider);
  try {
    const source = await registerNode(store, 'source');
    const target = await registerNode(store, 'target');
    const spot = await createReadyUserSpot(store, spotId, source);
    const request = aggregateRequest({ value: randomUUID() }, 1n, [spot], target);
    const digest = await store.storeAggregateInventory(request);
    const prepared = await store.prepareAggregate({ ...request, sealedInventoryDigest: digest });
    assert.equal(prepared.kind, 'prepared');
    assert.equal((await store.abortAggregate(prepared.fence)).kind, 'aborted');
    const retained = await inventoryKeys(provider);
    assert.equal(retained.length, 4);

    const orphan = { ...request, aggregateGeneration: 2n };
    await store.storeAggregateInventory(orphan);
    assert.equal((await inventoryKeys(provider)).length, 8);
    await store.deleteAggregateInventoryIfUnclaimed(prepared.fence);
    await store.deleteAggregateInventoryIfUnclaimed(orphan);
    assert.deepEqual(await inventoryKeys(provider), []);
  } finally {
    await provider.dispose();
    for await (const keys of client.scanIterator({ MATCH: `${keyPrefix}:*` })) {
      if (keys.length !== 0) await client.del(keys);
    }
    await client.quit();
  }
});

const authorityPrefix = AUTHORITY_PREIMAGE_PREFIX;
const aggregatePrefix = 'zlink:v11:aggregate:';
const puts = ({ mutations }, prefix) =>
  mutations.filter(({ kind, key }) => kind === 'put' && key.value.startsWith(prefix));
const json = (bytes) => JSON.parse(Buffer.from(bytes).toString());

async function rows(provider, prefix) {
  const page = await provider.scan({ prefix, limit: 1_000 });
  assert.equal(page.kind, 'page');
  assert.equal(page.value.nextCursor, undefined);
  return page.value.items;
}

/** Splits the authorities that still hold a marker by whether its aggregate record exists. */
async function markedAuthorities(provider) {
  const aggregates = new Set((await rows(provider, aggregatePrefix)).map(({ key }) => key.value));
  const marked = { recorded: [], dangling: [] };
  for (const { key: rowKey, value } of await rows(provider, authorityPrefix)) {
    const marker = json(value.bytes).aggregate;
    if (marker?.aggregateId === undefined) continue;
    const record = `${aggregatePrefix}${marker.aggregateId}:${marker.aggregateGeneration}`;
    marked[aggregates.has(record) ? 'recorded' : 'dangling'].push(rowKey.value.split('\0')[2]);
  }
  return marked;
}

/** Two hosts over one Store, with a User Spot and two member Actors on the source. */
async function twoHosts(t, beforeWrite, members = ['member-0', 'member-1']) {
  const clock = fixedRidHostClock(t);
  const meshName = 'mesh';
  const provider = new ZLinkInMemoryProviderLocationStore();
  const joins = [];
  const apps = [];
  let closeResult;
  class Count {}
  class Join {}
  class Leave {}
  class CloseRoom {}
  class Player {
    value = 0;
    constructor(context) {
      this.context = context;
    }
    async onJoinCompleted({ status }) {
      joins.shift().resolve(status);
    }
  }
  class PlayerFactory {
    create(context) {
      return new Player(context);
    }
  }
  class Entry {}
  class Room {
    async onActorJoin() {
      return { accepted: true };
    }
    async onJoinedActor() {}
    async onLeaveActor() {}
  }
  class RoomCount {
    handle(_spot, actor) {
      return { value: ++actor.value };
    }
  }
  class EntryCount extends RoomCount {}
  class EntryJoin {
    handle(_spot, { context }) {
      context.joinSpot('room').defer();
    }
  }
  class RoomLeave {
    async handle({ context }, actor) {
      await context.leaveActor(actor);
      return {};
    }
  }
  class CloseRoomHandler {
    handle(spot) {
      closeResult = spot.context.close();
      return { requested: true };
    }
  }
  const actor = () => Player;
  const spot = () => Room;
  const entrySpot = () => Entry;
  nest.zlinkSpotActorRequestHandler({ spot, actor, packetName: 'Count' })(RoomCount);
  nest.zlinkSpotActorRequestHandler({ spot, actor, packetName: 'Leave' })(RoomLeave);
  nest.zlinkSpotPacketHandler({ spot, packetName: 'CloseRoom' })(CloseRoomHandler);
  nest.zlinkEntrySpotActorRequestHandler({ entrySpot, actor, packetName: 'Count' })(EntryCount);
  nest.zlinkEntrySpotActorSendHandler({ entrySpot, actor, packetName: 'Join' })(EntryJoin);
  t.after(async () => {
    for (const app of apps.reverse()) await app.close();
  });

  async function start(rid) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore({
        read: provider.read.bind(provider),
        scan: provider.scan.bind(provider),
        write: async (request, signal) => {
          await beforeWrite(rid, request, signal);
          return provider.write(request, signal);
        }
      });
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseTtlMs(120_000)
      .ownerLeaseRenewIntervalMs(13_000)
      .ownerLeaseRenewTimeoutMs(1_000)
      .ownerLeaseFencingMarginMs(1_100);
    const route = builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').routingId(rid);
    route.channel(meshName).server();
    route
      .objects()
      .server()
      .addEntrySpot(Entry, 'Player')
      .addActorFactory('Player', PlayerFactory, (factory) => factory.recreateOnRelocation())
      .addSpotFactory('Room', Room, (factory) => factory.recreateOnRelocation());
    class App {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: [Room, RoomCount, EntryCount, RoomLeave, EntryJoin, CloseRoomHandler]
    })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    apps.push(app);
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    await finishFixedRidHostStartup(host, clock, framework.ZLinkFrameworkRuntimeState.Preparing);
    return { app, host };
  }

  const join = async ({ app }, id) => {
    const joined = deferred();
    joins.push(joined);
    await app.get(nest.ZLINK_ACTOR_CLIENT).sendToActor(id, new Join()).submit();
    assert.equal(await joined.promise, 'accepted');
  };
  const closeRoom = async ({ app }) => {
    await app.get(nest.ZLINK_SPOT_OUTBOUND).requestToSpot('room', new CloseRoom()).submit();
    return closeResult;
  };
  const source = await start('source');
  await source.app
    .get(nest.ZLINK_SPOT_MANAGER)
    .getOrCreate('room', 'Room')
    .inMesh(meshName)
    .submit();
  for (const id of members) {
    await source.app.get(nest.ZLINK_ACTOR_MANAGER).create(id, 'Player').inMesh(meshName).submit();
    await join(source, id);
  }
  const target = await start('target');
  for (const { app } of [source, target])
    for await (const { status } of app
      .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
      .observe(meshName, 64, t.signal))
      if (status.isReady && status.readyPeerCount >= 1) break;
  return {
    clock,
    provider,
    members,
    closeRoom,
    start,
    source,
    target,
    join,
    count: ({ app }, id) =>
      app.get(nest.ZLINK_ACTOR_CLIENT).requestToActor(id, new Count()).submit(),
    /** Moves a member to the Entry Spot of the same host. */
    leave: ({ app }, id) =>
      app.get(nest.ZLINK_ACTOR_CLIENT).requestToActor(id, new Leave()).submit()
  };
}

test('publication cleanup settles missing participants without a renewal', { timeout: 30_000 }, async (t) => {
  const { target } = await twoHosts(t, async () => {});
  const runtime = target.host.serviceRelocation;
  const owner = target.host.locationOwner.currentRuntime.currentOwnerToken;
  assert.ok(owner);
  const store = runtime.options.locationStore();
  assert.ok(store);
  const memberId = `missing-member-${randomUUID()}`;
  const roomId = `missing-room-${randomUUID()}`;
  const memberKey = `zla1:a:${Buffer.byteLength(memberId)}:${memberId}`;
  const roomKey = `zla1:s:${Buffer.byteLength(roomId)}:${roomId}`;
  const participants = [memberKey, roomKey];
  for (const participantKey of participants) {
    assert.equal(
      (await store.readAuthority({ value: participantKey })).kind,
      'missing'
    );
  }
  const stage = {
    offer: {
      prepare: {
        target: {
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration
        }
      }
    },
    staging: {
      primaryAuthorityKey: { value: roomKey },
      envelope: {
        aggregateId: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
        aggregateGeneration: 1n,
        participants: participants.map((key) => ({ key }))
      }
    },
    committedRows: new Map([[memberKey, {}]])
  };
  await runtime.clearTargetRelocationPublication(stage, {}, t.signal);
  assert.equal(stage.pendingCleanup.size, 0);
});

test('the first handler on a relocated empty User Spot can close it', { timeout: 30_000 }, async (t) => {
  const hosts = await twoHosts(t, async () => {}, []);
  const result = await hosts.source.host.relocate({
    mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 60_000
  });
  assert.equal(result.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(await hosts.closeRoom(hosts.target), true);
});

test('a committed Spot opens dispatch after marker failure and before recovery and accepts later membership changes', {
  timeout: 30_000
}, async (t) => {
  let blocked = true;
  let interruptions = 0;
  const entered = deferred();
  const resume = deferred();
  const failed = deferred();
  const slowWrite = deferred();
  const finishWrite = deferred();
  t.after(() => {
    resume.resolve();
    finishWrite.resolve();
  });
  const hosts = await twoHosts(t, async (rid, request, signal) => {
    if (!blocked || rid !== 'target') return;
    for (const mutation of puts(request, authorityPrefix)) {
      if (!mutation.key.value.endsWith('\0member-0')) continue;
      // The commit batch retains the marker. Only normalization removes its fence.
      const { aggregate } = json(mutation.bytes);
      if (aggregate?.relocation?.phase === 'committed' && aggregate.aggregateId === undefined) {
        interruptions++;
        if (interruptions === 2) {
          slowWrite.resolve(signal);
          await finishWrite.promise;
          return;
        }
        entered.resolve();
        await resume.promise;
        failed.resolve();
        throw new Error('Participant marker write unavailable');
      }
    }
  });
  const { source, target, provider, members } = hosts;
  const moving = source.host.relocate({
    mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 60_000
  });
  const relocation = target.host.serviceRelocation;
  const owner = target.host.locationOwner.currentRuntime;
  await entered.promise;
  resume.resolve();
  await failed.promise;
  assert.deepEqual(await hosts.count(target, members[1]), { value: 1 });
  assert.equal((await moving).outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
  assert.equal(interruptions, 1);
  assert.ok(relocation.pendingCleanup.size > 0);
  const [stage] = relocation.targetStages.values();
  let completed = false;
  const terminal = stage.terminal.then(() => {
    completed = true;
  });
  while (stage.pendingCleanup.size > 1) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.deepEqual(await markedAuthorities(provider), { recorded: [members[0]], dangling: [] });
  assert.equal(completed, false);
  const denied = await target.host.relocate({
    mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 60_000
  });
  assert.equal(denied.outcome, framework.ZLinkFrameworkRelocationOutcome.Blocked);
  assert.equal(denied.reason, framework.ZLinkFrameworkRelocationReason.OperationInProgress);
  const marked = await markedAuthorities(provider);
  assert.ok(marked.recorded.includes(members[0]));
  assert.equal(marked.recorded.includes('room'), false);
  await owner.renewOwnerLeaseOnce();
  const writeSignal = await slowWrite.promise;
  await owner.renewOwnerLeaseOnce();
  assert.equal(writeSignal.aborted, false);
  assert.equal(interruptions, 2);
  assert.equal(completed, false);
  blocked = false;
  finishWrite.resolve();
  await terminal;
  assert.equal(stage.pendingCleanup.size, 0);
  assert.equal(relocation.pendingCleanup.size, 0);
  assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
  const successor = await hosts.start('successor');
  for await (const { status } of successor.app
    .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
    .observe('mesh', 64, t.signal))
    if (status.isReady && status.readyPeerCount >= 1) break;
  const second = await target.host.relocate({
    mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
    deadlineMs: 60_000
  });
  assert.equal(second.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
  assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
  assert.deepEqual(await hosts.count(successor, members[0]), { value: 1 });
  const actors = successor.app.get(nest.ZLINK_ACTOR_MANAGER);
  for (const id of members) {
    const row = await new ZLinkLocationStoreRepository(provider).readAuthority(
      encodeAuthorityKey('actor', id)
    );
    assert.equal(row.relocation, undefined);
    await hosts.leave(successor, id);
    await hosts.join(successor, id);
    await hosts.leave(successor, id);
    const ref = await actors.find(id);
    assert.ok(ref);
    assert.equal(await actors.destroy(ref), true);
  }
});

for (const first of ['source', 'target']) {
  test(
    `aborted User Spot relocation keeps its members when the ${first} cleans up first`,
    { timeout: 30_000 },
    async (t) => {
      const committing = deferred();
      const releaseTarget = deferred();
      const aborted = deferred();
      const releaseSource = deferred();
      t.after(() => {
        releaseTarget.resolve();
        releaseSource.resolve();
      });
      let preserved = false;
      const hosts = await twoHosts(t, async (rid, request) => {
        const [aggregate] = puts(request, aggregatePrefix);
        const state = aggregate && json(aggregate.bytes).state;
        if (rid === 'target' && state === 'committed') {
          committing.resolve();
          await releaseTarget.promise;
        }
        if (rid !== 'source') return;
        if (state === 'aborted') {
          preserved = true;
        } else if (preserved && first === 'target' && puts(request, authorityPrefix).length !== 0) {
          // The source holds its own cleanup until the target has finished.
          aborted.resolve();
          await releaseSource.promise;
        }
      });
      const { provider, source, target, members } = hosts;
      const moving = source.host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 60_000
      });
      const ended = moving.then(({ outcome }) => assert.fail(`relocation ended: ${outcome}`));
      ended.catch(() => {});
      await Promise.race([committing.promise, ended]);
      const [{ terminal }] = target.host.serviceRelocation.targetStages.values();
      // The Restore deadline passes while the target is Prepared, so the source Preserve wins.
      hosts.clock.advance(30_000);
      const targetCleanup = async () => {
        releaseTarget.resolve();
        await terminal;
      };
      const sourceCleanup = async () => {
        releaseSource.resolve();
        assert.notEqual(
          (await moving).outcome,
          framework.ZLinkFrameworkRelocationOutcome.Relocated
        );
      };
      if (first === 'target') {
        await Promise.race([aborted.promise, ended]);
        await targetCleanup();
        await sourceCleanup();
      } else {
        await sourceCleanup();
        assert.deepEqual((await markedAuthorities(provider)).dangling, []);
        await targetCleanup();
      }

      assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
      assert.deepEqual(await rows(provider, aggregatePrefix), []);
      assert.deepEqual(await inventoryKeys(provider), []);
      const reader = new ZLinkLocationStoreRepository(provider);
      // Wait for Rule 4 stall confirmation on source after advancing the clock past the stall limit.
      await source.host.locationOwner.currentRuntime.renewOwnerLeaseOnce();
      for (let i = 0; i < 40 && !source.host.locationOwner.currentRuntime.ownerAdmissionOpen; i++) {
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
      for (const id of members) {
        const authority = await reader.readAuthority(encodeAuthorityKey('actor', id));
        assert.equal(authority.kind, 'snapshot');
        assert.equal(
          authority.ownerId,
          source.host.locationOwner.currentRuntime.currentOwnerToken.ownerId
        );
        assert.deepEqual(await hosts.count(source, id), { value: 1 });
        // The member still accepts authority writes.
        await hosts.leave(source, id);
        await hosts.join(source, id);
        assert.deepEqual(await hosts.count(source, id), { value: 2 });
      }
    }
  );
}

/** Two User Spots in one aggregate, up to the point where it can be prepared. */
async function plannedAggregate(ownerTransitions = ['newOwner', 'newOwner']) {
  const provider = new ZLinkInMemoryProviderLocationStore();
  const store = new ZLinkLocationStoreRepository(provider);
  const source = await registerNode(store, 'source');
  const target = await registerNode(store, 'target');
  const ids = ['room-00', 'room-01'];
  const spots = [];
  // A preserved participant already belongs to the target.
  for (const [index, id] of ids.entries()) {
    const owner = ownerTransitions[index] === 'preserve' ? target : source;
    spots.push(await createReadyUserSpot(store, id, owner));
  }
  const planned = aggregateRequest({ value: randomUUID() }, 1n, spots, target);
  const request = {
    ...planned,
    participants: planned.participants.map((participant, index) => ({
      ...participant,
      ownerTransition: ownerTransitions[index]
    })),
    capacity: userSpotCapacity(ownerTransitions.filter((value) => value === 'newOwner').length)
  };
  const sealedInventoryDigest = await store.storeAggregateInventory(request);
  return { provider, store, source, target, ids, request: { ...request, sealedInventoryDigest } };
}

/** An aborted or committed aggregate whose settling host stopped before it cleared a marker. */
async function settledAggregate(t, state) {
  const { provider, store, ids, request } = await plannedAggregate();
  const { fence } = await store.prepareAggregate(request);
  const write = provider.write.bind(provider);
  const settling = t.mock.method(provider, 'write', async (batch, signal) => {
    if (puts(batch, aggregatePrefix).length === 0) throw new Error('settling host stopped');
    return write(batch, signal);
  });
  await assert.rejects(store[state === 'aborted' ? 'abortAggregate' : 'commitAggregate'](fence));
  settling.mock.restore();
  assert.deepEqual(await markedAuthorities(provider), { recorded: ids, dangling: [] });
  return { provider, store, fence, ids };
}

const spotKey = (id) => encodeAuthorityKey('user_spot', id);

async function put(provider, rowKey, bytes) {
  const mutations = [{ kind: 'put', key: rowKey, bytes: Buffer.from(bytes) }];
  assert.equal((await provider.write({ conditions: [], mutations })).kind, 'applied');
}

async function authorityRow(provider, id) {
  return (await rows(provider, authorityPrefix)).find(({ key }) => key.value.endsWith(`\0${id}`));
}

/** Every value that an authority read returns, without the Store version and time. */
async function authorityValues(store, id) {
  const {
    storeVersion: _version,
    storeNow: _now,
    ...values
  } = await store.readAuthority(spotKey(id));
  return values;
}

for (const state of ['aborted', 'committed']) {
  for (const failure of ['the cleaner stops', 'a reply is lost']) {
    test(`${state} cleanup keeps the aggregate record of every marker when ${failure}`, async (t) => {
      let writes;
      // One run for each write of the cleanup, and a last run that no write interrupts.
      for (let failAt = 1; writes === undefined || writes >= failAt; failAt += 1) {
        const { provider, store, fence, ids } = await settledAggregate(t, state);
        const write = provider.write.bind(provider);

        writes = 0;
        const cleaning = t.mock.method(provider, 'write', async (batch, signal) => {
          writes += 1;
          const attempt = writes;
          if (failure === 'the cleaner stops' && attempt >= failAt)
            throw new Error('cleaner stopped');
          const result = await write(batch, signal);
          assert.deepEqual((await markedAuthorities(provider)).dangling, []);
          if (attempt === failAt) throw new Error('reply lost');
          return result;
        });
        const cleanup = store.deleteAggregateInventoryIfUnclaimed(fence);
        if (failAt === 1) await assert.rejects(cleanup);
        else await cleanup.catch(() => {});
        cleaning.mock.restore();

        const readable = async () => {
          for (const id of ids) {
            const authority = await store.readAuthority(encodeAuthorityKey('user_spot', id));
            assert.equal(authority.kind, 'snapshot', `write ${failAt}`);
            assert.equal(authority.ownerId, state === 'aborted' ? 'source' : 'target');
          }
        };
        assert.deepEqual((await markedAuthorities(provider)).dangling, [], `write ${failAt}`);
        await readable();
        await store.deleteAggregateInventoryIfUnclaimed(fence);
        await readable();
        assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
        assert.deepEqual(await rows(provider, aggregatePrefix), []);
        assert.deepEqual(await inventoryKeys(provider), []);
      }
    });
  }
}

for (const removal of ['inventory cleanup', 'commit retry']) {
  test(`committed ${removal} stores the values that a read returned before it`, async () => {
    const { provider, store, source, target, ids, request } = await plannedAggregate([
      'newOwner',
      'preserve'
    ]);
    const fence = (node) => ({
      nodeRid: Buffer.from(node.nodeRid).toString('hex'),
      nodeGeneration: node.nodeLifecycleGeneration,
      ownerId: node.owner.ownerId,
      ownerLeaseGeneration: node.owner.leaseGeneration
    });
    const prepared = await store.prepareAggregate({
      ...request,
      representativeAuthorityKey: spotKey(ids[0]),
      participants: request.participants.map((participant) => ({
        ...participant,
        relocation: {
          relocationId: request.aggregateId.value,
          phase: 'prepared',
          source: fence(source),
          target: { ...fence(target), attemptGeneration: 1n },
          coordinator: {
            ...fence(source),
            expectedStoreVersion: participant.expectedStoreVersion.value
          },
          sourceInventorySha256: request.sealedInventoryDigest,
          applicationVersion: 1n
        }
      }))
    });
    assert.equal(prepared.kind, 'prepared');
    // A runtime of another language can commit only the aggregate record.
    const [aggregate] = await rows(provider, aggregatePrefix);
    const record = { ...json(aggregate.value.bytes), state: 'committed' };
    await put(provider, aggregate.key, JSON.stringify(record));
    const before = {};
    for (const id of ids) {
      before[id] = await authorityValues(store, id);
      assert.equal(before[id].relocation.phase, 'committed');
      assert.equal(before[id].ownerId, target.owner.ownerId);
    }

    if (removal === 'inventory cleanup') {
      await store.deleteAggregateInventoryIfUnclaimed(prepared.fence);
      assert.deepEqual(await rows(provider, aggregatePrefix), []);
    } else {
      assert.equal((await store.commitAggregate(prepared.fence)).kind, 'alreadyCommitted');
    }
    assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
    for (const id of ids) {
      const after = await authorityValues(store, id);
      assert.deepEqual(after, before[id], id);
    }
  });
}

for (const state of ['aborted', 'committed']) {
  for (const inventory of ['complete', 'partial']) {
    for (const damage of ['payload', 'truncated', 'isolated', 'unrelated']) {
      const outcome = damage === 'unrelated' ? 'ignores an' : 'stops at a participant with an';
      const name = `${state} cleanup with ${inventory} inventory ${outcome} unreadable authority (${damage})`;
      test(name, async (t) => {
        const { provider, store, fence, ids } = await settledAggregate(t, state);
        const [damaged, readable] = ids;
        if (damage === 'unrelated')
          await createReadyUserSpot(store, 'other', await registerNode(store, 'other-node'));
        const id = damage === 'unrelated' ? 'other' : damaged;
        const row = await authorityRow(provider, id);
        const bytes = Buffer.from(row.value.bytes);
        const broken =
          damage === 'truncated'
            ? bytes.subarray(0, -1)
            : JSON.stringify({ ...json(bytes), payload: 'AAAA' });
        await put(provider, row.key, broken);
        if (damage === 'isolated') {
          await assert.rejects(store.readAuthority(spotKey(id)));
          // The isolation outlives a repair of the record.
          await put(provider, row.key, bytes);
        }
        if (inventory === 'partial') {
          const page = (await inventoryKeys(provider)).find((value) => value.includes(':page:'));
          await provider.write({
            conditions: [],
            mutations: [{ kind: 'delete', key: { value: page } }]
          });
        }
        const sealed = await inventoryKeys(provider);

        await store.deleteAggregateInventoryIfUnclaimed(fence);
        await assert.rejects(store.readAuthority(spotKey(id)), {
          kind: framework.ZLinkFrameworkErrorKind.DataLost
        });
        assert.equal((await store.readAuthority(spotKey(readable))).kind, 'snapshot');
        assert.equal(
          json((await authorityRow(provider, readable)).value.bytes).aggregate,
          undefined
        );
        const kept = damage !== 'unrelated';
        assert.equal((await rows(provider, aggregatePrefix)).length, kept ? 1 : 0);
        assert.deepEqual(await inventoryKeys(provider), kept ? sealed : []);
      });
    }
  }
}

for (const outcome of ['a peer cleared the marker', 'the marker remains']) {
  test(`committed cleanup without a participant payload checks whether ${outcome}`, async (t) => {
    const { provider, store, fence, ids } = await settledAggregate(t, 'committed');
    const peer = new ZLinkLocationStoreRepository(provider);
    const [entered, release] = [deferred(), deferred()];
    const read = provider.read.bind(provider);
    let clearing = false;
    let held = false;
    t.mock.method(provider, 'read', async (rowKey, signal) => {
      if (rowKey.value.startsWith(authorityPrefix)) clearing = true;
      else if (clearing && !held && rowKey.value.endsWith(':participant:0:authorityPayload')) {
        held = true;
        entered.resolve(rowKey);
        await release.promise;
      }
      return read(rowKey, signal);
    });
    const cleanup = store.deleteAggregateInventoryIfUnclaimed(fence);
    const payload = await entered.promise;
    if (outcome === 'the marker remains') {
      await provider.write({ conditions: [], mutations: [{ kind: 'delete', key: payload }] });
      release.resolve();
      await assert.rejects(cleanup, { kind: framework.ZLinkFrameworkErrorKind.DataLost });
      assert.deepEqual((await markedAuthorities(provider)).dangling, []);
      assert.equal((await rows(provider, aggregatePrefix)).length, 1);
      return;
    }
    await peer.deleteAggregateInventoryIfUnclaimed(fence);
    release.resolve();
    await cleanup;
    assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
    assert.deepEqual(await rows(provider, aggregatePrefix), []);
    for (const id of ids) assert.equal((await store.readAuthority(spotKey(id))).ownerId, 'target');
  });
}

test('a prepare that a peer aborted and cleaned up writes no further marker', async (t) => {
  const { provider, store, ids, request } = await plannedAggregate();
  const peer = new ZLinkLocationStoreRepository(provider);
  const [entered, release] = [deferred(), deferred()];
  const write = provider.write.bind(provider);
  t.mock.method(provider, 'write', async (batch, signal) => {
    const [marker] = puts(batch, `${authorityPrefix}spot\0${ids[1]}`);
    if (marker !== undefined) {
      entered.resolve();
      await release.promise;
    }
    return write(batch, signal);
  });
  const preparing = store.prepareAggregate(request);
  await entered.promise;
  assert.deepEqual((await markedAuthorities(provider)).recorded, [ids[0]]);
  assert.equal((await peer.abortAggregate(request)).kind, 'aborted');
  await peer.deleteAggregateInventoryIfUnclaimed(request);
  release.resolve();
  assert.deepEqual(await preparing, { kind: 'conflict' });
  assert.deepEqual(await markedAuthorities(provider), { recorded: [], dangling: [] });
  for (const id of ids) assert.equal((await store.readAuthority(spotKey(id))).ownerId, 'source');
});

/** Collects the reports of unreadable authorities. */
function dataLossReports(t) {
  const reports = [];
  const telemetry = messageFlowDelivery();
  const submit = telemetry.submit.bind(telemetry);
  t.mock.method(telemetry, 'submit', (lease, record) => {
    if (record.marker === 'authority_data_lost') reports.push(record.detail.objectId);
    return submit(lease, record);
  });
  return reports;
}

const authorityReads = {
  read: (store, key) => store.readAuthority(key),
  list: async (store, key) => {
    const { items } = await store.listAuthorities('', undefined, 64);
    return items.find((item) => item.key.value === key.value)?.snapshot;
  },
  'compare exchange': (store, key, { storeVersion, payload }) =>
    store.compareExchangeAuthority(key, storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload
    }),
  release: (store, key, { storeVersion }) => store.releaseEndedReservation(key, storeVersion.value)
};

for (const state of ['aborted', 'committed']) {
  for (const [operation, run] of Object.entries(authorityReads)) {
    // The release of an ended reservation does not read a participant payload.
    const value = state === 'committed' && operation !== 'release' ? 'payload' : 'record';
    for (const change of ['the marker is cleared', 'the authority is deleted', 'nothing changes']) {
      test(`authority ${operation} without the ${value} of its ${state} aggregate when ${change}`, async (t) => {
        const { provider, store, fence, ids } = await settledAggregate(t, state);
        const [id] = ids;
        const before = await store.readAuthority(spotKey(id));
        const reader = new ZLinkLocationStoreRepository(provider);
        const [entered, release] = [deferred(), deferred()];
        const read = provider.read.bind(provider);
        let held = false;
        const holding = t.mock.method(provider, 'read', async (rowKey, signal) => {
          const wanted =
            value === 'record'
              ? rowKey.value.startsWith(aggregatePrefix)
              : rowKey.value.endsWith(':participant:0:authorityPayload');
          if (wanted && !held) {
            held = true;
            entered.resolve(rowKey);
            await release.promise;
          }
          return read(rowKey, signal);
        });
        const reports = dataLossReports(t);
        const outcome = run(reader, spotKey(id), before).then(
          (result) => ({ result }),
          (error) => ({ error })
        );
        const missing = await entered.promise;
        if (change === 'nothing changes') {
          await provider.write({ conditions: [], mutations: [{ kind: 'delete', key: missing }] });
        } else {
          await store.deleteAggregateInventoryIfUnclaimed(fence);
          if (change === 'the authority is deleted') {
            const { key } = await authorityRow(provider, id);
            await provider.write({ conditions: [], mutations: [{ kind: 'delete', key }] });
          }
        }
        release.resolve();
        const { result, error } = await outcome;
        holding.mock.restore();

        if (change === 'nothing changes') {
          assert.equal(reports.filter((objectId) => objectId === id).length, 1);
          if (operation === 'list') assert.equal(result, undefined);
          else assert.equal(error?.kind, framework.ZLinkFrameworkErrorKind.DataLost);
          return;
        }
        assert.equal(error, undefined);
        assert.deepEqual(reports, []);
        if (operation === 'release') {
          assert.equal(result, false);
          return;
        }
        const { storeNow: _now, ...current } = await store.readAuthority(spotKey(id));
        if (operation === 'compare exchange') assert.equal(result.kind, 'conflict');
        const observed = operation === 'compare exchange' ? result.current : result;
        if (change === 'the authority is deleted') {
          assert.equal(current.kind, 'missing');
          assert.equal(observed?.kind, operation === 'list' ? undefined : 'missing');
          return;
        }
        const { storeNow: _observedNow, ...values } = observed;
        assert.deepEqual(values, current);
        assert.equal(values.ownerId, state === 'aborted' ? 'source' : 'target');
      });
    }
  }
}

test('a Store failure while an aggregate value is read is not data loss', async (t) => {
  const { provider, store, ids } = await settledAggregate(t, 'committed');
  const read = provider.read.bind(provider);
  t.mock.method(provider, 'read', async (rowKey, signal) => {
    if (rowKey.value.endsWith(':participant:0:authorityPayload')) throw new Error('Store down');
    return read(rowKey, signal);
  });
  const reports = dataLossReports(t);
  await assert.rejects(store.readAuthority(spotKey(ids[0])), {
    kind: framework.ZLinkFrameworkErrorKind.Unavailable
  });
  assert.deepEqual(reports, []);
});

test('authority operations read each Store value once when nothing changes', async (t) => {
  const counts = {};
  for (const state of ['no marker', 'aborted', 'committed']) {
    for (const [operation, run] of Object.entries(authorityReads)) {
      const { provider, store, fence, ids } = await settledAggregate(
        t,
        state === 'no marker' ? 'aborted' : state
      );
      if (state === 'no marker') await store.deleteAggregateInventoryIfUnclaimed(fence);
      const before = await store.readAuthority(spotKey(ids[0]));
      const reader = new ZLinkLocationStoreRepository(provider);
      const calls = ['read', 'scan', 'write'].map((name) => t.mock.method(provider, name));
      await run(reader, spotKey(ids[0]), before);
      counts[`${operation}, ${state}`] = calls.map(({ mock }) => mock.callCount()).join('/');
      for (const { mock } of calls) mock.restore();
    }
  }
  // Each value counts reads, scans and writes.
  assert.deepEqual(counts, {
    'compare exchange, no marker': '3/0/1',
    'compare exchange, aborted': '4/0/1',
    'compare exchange, committed': '4/0/0',
    'list, no marker': '2/1/0',
    'list, aborted': '4/1/0',
    'list, committed': '6/1/0',
    'read, no marker': '2/0/0',
    'read, aborted': '3/0/0',
    'read, committed': '4/0/0',
    'release, no marker': '2/0/0',
    'release, aborted': '3/0/0',
    'release, committed': '3/0/0'
  });
});
