const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { setImmediate: nextTurn } = require('node:timers/promises');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const { connectTestRedis, testRedisUrl } = require('./helpers/test-redis');
const framework = require('../../packages/framework/dist');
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
  createReadyUserSpot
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
        ? await createReadyActor(store, actorId, actorType, source, Buffer.from('ready'))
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
      const actor = { context: { actorId } };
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
        primaryMeshNode: () => ({ status: meshStatus }),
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
