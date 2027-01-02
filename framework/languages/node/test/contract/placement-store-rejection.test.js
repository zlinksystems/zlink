'use strict';
const { EmptyLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');

const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const internal = require('../../packages/framework/dist/internal');
const nestjs = require('../../packages/nestjs/dist');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const { encodeRoutingIdStorageHex } = require('../../packages/framework/dist/runtime/routing-id');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');

const { Preparing, Serving } = internal.ZLinkFrameworkRuntimeState;
const { ShuttingDown, TypeMismatch, Unavailable } = internal.ZLinkFrameworkErrorKind;
const conflictWithoutAuthority = { kind: 'conflict', current: { kind: 'missing' } };

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function descriptor(overrides) {
  return {
    meshName: 'play',
    rid: 'node',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    state: Serving,
    objectRole: 'server',
    placementWeight: 100,
    ownerId: 'owner',
    leaseGeneration: 1n,
    entrySpotId: 'entry',
    objectCapabilities: [
      { objectKind: 'actor', stableType: 'room', entryAccepted: true },
      { objectKind: 'user_spot', stableType: 'room' }
    ],
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: 1 },
      spots: { active: 0, reserved: 0, limit: 1 },
      spotTypes: []
    },
    ...overrides
  };
}

function discovery(listMeshNodes) {
  const leaseGenerations = new Map();
  const track = (rows) => {
    for (const row of rows) {
      if (row.ownerId !== undefined && row.leaseGeneration !== undefined) {
        leaseGenerations.set(row.ownerId, row.leaseGeneration);
      }
    }
    return rows;
  };
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async (meshName, signal) => track(await listMeshNodes(meshName, signal)),
    async readOwnerLease(ownerId) {
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: leaseGenerations.get(ownerId) ?? 1n },
        leaseExpiresAt: new Date(31_000),
        storeNow: new Date(1_000)
      };
    }
  });
  const observe = resolver.observeLiveDescriptors.bind(resolver);
  resolver.observeLiveDescriptors = async (meshName, rows, signal) =>
    observe(meshName, track(rows), signal);
  return resolver;
}

/** A discovery whose Store reads answer in the order the test chooses. */
function heldDiscovery() {
  const reads = [];
  const sources = discovery(() => {
    const read = deferred();
    reads.push(read);
    return read.promise;
  });
  return { sources, reads };
}

const select = (sources, signal) =>
  sources.selectPlacement('play', 'user_spot', 'room', undefined, signal);

async function isPending(promise) {
  let pending = true;
  const settled = () => {
    pending = false;
  };
  promise.then(settled, settled);
  await turn();
  return pending;
}

for (const last of ['later', 'earlier']) {
  test(`overlapping discovery reads keep the one that started last when the ${last} one ends last`, async () => {
    const { sources, reads } = heldDiscovery();
    await sources.observeLiveDescriptors('play', [descriptor({ state: Preparing })]);
    const waiting = select(sources);
    const earlier = sources.refreshLiveDescriptors('play');
    const later = sources.refreshLiveDescriptors('play');
    const finishEarlier = async () => {
      reads[0].resolve([descriptor({ state: Preparing })]);
      await earlier;
    };
    const finishLater = async () => {
      reads[1].resolve([descriptor({ rid: 'replacement' })]);
      await later;
    };
    if (last === 'later') {
      await finishEarlier();
      assert.equal(await isPending(waiting), true);
      await finishLater();
    } else {
      await finishLater();
      await finishEarlier();
    }
    assert.equal(await isPending(waiting), false);
    assert.equal((await waiting).rid, 'replacement');
    assert.equal((await select(sources)).rid, 'replacement');
    assert.equal(reads.length, 2);
  });
}

test('a discovery read replaces what one sender lookup observed meanwhile', async () => {
  const { sources, reads } = heldDiscovery();
  const all = sources.refreshLiveDescriptors('play');
  const sender = sources.accept('play', 'sender', 1n, encodeRoutingIdStorageHex('sender'));
  reads[1].resolve([descriptor({ rid: 'sender', state: Preparing })]);
  assert.equal((await sender).nodeRid, 'sender');
  reads[0].resolve([descriptor()]);
  await all;
  const selected = select(sources);
  assert.equal(await isPending(selected), false);
  assert.equal((await selected).rid, 'node');
  assert.equal(reads.length, 2);
});

test('a discovery read that started before the host cleared discovery is not published', async () => {
  const { sources, reads } = heldDiscovery();
  const read = sources.refreshLiveDescriptors('play');
  sources.clear();
  reads[0].resolve([descriptor()]);
  await read;
  const controller = new AbortController();
  const selected = select(sources, controller.signal);
  assert.equal(await isPending(selected), true);
  controller.abort();
  await assert.rejects(selected, { name: 'AbortError' });
});

test('a sender lookup that started before the host cleared discovery is not published', async () => {
  const { sources, reads } = heldDiscovery();
  const sender = sources.accept('play', 'node', 1n, encodeRoutingIdStorageHex('node'));
  sources.clear();
  reads[0].resolve([descriptor()]);
  assert.equal(await sender, undefined);
  const controller = new AbortController();
  const selected = select(sources, controller.signal);
  assert.equal(await isPending(selected), true);
  controller.abort();
  await assert.rejects(selected, { name: 'AbortError' });
});

/** Creates over a scripted Store, with the target the host builds from discovery. */
function creation(kind, sources, reserve, authorities = [], hooks = {}) {
  const reserved = [];
  const store = {
    async readAuthority() {
      return authorities.shift() ?? { kind: 'missing' };
    },
    async readCreationTerminal() {
      return { kind: 'missing', storeNow: new Date() };
    },
    async releaseEndedReservation() {
      return true;
    },
    async reserve(request, signal) {
      reserved.push(request.target);
      return reserve(reserved.length, request, signal);
    },
    async abort(request, signal) {
      return hooks.abort?.(request, signal);
    }
  };
  let selectedTarget;
  const target = async (signal, excluded) => {
    const selected = await sources.selectPlacement(
      'play',
      kind,
      'room',
      undefined,
      signal,
      excluded
    );
    if (selected === undefined) return undefined;
    selectedTarget = {
      meshName: 'play',
      nodeRid: selected.rid,
      nodeGeneration: selected.lifecycleGeneration,
      descriptorRevision: selected.descriptorRevision,
      sourceNodeRid: 'client',
      sourceNodeGeneration: 1n,
      entrySpotId: selected.entrySpotId,
      owner: { ownerId: selected.ownerId, leaseGeneration: selected.leaseGeneration },
      isLocal: true
    };
    return selectedTarget;
  };
  const leaseTracker = {
    async isOwnerTokenLive() {
      return true;
    }
  };
  if (kind === 'actor') {
    const coordinator = new ZLinkActorPlacementCoordinator({
      store,
      leaseTracker,
      targetHost: () =>
        selectedTarget === undefined
          ? undefined
          : {
              meshName: 'play',
              nodeRid: selectedTarget.nodeRid,
              nodeGeneration: selectedTarget.nodeGeneration,
              entrySpotId: selectedTarget.entrySpotId,
              owner: () => selectedTarget.owner,
              state: () => 1,
              canHostActor: () => true
            },
      remoteCreate: async (_mesh, _rid, request, payload) => {
        try {
          return await coordinator.handleRemoteCreate(
            { kind: 'actorCreate', correlation: 1n, ...request },
            payload.payload,
            () => assert.fail('nothing is created'),
            new AbortController().signal,
            'play'
          );
        } catch (error) {
          return internal.internalFrameworkWireReply(error);
        }
      },
      target: (_mesh, _type, signal, excluded) => target(signal, excluded)
    });
    const create = (signal) =>
      coordinator.create('object', 'room', false, 'play', Buffer.from('{}'), 5000, signal);
    return { create, reserved };
  }
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker,
    targetHost: () =>
      selectedTarget === undefined
        ? undefined
        : {
            meshName: 'play',
            nodeRid: selectedTarget.nodeRid,
            nodeGeneration: selectedTarget.nodeGeneration,
            owner: () => selectedTarget.owner,
            state: () => 1,
            canHostSpot: () => true
          },
    target: (_request, signal, excluded) => target(signal, excluded)
  });
  const request = {
    meshName: 'play',
    spotId: 'object',
    stableType: 'room',
    requestPayload: Buffer.from('{}'),
    timeoutMs: 5000
  };
  const create = (signal) =>
    coordinator.getOrCreate(
      { ...request, signal },
      () => assert.fail('nothing is created')
    );
  return { create, reserved };
}

for (const kind of ['actor', 'user_spot']) {
  test(`${kind} creation releases a reservation when the caller cancels after Store commit`, async () => {
    const sources = discovery(async () => [descriptor()]);
    await sources.observeLiveDescriptors('play', [descriptor()]);
    const controllers = [new AbortController(), new AbortController()];
    let aborts = 0;
    let active = false;
    const { create, reserved } = creation(
      kind,
      sources,
      (count, _request, reserveSignal) => {
        active = true;
        controllers[count - 1].abort();
        if (reserveSignal.aborted) throw reserveSignal.reason;
        return {
          kind: 'reserved',
          creating: {
            storeVersion: { value: `version-${count}` },
            pendingCreation: { reservationId: `reservation-${count}` },
            objectGeneration: 1n,
            ownerId: 'owner',
            ownerLeaseGeneration: 1n,
            allocation: { objectKind: kind, stableType: 'room', state: 'reserved' },
            payload: Buffer.from('{}')
          }
        };
      },
      [],
      {
        async abort() {
          aborts++;
          active = false;
        }
      }
    );

    await assert.rejects(create(controllers[0].signal), { name: 'AbortError' });
    assert.equal(active, false);
    await assert.rejects(create(controllers[1].signal), { name: 'AbortError' });
    assert.equal(reserved.length, 2);
    assert.equal(aborts, 2);
    assert.equal(active, false);
  });
}

const newRecords = {
  'a new revision': { descriptorRevision: 2n },
  'a new owner lease': { leaseGeneration: 2n }
};
for (const [name, change] of Object.entries(newRecords)) {
  test(`User Spot creation excludes the refused lifecycle across ${name}`, async () => {
    let reads = 0;
    const sources = discovery(async () => {
      reads++;
      return [descriptor(change)];
    });
    await sources.observeLiveDescriptors('play', [descriptor()]);
    const { create, reserved } = creation('user_spot', sources, (count) =>
      count === 1 ? conflictWithoutAuthority : { kind: 'typeMismatch' }
    );
    await assert.rejects(create(), { kind: Unavailable });
    assert.equal(reserved.length, 1);
    assert.equal(reads, 1);
  });
}

test('User Spot creation excludes the refused lifecycle even when a new revision becomes Serving', async () => {
  let reads = 0;
  const sources = discovery(async () => {
    reads++;
    return [descriptor({ descriptorRevision: 2n, state: Preparing })];
  });
  await sources.observeLiveDescriptors('play', [descriptor()]);
  const { create, reserved } = creation('user_spot', sources, (count) =>
    count === 1 ? conflictWithoutAuthority : { kind: 'typeMismatch' }
  );
  await assert.rejects(create(), { kind: Unavailable });
  assert.equal(reserved.length, 1);
  assert.equal(reads, 1);
});

test('User Spot creation does not select the same ineligible record again', async () => {
  const sources = discovery(async () => [descriptor()]);
  await sources.observeLiveDescriptors('play', [descriptor()]);
  const { create, reserved } = creation('user_spot', sources, (count) => {
    assert.equal(count, 1);
    return conflictWithoutAuthority;
  });
  await assert.rejects(create(), { kind: Unavailable });
  assert.equal(reserved.length, 1);
});

test('User Spot creation selects a full target again after another creation of the Spot ended', async () => {
  const sources = discovery(async () => [descriptor()]);
  await sources.observeLiveDescriptors('play', [descriptor()]);
  const ended = {
    kind: 'snapshot',
    storeVersion: { value: 'ended' },
    ownerId: 'other',
    ownerLeaseGeneration: 1n,
    allocation: { objectKind: 'user_spot', stableType: 'room', state: 'reserved' }
  };
  const reserve = (count) =>
    count === 1 ? { kind: 'placementCapacityExhausted' } : { kind: 'typeMismatch' };
  const authorities = [{ kind: 'missing' }, ended];
  const { create, reserved } = creation('user_spot', sources, reserve, authorities);
  await assert.rejects(create(), { kind: TypeMismatch });
  assert.equal(reserved.length, 2);
});

for (const kind of ['actor', 'user_spot']) {
  test(`${kind} creation does not select a full target again from its new record`, async () => {
    const sources = discovery(async () => [descriptor({ descriptorRevision: 2n })]);
    await sources.observeLiveDescriptors('play', [descriptor()]);
    const { create, reserved } = creation(kind, sources, (count) => {
      assert.equal(count, 1);
      return { kind: 'placementCapacityExhausted' };
    });
    await assert.rejects(create(), { kind: Unavailable });
    assert.equal(reserved.length, 1);
  });

  test(`${kind} creation selects the next lifecycle of a full target`, async () => {
    const sources = discovery(async () => [descriptor({ lifecycleGeneration: 2n })]);
    await sources.observeLiveDescriptors('play', [descriptor()]);
    const { create, reserved } = creation(kind, sources, (count) =>
      count === 1 ? { kind: 'placementCapacityExhausted' } : { kind: 'typeMismatch' }
    );
    await assert.rejects(create(), { kind: TypeMismatch });
    assert.equal(reserved.length, 2);
  });

  test(`${kind} creation that waits for a target ends with ShuttingDown when the host stops`, async () => {
    const sources = discovery(() => assert.fail('a waiting creation reads nothing'));
    await sources.observeLiveDescriptors('play', [descriptor({ state: Preparing })]);
    const { create, reserved } = creation(kind, sources, () => assert.fail('nothing to reserve'));
    const created = create();
    assert.equal(await isPending(created), true);
    sources.dispose();
    await assert.rejects(created, { kind: ShuttingDown });
    assert.equal(reserved.length, 0);
  });
}

for (const record of ['the same record', 'a new record']) {
  test(`a host judges a target the Store refused from ${record}`, async (t) => {
    const hostClock = fixedRidHostClock(t);
    class Room {}
    Injectable({ scope: Scope.TRANSIENT })(Room);
    const builder = nestjs.zlinkFramework().options({
      locations: { storeInstance: new ZLinkInMemoryLocationStore(), options: { ownerLeaseFencingMarginMs: 1_100 } }
    });
    builder
      .addRouteMesh('refused-record')
      .listen('tcp://127.0.0.1:0')
      .routingId('refused-record-node')
      .objects()
      .server()
      .addSpotFactory('room', Room, (factory) => factory.disableRelocation());
    class App {}
    Module({ imports: [nestjs.ZLinkModule.forRoot(builder.build())], providers: [Room] })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    try {
      await finishFixedRidHostStartup(
        app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
        hostClock,
        Preparing
      );
      const { listMeshNodes, reserve } = ZLinkLocationStoreRepository.prototype;
      let reserves = 0;
      t.mock.method(ZLinkLocationStoreRepository.prototype, 'reserve', async function (...args) {
        reserves++;
        if (reserves === 1) return conflictWithoutAuthority;
        assert.equal(record, 'a new record');
        return await reserve.apply(this, args);
      });
      t.mock.method(
        ZLinkLocationStoreRepository.prototype,
        'listMeshNodes',
        async function (...args) {
          const page = await listMeshNodes.apply(this, args);
          if (record === 'the same record' || reserves === 0) return page;
          const items = page.items.map((row) => ({
            ...row,
            descriptorRevision: row.descriptorRevision + 1n
          }));
          return { ...page, items };
        }
      );
      const created = app
        .get(nestjs.ZLINK_SPOT_MANAGER)
        .getOrCreate('room-1', 'room')
        .inMesh('refused-record')
        .submit();
      await assert.rejects(created, { kind: Unavailable });
      assert.equal(reserves, 1);
    } finally {
      t.mock.restoreAll();
      await app.close();
    }
  });
}

test('a closed owner admission refuses new route lookups with ShuttingDown before the Store', async () => {
  const unread = new Proxy({}, { get: () => () => assert.fail('the Store must not be read') });
  const resolver = new internal.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: unread,
      locationStore: unread,
      peerStore: unread,
      spotStore: unread,
      actorStore: unread,
      routeStore: unread
    },
    leaseTracker: unread,
    admissionOpen: () => false
  });
  const actor = { actorId: 'actor', objectGeneration: 1n, meshName: 'play', nodeRid: 'node' };
  for (const lookup of [
    () => resolver.resolveRoute({}),
    () => resolver.resolveDirectActorRoute('actor'),
    () => resolver.readActorSessionBindingRoute(actor),
    () => resolver.resolveSpotRow({ meshName: 'play', spotId: 'spot' }),
    () => resolver.resolveActorRow({ meshName: 'play', actorId: 'actor' })
  ]) {
    await assert.rejects(lookup, { kind: ShuttingDown });
  }
});

test('a Location Store that cannot be read ends creation with Unavailable', async () => {
  const outage = new Error('provider is down');
  class Provider extends EmptyLocationStoreForTesting {
    async read() {
      throw outage;
    }
  }
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store: new ZLinkLocationStoreRepository(new Provider(() => new Date(1000))),
    leaseTracker: {},
    target: () => assert.fail('an unread authority selects no target')
  });
  const request = {
    spotId: 'object',
    stableType: 'room',
    requestPayload: Buffer.from('{}'),
    timeoutMs: 5000
  };
  await assert.rejects(
    coordinator.getOrCreate(request, () => assert.fail('nothing is created')),
    (error) => error.kind === Unavailable && error.cause === outage
  );
});
