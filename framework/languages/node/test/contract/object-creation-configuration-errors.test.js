'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotKind
} = require('../../packages/framework/dist/contracts');
const { DefaultZLinkActorManager } = require('../../packages/framework/dist/runtime/actors');
const {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  ZLinkHostSpotAddressTransport
} = require('../../packages/framework/dist/runtime/host/spot-address-transport');
const {
  decodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  encodeServiceInstanceAuthorityPayload,
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { createMeshHost } = require('./fixtures/mesh-host');

class RoomSpot {}
class PlayerActor {}
class GameEntrySpot {}
class CartTouch {
  constructor() {
    this.hello = true;
  }
}

function createObjectCreationHarness(options) {
  const registration = framework.createFrameworkRegistration(options);
  const { host } = createMeshHost(
    { registration },
    { createAdmissionGate: () => new ZLinkRuntimeAdmissionGate(() => true) }
  );
  host.admission.setRuntimeRefusal(() => undefined);
  const hasLocationStore = options.locations !== undefined;
  const spots = () => host.createPublicSpotManager({});
  let createdSpots;
  if (hasLocationStore) {
    createdSpots = spots();
  }
  const actorOptions = host.createActorManagerOptions();
  const actors = new DefaultZLinkActorManager(
    {
      actorFactories: registration.actorFactories,
      ...actorOptions
    },
    host.detachedTaskRunner()
  );
  return { host, spots: createdSpots ?? spots, actors, hasLocationStore };
}

async function assertRejectedFrameworkError(invoke, expectedKind) {
  const promise = invoke();
  assert.ok(
    promise !== null && promise !== undefined && typeof promise.then === 'function',
    'Expected creation call to return a Promise, not throw synchronously'
  );
  await assert.rejects(promise, (error) => {
    assert.ok(
      error instanceof ZLinkFrameworkException,
      `Expected ZLinkFrameworkException (kind=${ZLinkFrameworkErrorKind[expectedKind]}), got ${
        error?.constructor?.name ?? typeof error
      }: ${error?.message ?? String(error)}`
    );
    assert.equal(
      error.kind,
      expectedKind,
      `Expected ${ZLinkFrameworkErrorKind[expectedKind]}, got ${
        ZLinkFrameworkErrorKind[error.kind]
      }: ${error.message}`
    );
    assert.doesNotMatch(error.message, /requires a started Framework runtime/u);
    return true;
  });
}

test('missing Location Store rejects User Spot and Actor creation with NotConfigured', async () => {
  const { host, actors } = createObjectCreationHarness({
    spotNodes: {
      'route-only': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
      }
    }
  });

  await assertRejectedFrameworkError(
    () => host.createPublicSpotManager({}).create('room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => host.createPublicSpotManager({}).getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => host.createPublicSpotManager({}).create('room').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => actors.create('actor-2', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
});

test('host without Location Store or MeshNodes rejects User Spot and Actor creation with NotConfigured', async () => {
  const { host, actors } = createObjectCreationHarness({});

  await assertRejectedFrameworkError(
    () => host.createPublicSpotManager({}).create('room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => host.createPublicSpotManager({}).getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
});

test('omitted inMesh without object-role Mesh rejects User Spot and Actor creation with NotConfigured', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { spots, actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'route-only': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
      }
    }
  });

  await assertRejectedFrameworkError(
    () => spots.create('room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => spots.getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
});

test('omitted inMesh with multiple object-role Meshes rejects User Spot and Actor creation with InvalidOperation', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { spots, actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      },
      'mesh-b': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-b' },
        objectRole: 'client'
      }
    }
  });

  await assertRejectedFrameworkError(
    () => spots.create('room').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => spots.getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
});

test('omitted inMesh with multiple object-role Meshes rejects Actor creation even when one Mesh registers the factory', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      },
      'mesh-b': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-b' },
        objectRole: 'server',
        entrySpotType: 'entry',
        spotFactoryRegistrations: {
          entry: { implementation: GameEntrySpot }
        },
        actorFactories: {
          player: PlayerActor
        }
      }
    }
  });

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
});

test('unknown inMesh rejects User Spot and Actor creation with NotFound', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { spots, actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      }
    }
  });

  await assertRejectedFrameworkError(
    () => spots.create('room').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => spots.getOrCreate('room-1', 'room').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
});

test('inMesh without object role rejects User Spot and Actor creation with NotFound', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { spots, actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      },
      'route-only': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
      }
    }
  });

  await assertRejectedFrameworkError(
    () => spots.create('room').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => spots.getOrCreate('room-1', 'room').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
});

test('unknown or route-only inMesh rejects Actor creation with NotFound even when factory is registered elsewhere', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'server',
        entrySpotType: 'entry',
        spotFactoryRegistrations: {
          entry: { implementation: GameEntrySpot }
        },
        actorFactories: {
          player: PlayerActor
        }
      },
      'route-only': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
      }
    }
  });

  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => actors.create('actor-2', 'player').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
});

test('closed admission rejects User Spot and Actor creation before Mesh configuration errors', async () => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { host, spots, actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      },
      'mesh-b': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-b' },
        objectRole: 'client'
      }
    }
  });

  host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);

  await assertRejectedFrameworkError(
    () => spots.create('room').submit(),
    ZLinkFrameworkErrorKind.Unavailable
  );
  await assertRejectedFrameworkError(
    () => actors.create('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.Unavailable
  );
});

function readyAuthoritySnapshot(key) {
  const decoded = decodeAuthorityKey(key);
  if (decoded.kind === 'user_spot' && decoded.globalId === 'instance-1') {
    return {
      kind: 'snapshot',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: 'owner-1',
      ownerLeaseGeneration: 1n,
      storeVersion: { value: 'v1' },
      allocation: {
        state: 'active',
        objectKind: 'instance_spot',
        stableType: 'cart',
        descriptor: { meshName: 'mesh-a', rid: 'node-a' },
        descriptorLifecycleGeneration: 1n,
        capacity: { actors: 0, spots: 1 }
      },
      payload: encodeServiceInstanceAuthorityPayload({
        state: 'ready',
        stableType: 'cart',
        spotId: 'instance-1',
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        ownerMeshName: 'mesh-a',
        ownerNodeRid: 'node-a',
        ownerNodeGeneration: 1n
      })
    };
  }
  if (decoded.kind === 'user_spot') {
    return {
      kind: 'snapshot',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: 'owner-1',
      ownerLeaseGeneration: 1n,
      storeVersion: { value: 'v1' },
      allocation: {
        state: 'active',
        objectKind: 'user_spot',
        stableType: 'room',
        descriptor: { meshName: 'mesh-a', rid: 'node-a' },
        descriptorLifecycleGeneration: 1n,
        capacity: { actors: 0, spots: 1 }
      },
      payload: encodeServiceUserSpotAuthorityPayload({
        spotId: 'room-1',
        stableType: 'room',
        ownerMeshName: 'mesh-a',
        ownerNodeRid: 'node-a',
        ownerNodeGeneration: 1n,
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        state: 'ready'
      })
    };
  }
  return {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: 'owner-1',
    ownerLeaseGeneration: 1n,
    storeVersion: { value: 'v1' },
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'player',
      descriptor: { meshName: 'mesh-a', rid: 'node-a' },
      descriptorLifecycleGeneration: 1n,
      capacity: { actors: 1, spots: 0 }
    },
    payload: encodeActorAuthorityIdentity({
      actorType: 'player',
      actor: {
        actorId: 'actor-1',
        objectGeneration: 1n,
        meshName: 'mesh-a',
        nodeRid: 'node-a'
      },
      meshName: 'mesh-a',
      ownerNodeGeneration: 1n,
      owner: { ownerId: 'owner-1', leaseGeneration: 1n },
      state: 'ready',
      spotId: 'entry-a',
      spotGeneration: 1n,
      spotKind: ZLinkSpotKind.Entry
    })
  };
}

function mockReadyAuthorities(t) {
  let storeReads = 0;
  t.mock.method(ZLinkLocationStoreRepository.prototype, 'readAuthority', async (key) => {
    storeReads += 1;
    return readyAuthoritySnapshot(key);
  });
  t.mock.method(ZLinkLocationStoreRepository.prototype, 'readOwnerLease', async (ownerId) => ({
    kind: 'found',
    token: { ownerId, leaseGeneration: 1n },
    leaseExpiresAt: new Date(31_000),
    storeNow: new Date(1_000)
  }));
  return () => storeReads;
}

test('closed admission rejects User Spot and Actor creation before missing Location Store error', async () => {
  for (const [label, closeAdmission, expectedKind] of [
    [
      'Stopped',
      (host) =>
        host.admission.setRuntimeRefusal(() => ZLinkFrameworkInternalErrorKind.RuntimeShutdown),
      ZLinkFrameworkErrorKind.ShuttingDown
    ],
    [
      'Draining',
      (host) =>
        host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.RuntimeShutdown),
      ZLinkFrameworkErrorKind.ShuttingDown
    ],
    [
      'SpotMoving',
      (host) => host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving),
      ZLinkFrameworkErrorKind.Unavailable
    ]
  ]) {
    const { host, actors } = createObjectCreationHarness({});
    closeAdmission(host);

    await assertRejectedFrameworkError(
      () => host.createPublicSpotManager({}).create('room').submit(),
      expectedKind
    );
    await assertRejectedFrameworkError(
      () => host.createPublicSpotManager({}).getOrCreate('room-1', 'room').submit(),
      expectedKind
    );
    await assertRejectedFrameworkError(
      () => actors.create('actor-1', 'player').submit(),
      expectedKind
    );
    await assertRejectedFrameworkError(
      () => actors.getOrCreate('actor-1', 'player').submit(),
      expectedKind
    );
    assert.ok(label.length > 0);
  }
});

test('Mesh configuration errors are checked before reading existing Ready authority', async (t) => {
  const getStoreReads = mockReadyAuthorities(t);

  const multiProvider = framework.createEmptyInMemoryLocationStoreForTesting();
  const multi = createObjectCreationHarness({
    locations: { storeInstance: multiProvider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      },
      'mesh-b': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-b' },
        objectRole: 'client'
      }
    }
  });

  await assertRejectedFrameworkError(
    () => multi.spots.getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => multi.spots.getOrCreate('room-1', 'room').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => multi.actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => multi.actors.getOrCreate('actor-1', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );

  const routeOnlyProvider = framework.createEmptyInMemoryLocationStoreForTesting();
  const routeOnly = createObjectCreationHarness({
    locations: { storeInstance: routeOnlyProvider },
    spotNodes: {
      'route-only': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
      }
    }
  });

  await assertRejectedFrameworkError(
    () => routeOnly.spots.getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => routeOnly.spots.getOrCreate('room-1', 'room').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => routeOnly.actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.NotConfigured
  );
  await assertRejectedFrameworkError(
    () => routeOnly.actors.getOrCreate('actor-1', 'player').inMesh('route-only').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  assert.equal(getStoreReads(), 0);
});

test('valid object Mesh reads Ready authority and returns existing User Spot, Actor, and Instance Spot', async (t) => {
  const getStoreReads = mockReadyAuthorities(t);
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { host, spots, actors } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      }
    }
  });
  Object.defineProperty(host.locationOwner.currentRuntime, 'ownerAdmissionOpen', {
    get: () => true,
    configurable: true
  });

  const existingSpot = await spots.getOrCreate('room-1', 'room').submit();
  assert.equal(existingSpot.state, 'existing');
  assert.equal(existingSpot.spot.spotId, 'room-1');
  assert.equal(existingSpot.spot.meshName, 'mesh-a');
  const readsAfterSpot = getStoreReads();
  assert.ok(readsAfterSpot > 0);

  const existingActor = await actors.getOrCreate('actor-1', 'player').submit();
  assert.equal(existingActor.status, 'existing');
  assert.equal(existingActor.actor.actorId, 'actor-1');
  assert.equal(existingActor.actor.meshName, 'mesh-a');
  const readsAfterActor = getStoreReads();
  assert.ok(readsAfterActor > readsAfterSpot);

  let routedSends = 0;
  let routedRequests = 0;
  t.mock.method(host.routeTransport, 'sendToSpot', async (target) => {
    routedSends += 1;
    assert.equal(target.spotId, 'instance-1');
    return { status: ZLinkSubmitStatus.Submitted };
  });
  t.mock.method(host.routeTransport, 'requestToSpot', (_target, _req, _call, observer) => {
    routedRequests += 1;
    observer.operationCompleted(1n, 'ready-reply');
    return { operation: {} };
  });

  const sendResult = await host.spotAddressTransport.sendToSpotAddress(
    'instance-1',
    { hello: true },
    { instanceSpot: true, instanceSpotType: 'cart', metadata: new Map() }
  );
  assert.deepEqual(sendResult, { status: ZLinkSubmitStatus.Submitted });
  assert.equal(routedSends, 1);

  const reply = await host.spotAddressTransport.requestToSpotAddress(
    'instance-1',
    { hello: true },
    { instanceSpot: true, instanceSpotType: 'cart', metadata: new Map() }
  );
  assert.equal(reply, 'ready-reply');
  assert.equal(routedRequests, 1);
  assert.ok(getStoreReads() > readsAfterActor);
});

test('missing Location Store rejects Instance Spot send and request with NotConfigured', async () => {
  const { host } = createObjectCreationHarness({
    spotNodes: {
      'route-only': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
      }
    }
  });

  for (const instanceSpot of [true, false]) {
    const call = {
      instanceSpot,
      ...(instanceSpot ? { instanceSpotType: 'cart' } : {}),
      metadata: new Map()
    };
    await assertRejectedFrameworkError(
      () => host.spotAddressTransport.sendToSpotAddress('instance-1', { hello: true }, call),
      ZLinkFrameworkErrorKind.NotConfigured
    );
    await assertRejectedFrameworkError(
      () => host.spotAddressTransport.requestToSpotAddress('instance-1', { hello: true }, call),
      ZLinkFrameworkErrorKind.NotConfigured
    );
  }
});

test('closed relocation admission does not block missing Instance Spot placement on a serving peer', async (t) => {
  const provider = framework.createEmptyInMemoryLocationStoreForTesting();
  const { host } = createObjectCreationHarness({
    locations: { storeInstance: provider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      }
    }
  });

  let resolveCalls = 0;
  let placementCalls = 0;
  const sentTargets = [];
  const requestedTargets = [];
  t.mock.method(host, 'createLocationSpotRouteResolver', () => ({
    async resolve() {
      resolveCalls += 1;
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
        'spot missing'
      );
    }
  }));
  const meshNodeMock = {
    instanceSpotPlacementTypes: () => ['cart'],
    selectObjectPlacement: () => {
      throw new Error('requestSources.selectInstancePlacement should own placement.');
    },
    async sendToMissingInstanceSpot(target) {
      sentTargets.push(target.targetNodeRid);
      return 0;
    },
    requestToMissingInstanceSpot(target, encoded) {
      requestedTargets.push(target.targetNodeRid);
      return {
        terminalResult: 0,
        failureCode: 0,
        parts: channelEnvelope
          .encodeChannelReplyParts(
            channelEnvelope.decodeChannelEnvelope(encoded.map(ZLinkBufferMessage.from)).header,
            { activated: true }
          )
          .map(ZLinkBufferMessage.from)
      };
    }
  };
  host.spotNodeRuntime = {
    meshNode: () => meshNodeMock,
    meshCompletionTable: () => ({
      submit(operation) {
        return Promise.resolve(operation());
      }
    }),
    locationAutoConnect: {
      requestSources: {
        selectInstancePlacement: async () => {
          placementCalls += 1;
          return {
            kind: 'selected',
            descriptor: {
              rid: 'node-peer',
              lifecycleGeneration: 2n,
              descriptorRevision: 3n
            },
            stableType: 'cart'
          };
        }
      }
    }
  };

  host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  assert.equal(host.admission.isMembershipAdmissionOpen, false);

  const call = {
    instanceSpot: true,
    instanceSpotType: 'cart',
    metadata: new Map()
  };
  assert.deepEqual(
    await host.spotAddressTransport.sendToSpotAddress('missing-instance', new CartTouch(), call),
    { status: ZLinkSubmitStatus.Submitted }
  );
  assert.deepEqual(
    await host.spotAddressTransport.requestToSpotAddress('missing-instance', new CartTouch(), call),
    { activated: true }
  );
  assert.equal(resolveCalls, 2);
  assert.equal(placementCalls, 2);
  assert.deepEqual(sentTargets, ['node-peer']);
  assert.deepEqual(requestedTargets, ['node-peer']);

  const multiProvider = framework.createEmptyInMemoryLocationStoreForTesting();
  const multi = createObjectCreationHarness({
    locations: { storeInstance: multiProvider },
    spotNodes: {
      'mesh-a': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
        objectRole: 'client'
      },
      'mesh-b': {
        router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-b' },
        objectRole: 'client'
      }
    }
  });
  let multiPlacementCalls = 0;
  t.mock.method(multi.host, 'createLocationSpotRouteResolver', () => ({
    async resolve() {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
        'spot missing'
      );
    }
  }));
  multi.host.spotNodeRuntime = {
    meshNode: () => ({
      instanceSpotPlacementTypes: () => ['cart'],
      selectObjectPlacement: () => {
        multiPlacementCalls += 1;
        return { kind: 'unavailable' };
      }
    }),
    meshCompletionTable: () => undefined,
    locationAutoConnect: {
      requestSources: {
        selectInstancePlacement: async () => {
          multiPlacementCalls += 1;
          return { kind: 'unavailable' };
        }
      }
    }
  };
  multi.host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);

  await assertRejectedFrameworkError(
    () =>
      multi.host.spotAddressTransport.sendToSpotAddress('missing-instance', new CartTouch(), call),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () =>
      multi.host.spotAddressTransport.requestToSpotAddress(
        'missing-instance',
        new CartTouch(),
        call
      ),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(multiPlacementCalls, 0);
});

test('closed admission does not block existing Ready Instance Spot send and request', async (t) => {
  for (const closeAdmission of [
    (host) => host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving),
    (host) =>
      host.admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.RuntimeShutdown)
  ]) {
    const provider = framework.createEmptyInMemoryLocationStoreForTesting();
    const { host } = createObjectCreationHarness({
      locations: { storeInstance: provider },
      spotNodes: {
        'mesh-a': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
          objectRole: 'client'
        }
      }
    });
    Object.defineProperty(host.locationOwner.currentRuntime, 'ownerAdmissionOpen', {
      get: () => true,
      configurable: true
    });
    mockReadyAuthorities(t);

    let routedSends = 0;
    let routedRequests = 0;
    t.mock.method(host.routeTransport, 'sendToSpot', async () => {
      routedSends += 1;
      return { status: ZLinkSubmitStatus.Submitted };
    });
    t.mock.method(host.routeTransport, 'requestToSpot', (_target, _req, _call, observer) => {
      routedRequests += 1;
      observer.operationCompleted(1n, 'ready-reply');
      return { operation: {} };
    });

    closeAdmission(host);

    const call = { instanceSpot: true, instanceSpotType: 'cart', metadata: new Map() };
    assert.deepEqual(
      await host.spotAddressTransport.sendToSpotAddress('instance-1', { hello: true }, call),
      { status: ZLinkSubmitStatus.Submitted }
    );
    assert.equal(
      await host.spotAddressTransport.requestToSpotAddress('instance-1', { hello: true }, call),
      'ready-reply'
    );
    assert.equal(routedSends, 1);
    assert.equal(routedRequests, 1);
    t.mock.restoreAll();
  }
});

test('missing Instance Spot cold activation classifies object Mesh selection errors consistently through host role filter', async (t) => {
  for (const [spotNodes, initialMeshName, expectedKind] of [
    [
      {
        'route-only': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
        }
      },
      undefined,
      ZLinkFrameworkErrorKind.NotConfigured
    ],
    [
      {
        'mesh-a': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
          objectRole: 'client'
        },
        'mesh-b': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-b' },
          objectRole: 'client'
        }
      },
      undefined,
      ZLinkFrameworkErrorKind.InvalidOperation
    ],
    [
      {
        'mesh-a': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
          objectRole: 'client'
        }
      },
      'missing',
      ZLinkFrameworkErrorKind.NotFound
    ],
    [
      {
        'mesh-a': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-a' },
          objectRole: 'client'
        },
        'route-only': {
          router: { bind: 'tcp://127.0.0.1:0', routingId: 'node-route' }
        }
      },
      'route-only',
      ZLinkFrameworkErrorKind.NotFound
    ]
  ]) {
    const provider = framework.createEmptyInMemoryLocationStoreForTesting();
    const { host } = createObjectCreationHarness({
      locations: { storeInstance: provider },
      spotNodes
    });
    Object.defineProperty(host.locationOwner.currentRuntime, 'ownerAdmissionOpen', {
      get: () => true,
      configurable: true
    });
    let placementCalls = 0;
    host.spotNodeRuntime = {
      meshNode: () => ({
        instanceSpotPlacementTypes: () => ['cart'],
        selectObjectPlacement: () => {
          placementCalls += 1;
          return { kind: 'unavailable' };
        }
      }),
      meshCompletionTable: () => undefined,
      locationAutoConnect: {
        requestSources: {
          selectInstancePlacement: async () => {
            placementCalls += 1;
            return { kind: 'unavailable' };
          }
        }
      }
    };

    const call = {
      instanceSpot: true,
      instanceSpotType: 'cart',
      ...(initialMeshName === undefined ? {} : { initialMeshName }),
      metadata: new Map()
    };
    await assertRejectedFrameworkError(
      () => host.spotAddressTransport.sendToSpotAddress('missing-instance', { hello: true }, call),
      expectedKind
    );
    await assertRejectedFrameworkError(
      () =>
        host.spotAddressTransport.requestToSpotAddress('missing-instance', { hello: true }, call),
      expectedKind
    );
    assert.equal(placementCalls, 0);
  }
  t.mock.restoreAll();
});

test('missing Instance Spot transport without admission option still classifies Mesh errors', async () => {
  const transport = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'spot missing'
        );
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Ready route must not be used.');
      },
      requestToSpot() {
        throw new Error('Ready route must not be used.');
      }
    },
    meshNames: () => ['mesh-a'],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 100
  });

  await assertRejectedFrameworkError(
    () =>
      transport.requestToSpotAddress(
        'missing-instance',
        { hello: true },
        {
          instanceSpot: true,
          instanceSpotType: 'cart',
          initialMeshName: 'missing',
          metadata: new Map()
        }
      ),
    ZLinkFrameworkErrorKind.NotFound
  );
});
