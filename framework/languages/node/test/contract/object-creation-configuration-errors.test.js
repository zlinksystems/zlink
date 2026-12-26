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
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const { createMeshHost } = require('./fixtures/mesh-host');

class RoomSpot {}
class PlayerActor {}
class GameEntrySpot {}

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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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

test('Mesh configuration errors are checked before reading existing Ready authority', async (t) => {
  const provider = new framework.ZLinkInMemoryProviderLocationStore();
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

  let storeReads = 0;
  t.mock.method(ZLinkLocationStoreRepository.prototype, 'readAuthority', async (key) => {
    storeReads += 1;
    if (key.kind === 'user_spot') {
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
          meshName: 'mesh-a',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 1n,
          objectGeneration: 1n,
          authorityOwnerGeneration: 1n,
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
  });
  t.mock.method(ZLinkLocationStoreRepository.prototype, 'readOwnerLease', async (ownerId) => ({
    kind: 'found',
    token: { ownerId, leaseGeneration: 1n },
    leaseExpiresAt: new Date(31_000),
    storeNow: new Date(1_000)
  }));

  await assertRejectedFrameworkError(
    () => spots.getOrCreate('room-1', 'room').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => spots.getOrCreate('room-1', 'room').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').submit(),
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  await assertRejectedFrameworkError(
    () => actors.getOrCreate('actor-1', 'player').inMesh('missing').submit(),
    ZLinkFrameworkErrorKind.NotFound
  );
  assert.equal(storeReads, 0);
});

test('missing Instance Spot cold activation classifies object Mesh selection errors consistently', async () => {
  for (const [name, meshNames, initialMeshName, expectedKind] of [
    ['zero object Meshes', [], undefined, ZLinkFrameworkErrorKind.NotConfigured],
    [
      'multiple object Meshes',
      ['mesh-a', 'mesh-b'],
      undefined,
      ZLinkFrameworkErrorKind.InvalidOperation
    ],
    ['unknown Mesh', ['mesh-a'], 'missing', ZLinkFrameworkErrorKind.NotFound],
    ['route-only Mesh', ['mesh-a'], 'route-only', ZLinkFrameworkErrorKind.NotFound]
  ]) {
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
      meshNames: () => meshNames,
      isMeshConfigured: (mesh) => meshNames.includes(mesh) || mesh === 'route-only',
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
            ...(initialMeshName === undefined ? {} : { initialMeshName }),
            metadata: new Map()
          }
        ),
      expectedKind
    );
  }
});
