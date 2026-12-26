'use strict';

// Contract tests for peer owner retention during Store outages (Location runtime §4.1, §5, §7.3,
// §9.3, Session-Actor binding §4).

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotKind
} = require('../../packages/framework/dist');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  ZLinkExecutionRight
} = require('../../packages/framework/dist/runtime/locations/execution-right');
const {
  ZLinkOwnerLeaseTracker
} = require('../../packages/framework/dist/runtime/locations/lease-tracker');
const {
  ZLinkStoreLocationResolvers
} = require('../../packages/framework/dist/runtime/locations/resolvers');
const { encodeRoutingIdStorageHex } = require('../../packages/framework/dist/runtime/routing-id');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  ServiceStatefulRuntime,
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationStoreRepository,
  ZLinkLocationRuntime,
  ZLinkLocationWriteIntent
} = require('../../packages/framework/dist/internal');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  encodeActorHeader,
  encodeInstanceSpotHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  createSpotNodeLocationAutoConnectContext
} = require('../../packages/framework/dist/runtime/spots/spot-node-autoconnect');
const {
  ZLinkSpotNodeRuntimeManager
} = require('../../packages/framework/dist/runtime/spots/spot-node-runtime-manager');
const { ZLinkNodeBackendAdapterFactory } = require('../../packages/framework/dist/runtime/backend');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const framework = require('../../packages/framework/dist/internal');

const STORE_ID = '0a'.repeat(16);
const BASE_STORE_MS = Date.parse('2026-11-01T00:00:00.000Z');
const LEASE_TTL_MS = 10_000;

function makeExecutionRight(localMsRef) {
  const right = new ZLinkExecutionRight({
    clock: { monotonicMs: () => localMsRef.value, wallMs: () => localMsRef.value },
    renewIntervalMs: 5_000,
    renewTimeoutMs: 3_000,
    isolationTimeoutMs: 60_000,
    hostsObjects: true,
    onChanged: () => {}
  });
  right.storeIdentified(STORE_ID);
  right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(BASE_STORE_MS) });
  return right;
}

function makeDescriptor(overrides = {}) {
  return {
    meshName: 'mesh-a',
    rid: 'peer-a',
    lifecycleGeneration: 10n,
    descriptorRevision: 1n,
    endpoint: 'tcp://127.0.0.1:4100',
    objectRole: 'server',
    placementWeight: 100,
    populationCapacity: {
      actors: { active: 0, reserved: 0, limit: 0 },
      spots: { active: 0, reserved: 0, limit: 0 },
      spotTypes: []
    },
    activationConcurrency: { active: 0, limit: 16 },
    channelWeights: {},
    applicationVersion: 1n,
    spotTypes: [],
    objectCapabilities: [],
    state: 1,
    securityIdentity: 'default',
    ownerId: 'owner-a',
    leaseGeneration: 1n,
    updatedAt: new Date(BASE_STORE_MS),
    ...overrides
  };
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('peer owner refresh extends ExpiresAt and survives Store outage past old expiry', async () => {
  const localMs = { value: 0 };
  const right = makeExecutionRight(localMs);
  let storeNowMs = BASE_STORE_MS;
  let expiresAtMs = BASE_STORE_MS + LEASE_TTL_MS;
  let failStore = false;
  let descriptorReads = 0;
  let leaseReads = 0;
  const descriptor = makeDescriptor();
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      descriptorReads++;
      if (failStore) {
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store offline');
      }
      return [descriptor];
    },
    readOwnerLease: async (ownerId) => {
      leaseReads++;
      if (failStore) {
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store offline');
      }
      return ownerId === descriptor.ownerId
        ? {
            kind: 'found',
            token: { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration },
            leaseExpiresAt: new Date(expiresAtMs),
            storeNow: new Date(storeNowMs)
          }
        : { kind: 'missing' };
    },
    hasStoreTimeReached: (when) => right.hasStoreTimeReached(when),
    monotonicNowMs: () => localMs.value
  });

  // Initial poll observes peer before any message arrives.
  await resolver.refreshLiveDescriptors('mesh-a');
  // Peer renews same token; next poll refreshes ExpiresAt.
  expiresAtMs = BASE_STORE_MS + LEASE_TTL_MS * 3;
  storeNowMs = BASE_STORE_MS + LEASE_TTL_MS;
  await resolver.refreshLiveDescriptors('mesh-a');

  // Confirmed Store time advances between old and new ExpiresAt, then Store stops.
  right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(BASE_STORE_MS + LEASE_TTL_MS * 2) });
  localMs.value = LEASE_TTL_MS * 10;
  failStore = true;
  descriptorReads = 0;
  leaseReads = 0;

  const fence = resolver.accept(
    'mesh-a',
    descriptor.rid,
    descriptor.lifecycleGeneration,
    encodeRoutingIdStorageHex(descriptor.rid)
  );
  assert.deepEqual(fence, {
    ownerId: descriptor.ownerId,
    leaseGeneration: descriptor.leaseGeneration,
    nodeRid: descriptor.rid,
    nodeGeneration: descriptor.lifecycleGeneration
  });
  assert.equal(descriptorReads, 0);
  assert.equal(leaseReads, 0);
});

test('expired remembered owner revalidates only lease without scanning descriptors', async () => {
  const localMs = { value: 0 };
  const right = makeExecutionRight(localMs);
  let storeNowMs = BASE_STORE_MS;
  let expiresAtMs = BASE_STORE_MS + LEASE_TTL_MS;
  let descriptorReads = 0;
  let leaseReads = 0;
  const descriptor = makeDescriptor();
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      descriptorReads++;
      return [descriptor];
    },
    readOwnerLease: async () => {
      leaseReads++;
      return {
        kind: 'found',
        token: { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration },
        leaseExpiresAt: new Date(expiresAtMs),
        storeNow: new Date(storeNowMs)
      };
    },
    hasStoreTimeReached: (when) => right.hasStoreTimeReached(when),
    monotonicNowMs: () => localMs.value
  });

  await resolver.refreshLiveDescriptors('mesh-a');
  descriptorReads = 0;
  leaseReads = 0;

  // Store confirms time reached the old expiry, and the lease has actually been renewed.
  storeNowMs = BASE_STORE_MS + LEASE_TTL_MS;
  expiresAtMs = BASE_STORE_MS + LEASE_TTL_MS * 4;
  right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(storeNowMs) });

  const renewed = await resolver.accept(
    'mesh-a',
    descriptor.rid,
    descriptor.lifecycleGeneration,
    encodeRoutingIdStorageHex(descriptor.rid)
  );
  assert.equal(renewed?.ownerId, descriptor.ownerId);
  assert.equal(descriptorReads, 0, 'lease-only revalidation must not scan descriptors');
  assert.equal(leaseReads, 1);

  // Store confirms expiry again, and now the lease is actually expired.
  storeNowMs = expiresAtMs;
  right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(storeNowMs) });
  leaseReads = 0;

  const expired = await resolver.accept(
    'mesh-a',
    descriptor.rid,
    descriptor.lifecycleGeneration,
    encodeRoutingIdStorageHex(descriptor.rid)
  );
  assert.equal(expired, undefined);
  assert.equal(descriptorReads, 0);
  assert.equal(leaseReads, 1);
});

test('mismatched lease token triggers one descriptor reread to verify the new token', async () => {
  const localMs = { value: 0 };
  const right = makeExecutionRight(localMs);
  let descriptorReads = 0;
  let leaseReads = 0;
  const oldDescriptor = makeDescriptor({ leaseGeneration: 1n });
  const newDescriptor = makeDescriptor({ leaseGeneration: 2n, descriptorRevision: 2n });
  let currentDescriptor = oldDescriptor;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      descriptorReads++;
      return [currentDescriptor];
    },
    readOwnerLease: async () => {
      leaseReads++;
      return {
        kind: 'found',
        token: {
          ownerId: currentDescriptor.ownerId,
          leaseGeneration: currentDescriptor.leaseGeneration
        },
        leaseExpiresAt: new Date(
          BASE_STORE_MS + LEASE_TTL_MS * (currentDescriptor.leaseGeneration === 2n ? 2 : 1)
        ),
        storeNow: new Date(BASE_STORE_MS)
      };
    },
    hasStoreTimeReached: (when) => right.hasStoreTimeReached(when),
    monotonicNowMs: () => localMs.value
  });

  await resolver.refreshLiveDescriptors('mesh-a');
  // Peer replaces token; confirmed Store time reaches old expiry.
  currentDescriptor = newDescriptor;
  right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(BASE_STORE_MS + LEASE_TTL_MS) });
  descriptorReads = 0;
  leaseReads = 0;

  const accepted = await resolver.accept(
    'mesh-a',
    oldDescriptor.rid,
    oldDescriptor.lifecycleGeneration,
    encodeRoutingIdStorageHex(oldDescriptor.rid)
  );
  assert.equal(accepted?.leaseGeneration, 2n);
  assert.equal(descriptorReads, 1, 'different lease token rereads descriptors once');
  assert.equal(leaseReads, 2);
});

test('same-peer requests coalesce into one Store read without blocking other peers', async () => {
  const gate = deferred();
  let block = false;
  let reads = 0;
  const peerA = makeDescriptor({ rid: 'peer-a', ownerId: 'owner-a', lifecycleGeneration: 1n });
  const peerB = makeDescriptor({ rid: 'peer-b', ownerId: 'owner-b', lifecycleGeneration: 2n });
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      reads++;
      if (block) await gate.promise;
      return [peerA, peerB];
    },
    readOwnerLease: async (ownerId) => ({
      kind: 'found',
      token: { ownerId, leaseGeneration: 1n },
      leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
      storeNow: new Date(BASE_STORE_MS)
    }),
    hasStoreTimeReached: () => false
  });

  // Prime peerB so it already has a remembered owner.
  await resolver.refreshLiveDescriptors('mesh-a');
  reads = 0;
  block = true;
  const pendingA1 = resolver.accept('mesh-a', 'peer-c', 3n, encodeRoutingIdStorageHex('peer-c'));
  const pendingA2 = resolver.accept('mesh-a', 'peer-c', 3n, encodeRoutingIdStorageHex('peer-c'));
  const syncB = resolver.accept('mesh-a', 'peer-b', 2n, encodeRoutingIdStorageHex('peer-b'));
  assert.equal(syncB?.ownerId, 'owner-b', 'known peer must not wait for unknown peer read');
  gate.resolve();
  const [res1, res2] = await Promise.all([pendingA1, pendingA2]);
  assert.equal(res1, undefined);
  assert.equal(res2, undefined);
  assert.equal(reads, 1, 'concurrent requests for one unverified peer share one scan');
});

test('same RID with a different lifecycle generation never reuses the previous remembered owner', async () => {
  const descriptor = makeDescriptor({
    rid: 'peer-a',
    lifecycleGeneration: 10n,
    leaseGeneration: 1n
  });
  let reads = 0;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      reads++;
      return [descriptor];
    },
    readOwnerLease: async () => ({
      kind: 'found',
      token: { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration },
      leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
      storeNow: new Date(BASE_STORE_MS)
    }),
    hasStoreTimeReached: () => false
  });

  await resolver.refreshLiveDescriptors('mesh-a');
  reads = 0;

  const next = await resolver.accept('mesh-a', 'peer-a', 11n, encodeRoutingIdStorageHex('peer-a'));
  assert.equal(next, undefined);
  assert.equal(reads, 1);
});

test('self node owner resolves from local lease without reading the Store', async () => {
  let reads = 0;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      reads++;
      return [];
    },
    readOwnerLease: async () => {
      reads++;
      return { kind: 'missing' };
    },
    localOwner: () => ({
      ownerId: 'self-owner',
      leaseGeneration: 4n,
      nodeRid: 'self-node',
      nodeGeneration: 9n
    }),
    hasStoreTimeReached: () => false
  });

  const fence = resolver.accept('mesh-a', 'self-node', 9n, encodeRoutingIdStorageHex('self-node'));
  assert.deepEqual(fence, {
    ownerId: 'self-owner',
    leaseGeneration: 4n,
    nodeRid: 'self-node',
    nodeGeneration: 9n
  });
  assert.equal(reads, 0);
});

test('Actor and existing Instance Spot messages run during Store outage until confirmed expiry', async () => {
  const localMs = { value: 0 };
  const right = makeExecutionRight(localMs);
  let storeNowMs = BASE_STORE_MS;
  let failStore = false;
  const peer = makeDescriptor({
    rid: 'peer-a',
    lifecycleGeneration: 5n,
    ownerId: 'owner-a',
    leaseGeneration: 3n
  });
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      if (failStore) {
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store offline');
      }
      return [peer];
    },
    readOwnerLease: async () => {
      if (failStore) {
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store offline');
      }
      return {
        kind: 'found',
        token: { ownerId: peer.ownerId, leaseGeneration: peer.leaseGeneration },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(storeNowMs)
      };
    },
    hasStoreTimeReached: (when) => right.hasStoreTimeReached(when),
    monotonicNowMs: () => localMs.value
  });
  await resolver.refreshLiveDescriptors('mesh-a');

  // Store goes offline and local clock advances far past TTL.
  failStore = true;
  localMs.value += LEASE_TTL_MS * 10;

  let receive;
  const queued = [];
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(handler) {
        receive = handler;
      },
      topology: { peer: () => ({ descriptor: { lifecycleGeneration: 5n } }) },
      peerLifecycleGeneration: () => 5n,
      mailbox: {
        tryEnqueue(record) {
          queued.push(record);
          return true;
        }
      },
      replyService() {}
    },
    'local',
    7n
  );
  try {
    runtime.createActor('actor-1');
    const spot = runtime.createSpot('inst-1', 'instance', 'Session');
    const instanceRoute = {
      targetSpotId: 'inst-1',
      targetNodeRid: 'local',
      targetNodeGeneration: 7n,
      objectGeneration: spot.ref.generation,
      authorityOwnerGeneration: 1n,
      ownerId: 'local-owner',
      leaseGeneration: 1n,
      storeVersion: 'v1'
    };
    runtime.rememberSpotRoute({
      spot: spot.ref,
      targetNodeRid: instanceRoute.targetNodeRid,
      targetNodeGeneration: instanceRoute.targetNodeGeneration,
      authorityOwnerGeneration: instanceRoute.authorityOwnerGeneration,
      ownerLeaseGeneration: instanceRoute.leaseGeneration
    });
    runtime.registerInstanceIntent('Session', instanceRoute);
    runtime.setRequestSourceAcceptance((rid, generation, storageKey, signal) =>
      resolver.accept('mesh-a', rid, generation, storageKey, signal)
    );

    const actorPayload = {
      packetName: 'Ping',
      contentType: 'application/json',
      payload: Buffer.from('{}')
    };
    const actorParts = [
      encodeActorHeader(
        'actorSend',
        {
          actor: { nodeRid: 'local', actorId: 'actor-1', generation: 1n },
          targetNodeGeneration: 7n,
          authorityOwnerGeneration: 1n,
          ownerLeaseGeneration: 1n
        },
        undefined,
        undefined,
        undefined,
        undefined,
        0,
        actorPayload
      ),
      actorPayload.payload
    ];
    assert.equal(
      await receive({
        ...decodeRouteMeshIngress(actorParts, false),
        sourceRoutingId: 'peer-a',
        sourceNodeGeneration: 5n,
        applicationJobOwner: { takeInitial: () => ({ close() {} }) },
        parts: actorParts
      }),
      'application'
    );
    assert.equal(
      await queued[0].sourcePreparationOwner.prepareDispatch(
        queued[0],
        new AbortController().signal
      ),
      true
    );
    assert.equal(queued[0].ingress.requestSource?.ownerId, 'owner-a');

    const instPayload = {
      packetName: 'Tick',
      contentType: 'application/json',
      payload: Buffer.from('{}')
    };
    const instParts = [
      encodeInstanceSpotHeader(
        {
          targetSpotId: 'inst-1',
          targetNodeRid: 'local',
          targetNodeGeneration: 7n,
          objectGeneration: spot.ref.generation,
          authorityOwnerGeneration: 1n,
          ownerId: 'local-owner',
          leaseGeneration: 1n,
          storeVersion: 'v1'
        },
        5n,
        'peer-a',
        undefined,
        'send',
        { high: 0n, low: 0n },
        undefined,
        undefined,
        false,
        instPayload
      ),
      instPayload.payload
    ];
    assert.equal(
      await receive({
        ...decodeRouteMeshIngress(instParts, false),
        sourceRoutingId: 'peer-a',
        sourceNodeGeneration: 5n,
        applicationJobOwner: { takeInitial: () => ({ close() {} }) },
        parts: instParts
      }),
      'application'
    );
    assert.equal(
      queued[1].sourcePreparationOwner,
      undefined,
      'Ready Instance Spot message enters the mailbox directly without Store lookup'
    );

    // Once confirmed Store time reaches expiry while Store stays down, new Actor messages fail.
    right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(BASE_STORE_MS + LEASE_TTL_MS) });
    const expiredActorParts = [...actorParts];
    assert.equal(
      await receive({
        ...decodeRouteMeshIngress(expiredActorParts, false),
        sourceRoutingId: 'peer-a',
        sourceNodeGeneration: 5n,
        applicationJobOwner: { takeInitial: () => ({ close() {} }) },
        parts: expiredActorParts
      }),
      'application'
    );
    assert.equal(
      await queued[2].sourcePreparationOwner.prepareDispatch(
        queued[2],
        new AbortController().signal
      ),
      false
    );
    assert.equal(queued[2].ingress.requestSource, undefined);
  } finally {
    runtime.close();
  }
});

test('Store replacement clear() drops remembered peer owners and ignores late reads', async () => {
  const entered = deferred();
  const gate = deferred();
  let calls = 0;
  const oldPeer = makeDescriptor({ rid: 'peer-a', ownerId: 'old-owner', leaseGeneration: 1n });
  const newPeer = makeDescriptor({ rid: 'peer-a', ownerId: 'new-owner', leaseGeneration: 2n });
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      const n = ++calls;
      if (n === 1) {
        entered.resolve();
        await gate.promise;
        return [oldPeer];
      }
      return [newPeer];
    },
    readOwnerLease: async (ownerId) => ({
      kind: 'found',
      token: {
        ownerId,
        leaseGeneration: ownerId === 'old-owner' ? 1n : 2n
      },
      leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
      storeNow: new Date(BASE_STORE_MS)
    }),
    hasStoreTimeReached: () => false
  });

  const staleRead = resolver.accept('mesh-a', 'peer-a', 10n, encodeRoutingIdStorageHex('peer-a'));
  await entered.promise;
  resolver.clear();
  gate.resolve();
  assert.equal(await staleRead, undefined);

  const fresh = await resolver.accept('mesh-a', 'peer-a', 10n, encodeRoutingIdStorageHex('peer-a'));
  assert.equal(fresh?.ownerId, 'new-owner');
  assert.equal(fresh?.leaseGeneration, 2n);

  resolver.clear();
  calls = 0;
  await resolver.accept('mesh-a', 'peer-a', 10n, encodeRoutingIdStorageHex('peer-a'));
  assert.equal(calls, 1, 'clear() must drop all remembered descriptors and owners');
});

test('foreign-writer direct Actor route cache retains entry across Store outage until confirmed expiry', async () => {
  let mono = 1_000;
  let storeTimeMs = BASE_STORE_MS;
  let failReads = false;
  const leaseExpiresAt = new Date(BASE_STORE_MS + LEASE_TTL_MS);
  const actorPayload = encodeActorAuthorityIdentity({
    actor: { actorId: 'other-id', objectGeneration: 1n, meshName: 'mesh-a', nodeRid: 'node-a' },
    actorType: 'Player',
    spotKind: ZLinkSpotKind.Entry,
    spotId: 'entry-1',
    spotGeneration: 1n,
    owner: { ownerId: 'owner-1', leaseGeneration: 1n },
    ownerNodeGeneration: 1n,
    meshName: 'mesh-a',
    state: 'ready'
  });
  const actorStore = {
    readAuthority: async () => {
      if (failReads) {
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store unavailable');
      }
      return {
        kind: 'snapshot',
        storeVersion: { value: 'v1' },
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'owner-1',
        ownerLeaseGeneration: 1n,
        allocation: {
          state: 'active',
          objectKind: 'actor',
          stableType: 'Player',
          descriptor: { meshName: 'mesh-a', rid: 'node-a' },
          descriptorLifecycleGeneration: 1n,
          capacity: { actors: 1, spots: 0, spotType: null }
        },
        payload: actorPayload,
        pendingCreation: null,
        storeNow: new Date(storeTimeMs)
      };
    }
  };
  const leaseTracker = new ZLinkOwnerLeaseTracker({
    store: {
      claimOwnerLease: async () => ({ kind: 'conflict' }),
      renewOwnerLease: async () => ({ kind: 'stale' }),
      releaseOwnerLease: async () => 'stale',
      readOwnerLease: async () => ({
        kind: 'found',
        token: { ownerId: 'owner-1', leaseGeneration: 1n },
        leaseExpiresAt,
        storeNow: new Date(storeTimeMs)
      })
    },
    monotonicNowMs: () => mono,
    hasStoreTimeReached: (when) => storeTimeMs >= when.getTime()
  });
  const resolver = new ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: actorStore,
      spotStore: { resolveSpot: async () => undefined },
      actorStore: { resolveActor: async () => undefined },
      routeStore: { resolveRoute: async () => undefined }
    },
    leaseTracker,
    routeCacheMaxAgeMs: 5_000,
    monotonicNowMs: () => mono,
    isStoreReachable: () => !failReads,
    hasStoreTimeReached: (when) => storeTimeMs >= when.getTime()
  });

  const first = await resolver.resolveDirectActorRoute('actor-foreign');
  assert.equal(first.kind, 'ready');
  mono = 100_000;
  failReads = true;
  const cached = await resolver.resolveDirectActorRoute('actor-foreign');
  assert.equal(cached.kind, 'ready');
  assert.equal(cached.route.actorRef.actorId, 'actor-foreign');

  storeTimeMs = leaseExpiresAt.getTime();
  await assert.rejects(
    () => resolver.resolveDirectActorRoute('actor-foreign'),
    (error) => error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
});

test('auto-connect context shares verified peer owner values and reacts to exact lease Missing', async (t) => {
  let localMs = 1_000;
  let storeTimeMs = BASE_STORE_MS;
  const provider = new ZLinkInMemoryProviderLocationStore(() => new Date(storeTimeMs));
  const repository = new ZLinkLocationStoreRepository(
    provider,
    () => new Date(storeTimeMs),
    undefined,
    () => localMs,
    5_000
  );
  const stores = {
    locationStore: repository,
    authorityStore: repository,
    clientServerStore: repository,
    fanoutStore: repository,
    peerStore: repository,
    spotStore: repository,
    actorStore: repository,
    routeStore: repository,
    ownerLeaseStore: repository
  };
  const runtime = new ZLinkLocationRuntime({
    stores,
    options: {
      ownerLeaseRenewIntervalMs: 5_000,
      ownerLeaseRenewTimeoutMs: 3_000,
      ownerLeaseTtlMs: 30_000,
      ownerLeaseFencingMarginMs: 5_000
    },
    monotonicNowMs: () => localMs,
    meshNames: ['mesh-a'],
    hostsObjects: true
  });
  await runtime.start('self-node');
  t.after(() => runtime.stop());

  const peerOwner = await repository.claimOwnerLease('peer-owner', 30_000);
  assert.equal(peerOwner.kind, 'claimed');
  const peerDescriptor = makeDescriptor({
    meshName: 'mesh-a',
    rid: 'peer-node',
    lifecycleGeneration: 12n,
    ownerId: peerOwner.token.ownerId,
    leaseGeneration: peerOwner.token.leaseGeneration,
    endpoint: 'tcp://127.0.0.1:4200'
  });
  await repository.updateMeshNode(peerDescriptor, ZLinkLocationWriteIntent.NewClaim);

  const context = createSpotNodeLocationAutoConnectContext(runtime, stores, {
    pollingIntervalMs: 5_000
  });
  await context.requestSources.refreshLiveDescriptors('mesh-a');

  // Local clock advances past TTL while Store stays quiet; remembered peer owner stays live.
  localMs += 120_000;
  const retained = context.requestSources.accept(
    'mesh-a',
    'peer-node',
    12n,
    encodeRoutingIdStorageHex('peer-node')
  );
  assert.equal(retained?.ownerId, peerOwner.token.ownerId);
  assert.equal(retained?.leaseGeneration, peerOwner.token.leaseGeneration);

  // Release peer lease and read it via repository; observer drops remembered peer owner immediately.
  assert.equal(await repository.releaseOwnerLease(peerOwner.token), 'released');
  const missing = await repository.readOwnerLease(peerOwner.token.ownerId);
  assert.equal(missing.kind, 'missing');

  const afterMissing = await context.requestSources.accept(
    'mesh-a',
    'peer-node',
    12n,
    encodeRoutingIdStorageHex('peer-node')
  );
  assert.equal(afterMissing, undefined);
});

test('late live lease read never restores a peer after a newer Missing verdict', async () => {
  for (const preObserveDescriptor of [true, false]) {
    const descriptor = makeDescriptor({
      rid: 'peer-a',
      lifecycleGeneration: 10n,
      ownerId: 'owner-a',
      leaseGeneration: 1n
    });
    const l1Entered = deferred();
    const l1Gate = deferred();
    let failReads = false;
    const offlineError = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Unavailable,
      'store offline'
    );
    const resolver = new ZLinkRequestSourceResolver({
      listMeshNodes: async () => {
        if (failReads) throw offlineError;
        return [descriptor];
      },
      readOwnerLease: async (ownerId) => {
        if (failReads) throw offlineError;
        l1Entered.resolve();
        await l1Gate.promise;
        return {
          kind: 'found',
          token: { ownerId, leaseGeneration: 1n },
          leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
          storeNow: new Date(BASE_STORE_MS)
        };
      },
      hasStoreTimeReached: () => false
    });

    if (preObserveDescriptor) {
      const order = resolver.beginRead();
      resolver.observeDescriptors('mesh-a', order, [descriptor]);
    }

    const pendingL1 = resolver.accept(
      'mesh-a',
      descriptor.rid,
      descriptor.lifecycleGeneration,
      encodeRoutingIdStorageHex(descriptor.rid)
    );
    await l1Entered.promise;

    const l2Order = resolver.beginRead();
    resolver.onOwnerLeaseRead(descriptor.ownerId, l2Order, { kind: 'missing' });

    l1Gate.resolve();
    assert.equal(
      await pendingL1,
      undefined,
      `late live lease must not win (preObserveDescriptor=${preObserveDescriptor})`
    );

    failReads = true;
    await assert.rejects(
      () =>
        resolver.accept(
          'mesh-a',
          descriptor.rid,
          descriptor.lifecycleGeneration,
          encodeRoutingIdStorageHex(descriptor.rid)
        ),
      (error) => error === offlineError
    );
  }
});

test('repository-observed resolver applies each exact lease read once', async (t) => {
  const storeTimeMs = BASE_STORE_MS;
  const provider = new ZLinkInMemoryProviderLocationStore(() => new Date(storeTimeMs));
  const repository = new ZLinkLocationStoreRepository(
    provider,
    () => new Date(storeTimeMs),
    undefined,
    () => 1_000,
    5_000
  );
  const stores = {
    locationStore: repository,
    authorityStore: repository,
    clientServerStore: repository,
    fanoutStore: repository,
    peerStore: repository,
    spotStore: repository,
    actorStore: repository,
    routeStore: repository,
    ownerLeaseStore: repository
  };
  const runtime = new ZLinkLocationRuntime({
    stores,
    options: {
      ownerLeaseRenewIntervalMs: 5_000,
      ownerLeaseRenewTimeoutMs: 3_000,
      ownerLeaseTtlMs: 30_000,
      ownerLeaseFencingMarginMs: 5_000
    },
    monotonicNowMs: () => 1_000,
    meshNames: ['mesh-a'],
    hostsObjects: true
  });
  await runtime.start('self-node');
  t.after(() => runtime.stop());

  const peerOwner = await repository.claimOwnerLease('peer-owner', 30_000);
  assert.equal(peerOwner.kind, 'claimed');
  const peerDescriptor = makeDescriptor({
    meshName: 'mesh-a',
    rid: 'peer-node',
    lifecycleGeneration: 12n,
    ownerId: peerOwner.token.ownerId,
    leaseGeneration: peerOwner.token.leaseGeneration,
    endpoint: 'tcp://127.0.0.1:4201'
  });
  await repository.updateMeshNode(peerDescriptor, ZLinkLocationWriteIntent.NewClaim);

  const context = createSpotNodeLocationAutoConnectContext(runtime, stores, {
    pollingIntervalMs: 5_000
  });
  let storeReads = 0;
  const originalRead = repository.readOwnerLease.bind(repository);
  t.mock.method(repository, 'readOwnerLease', (...args) => {
    storeReads += 1;
    return originalRead(...args);
  });
  const applied = [];
  const originalNotify = context.requestSources.onOwnerLeaseRead.bind(context.requestSources);
  context.requestSources.onOwnerLeaseRead = (ownerId, order, result) => {
    applied.push({ ownerId, sequence: order.sequence, kind: result.kind });
    return originalNotify(ownerId, order, result);
  };

  await context.requestSources.refreshLiveDescriptors('mesh-a');
  assert.equal(storeReads, 1);
  // The repository observation sequence is newer than the wrapper's outer start order, so the
  // outer call is ignored as stale and only the repository observation applies.
  assert.equal(applied.length, 2);
  assert.ok(applied[0].sequence > applied[1].sequence);
  assert.equal(
    context.requestSources.accept(
      'mesh-a',
      'peer-node',
      12n,
      encodeRoutingIdStorageHex('peer-node')
    )?.ownerId,
    peerOwner.token.ownerId
  );
});

test('poll excludes a peer invalidated while another peer lease read is pending', async () => {
  const peerA = makeDescriptor({
    rid: 'peer-a',
    lifecycleGeneration: 1n,
    ownerId: 'owner-a',
    leaseGeneration: 1n,
    endpoint: 'tcp://127.0.0.1:4301'
  });
  const peerB = makeDescriptor({
    rid: 'peer-b',
    lifecycleGeneration: 2n,
    ownerId: 'owner-b',
    leaseGeneration: 1n,
    endpoint: 'tcp://127.0.0.1:4302'
  });
  const peerADone = deferred();
  const peerBEntered = deferred();
  const peerBGate = deferred();
  let peerAMissing = false;
  let observed = [];

  const mockStore = {
    async listMeshNodes() {
      return { items: [peerA, peerB] };
    },
    async readOwnerLease(ownerId) {
      if (ownerId === 'owner-a') {
        if (peerAMissing) return { kind: 'missing' };
        return {
          kind: 'found',
          token: { ownerId: 'owner-a', leaseGeneration: 1n },
          leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
          storeNow: new Date(BASE_STORE_MS)
        };
      }
      peerBEntered.resolve();
      await peerBGate.promise;
      return {
        kind: 'found',
        token: { ownerId: 'owner-b', leaseGeneration: 1n },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(BASE_STORE_MS)
      };
    }
  };
  const stores = {
    locationStore: mockStore,
    ownerLeaseStore: mockStore
  };
  const runtime = {
    hasStoreTimeReached: () => false
  };
  const context = createSpotNodeLocationAutoConnectContext(
    runtime,
    stores,
    { pollingIntervalMs: 5_000 },
    undefined,
    (_meshName, descriptors) => {
      observed = descriptors;
    }
  );
  const originalOnOwnerLeaseRead = context.requestSources.onOwnerLeaseRead.bind(
    context.requestSources
  );
  context.requestSources.onOwnerLeaseRead = (ownerId, order, result) => {
    originalOnOwnerLeaseRead(ownerId, order, result);
    if (ownerId === 'owner-a' && result.kind === 'found') {
      peerADone.resolve();
    }
  };

  const pollPromise = context.resolver.listLivePeers({ meshName: 'mesh-a' });
  await Promise.all([peerADone.promise, peerBEntered.promise]);

  peerAMissing = true;
  const missingOrder = context.requestSources.beginRead();
  context.requestSources.onOwnerLeaseRead('owner-a', missingOrder, { kind: 'missing' });

  peerBGate.resolve();
  const livePeers = await pollPromise;
  assert.deepEqual(
    livePeers.map((peer) => peer.nodeRid),
    ['peer-b']
  );
  assert.deepEqual(
    observed.map((descriptor) => descriptor.rid),
    ['peer-b']
  );
  assert.equal(
    await context.requestSources.accept(
      'mesh-a',
      'peer-a',
      1n,
      encodeRoutingIdStorageHex('peer-a')
    ),
    undefined
  );
});

test('spot node runtime manager releases observer and subscriptions across reconfigure and failing dispose', async (t) => {
  const meshName = 'game';
  const nodeRid = 'game-node';
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addLocationStore(new ZLinkInMemoryProviderLocationStore());
    builder.addRouteMesh(meshName).objects().server();
  });
  const mesh = registration.spotNodes.get(meshName);
  registration.spotNodes.set(meshName, {
    ...mesh,
    router: { bind: 'tcp://127.0.0.1:0', routingId: nodeRid }
  });

  const factory = new ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const errorSink = new ZLinkRuntimeTaskErrorSink();
  const detachedTaskRunner = new ZLinkRuntimeTaskRunner(errorSink, new AbortController().signal);
  const manager = new ZLinkSpotNodeRuntimeManager({
    registration,
    backendAdapterFactory: factory,
    context,
    errorSink,
    detachedTaskRunner
  });
  t.after(async () => {
    await context.dispose();
  });

  const makeRepository = () =>
    new ZLinkLocationStoreRepository(new ZLinkInMemoryProviderLocationStore());
  const store1 = makeRepository();
  const store2 = makeRepository();
  const events = [];
  const makeRuntime = (label) => ({
    currentOwnerToken: { ownerId: `owner-${label}`, leaseGeneration: 1n },
    hasStoreTimeReached: () => false,
    onStoreReplaced: () => () => {
      events.push(`storeReplaced:${label}`);
    },
    onStallConfirmation: () => () => {
      events.push(`stall:${label}`);
    },
    directNews: () => ({}),
    confirmation: () => 0,
    peerReady: () => {},
    peerClosed: () => {},
    probeAcknowledged: () => {}
  });

  manager.configureLocationAutoConnect(
    makeRuntime('1'),
    { locationStore: store1, ownerLeaseStore: store1 },
    {}
  );
  assert.notEqual(store1.getPeerOwnerReadObserver(), undefined);

  manager.configureLocationAutoConnect(
    makeRuntime('2'),
    { locationStore: store2, ownerLeaseStore: store2 },
    {}
  );
  assert.equal(store1.getPeerOwnerReadObserver(), undefined);
  assert.notEqual(store2.getPeerOwnerReadObserver(), undefined);
  assert.deepEqual(events, ['stall:1', 'storeReplaced:1']);

  await manager.start();
  const node = manager.meshNode(meshName);
  const originalClose = node.close.bind(node);
  node.close = async () => {
    await originalClose();
    throw new Error('simulated close failure');
  };

  await assert.rejects(() => manager.dispose(), /simulated close failure/);
  assert.equal(store2.getPeerOwnerReadObserver(), undefined);
  assert.deepEqual(events, ['stall:1', 'storeReplaced:1', 'stall:2', 'storeReplaced:2']);

  // A foreign observer registered after replacement must not be cleared on dispose.
  const store3 = makeRepository();
  const otherObserver = {
    beginRead: () => ({ epoch: 0, sequence: 1 }),
    onOwnerLeaseRead: () => {}
  };
  const manager2 = new ZLinkSpotNodeRuntimeManager({
    registration,
    backendAdapterFactory: factory,
    context,
    errorSink,
    detachedTaskRunner
  });
  manager2.configureLocationAutoConnect(
    makeRuntime('3'),
    { locationStore: store3, ownerLeaseStore: store3 },
    {}
  );
  store3.setPeerOwnerReadObserver(otherObserver);
  await manager2.dispose();
  assert.equal(store3.getPeerOwnerReadObserver(), otherObserver);
});

test('same-token descriptor reread during lease check does not drop a live peer owner', async () => {
  const descriptor = makeDescriptor({
    rid: 'peer-a',
    lifecycleGeneration: 10n,
    descriptorRevision: 1n,
    ownerId: 'owner-a',
    leaseGeneration: 1n
  });
  const leaseEntered = deferred();
  const leaseGate = deferred();
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [descriptor],
    readOwnerLease: async (ownerId) => {
      leaseEntered.resolve();
      await leaseGate.promise;
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: 1n },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(BASE_STORE_MS)
      };
    },
    hasStoreTimeReached: () => false
  });

  // Descriptor is already observed, lease not yet verified.
  const initialOrder = resolver.beginRead();
  resolver.observeDescriptors('mesh-a', initialOrder, [descriptor]);

  // Message starts verifying the lease.
  const pending = resolver.accept(
    'mesh-a',
    descriptor.rid,
    descriptor.lifecycleGeneration,
    encodeRoutingIdStorageHex(descriptor.rid)
  );
  await leaseEntered.promise;

  // Periodic poll rereads a newer descriptor revision with the exact same owner token.
  const rereadOrder = resolver.beginRead();
  resolver.observeDescriptors('mesh-a', rereadOrder, [{ ...descriptor, descriptorRevision: 2n }]);

  leaseGate.resolve();
  assert.deepEqual(await pending, {
    ownerId: descriptor.ownerId,
    leaseGeneration: descriptor.leaseGeneration,
    nodeRid: descriptor.rid,
    nodeGeneration: descriptor.lifecycleGeneration
  });
});

test('late live lease read is still blocked after ABA token replacement', async () => {
  const descriptor = makeDescriptor({
    rid: 'peer-a',
    lifecycleGeneration: 10n,
    ownerId: 'owner-a',
    leaseGeneration: 1n
  });
  const leaseEntered = deferred();
  const leaseGate = deferred();
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [descriptor],
    readOwnerLease: async (ownerId) => {
      leaseEntered.resolve();
      await leaseGate.promise;
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: 1n },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(BASE_STORE_MS)
      };
    },
    hasStoreTimeReached: () => false
  });

  resolver.observeDescriptors('mesh-a', resolver.beginRead(), [descriptor]);
  const pending = resolver.accept(
    'mesh-a',
    descriptor.rid,
    descriptor.lifecycleGeneration,
    encodeRoutingIdStorageHex(descriptor.rid)
  );
  await leaseEntered.promise;

  resolver.observeDescriptors('mesh-a', resolver.beginRead(), [
    { ...descriptor, leaseGeneration: 2n }
  ]);
  resolver.observeDescriptors('mesh-a', resolver.beginRead(), [
    { ...descriptor, leaseGeneration: 1n }
  ]);

  leaseGate.resolve();
  assert.equal(await pending, undefined);
});

test('vanished sole descriptor is dropped from placement while kept for source verification', async () => {
  let descriptors = [
    makeDescriptor({
      rid: 'sole-host',
      lifecycleGeneration: 7n,
      ownerId: 'owner-sole',
      leaseGeneration: 1n,
      entrySpotId: 'entry-sole',
      objectCapabilities: [{ objectKind: 'actor', stableType: 'room', entryAccepted: true }]
    })
  ];
  let listCalls = 0;
  let leaseCalls = 0;
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      listCalls += 1;
      return descriptors;
    },
    readOwnerLease: async (ownerId) => {
      leaseCalls += 1;
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: 1n },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(BASE_STORE_MS)
      };
    },
    hasStoreTimeReached: () => false
  });

  await resolver.refreshLiveDescriptors('mesh-a');
  const firstCandidate = await resolver.selectPlacement('mesh-a', 'actor', 'room');
  assert.equal(firstCandidate?.rid, 'sole-host');

  // Descriptor disappears from Store and periodic check runs.
  descriptors = [];
  listCalls = 0;
  leaseCalls = 0;
  await resolver.refreshLiveDescriptors('mesh-a');
  assert.equal(listCalls, 1);

  // Remembered peer owner stays usable for source verification without touching the Store.
  const fence = resolver.accept('mesh-a', 'sole-host', 7n, encodeRoutingIdStorageHex('sole-host'));
  assert.deepEqual(fence, {
    ownerId: 'owner-sole',
    leaseGeneration: 1n,
    nodeRid: 'sole-host',
    nodeGeneration: 7n
  });
  assert.equal(listCalls, 1);
  assert.equal(leaseCalls, 0);

  // Placement immediately drops the vanished descriptor instead of waiting until deadline.
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error('placement waited for deadline')), 500);
  try {
    const selected = await resolver.selectPlacement(
      'mesh-a',
      'actor',
      'room',
      undefined,
      controller.signal
    );
    assert.equal(selected, undefined);
  } finally {
    clearTimeout(timer);
  }
});

test('Store replacement clears cache without failing waiting placement with ShuttingDown', async () => {
  const preparing = makeDescriptor({
    rid: 'node-a',
    lifecycleGeneration: 1n,
    ownerId: 'owner-1',
    leaseGeneration: 1n,
    state: 0,
    entrySpotId: 'entry-a',
    objectCapabilities: [{ objectKind: 'actor', stableType: 'room', entryAccepted: true }]
  });
  const serving = makeDescriptor({
    rid: 'node-b',
    lifecycleGeneration: 2n,
    ownerId: 'owner-2',
    leaseGeneration: 1n,
    state: 1,
    entrySpotId: 'entry-b',
    objectCapabilities: [{ objectKind: 'actor', stableType: 'room', entryAccepted: true }]
  });
  let storeReplacedHandler;
  const manager = new ZLinkSpotNodeRuntimeManager({
    registration: framework.createFrameworkRegistrationWithBuilder((builder) => {
      builder.addLocationStore(new ZLinkInMemoryProviderLocationStore());
      builder.addRouteMesh('mesh-a').objects().server();
    }),
    backendAdapterFactory: new ZLinkNodeBackendAdapterFactory(),
    context: { dispose: async () => {} },
    errorSink: new ZLinkRuntimeTaskErrorSink(),
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    )
  });

  let rows = [preparing];
  const mockStore = {
    async listMeshNodes() {
      return { items: rows };
    },
    async readOwnerLease(ownerId) {
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: 1n },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(BASE_STORE_MS)
      };
    }
  };
  manager.configureLocationAutoConnect(
    {
      currentOwnerToken: { ownerId: 'self', leaseGeneration: 1n },
      hasStoreTimeReached: () => false,
      onStoreReplaced: (handler) => {
        storeReplacedHandler = handler;
        return () => {
          storeReplacedHandler = undefined;
        };
      },
      directNews: () => ({}),
      confirmation: () => 0,
      peerReady: () => {},
      peerClosed: () => {},
      probeAcknowledged: () => {}
    },
    { locationStore: mockStore, ownerLeaseStore: mockStore },
    {}
  );

  const requestSources = manager.locationAutoConnect.requestSources;
  await requestSources.refreshLiveDescriptors('mesh-a');

  const waiting = requestSources.selectPlacement('mesh-a', 'actor', 'room');
  let settled = false;
  waiting.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    }
  );

  // Store replacement clears cached descriptors but must not throw ShuttingDown.
  assert.notEqual(storeReplacedHandler, undefined);
  storeReplacedHandler();
  await Promise.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, false);

  // Once the replacement Store publishes a Serving candidate, waiting placement succeeds.
  rows = [serving];
  await requestSources.refreshLiveDescriptors('mesh-a');
  const selected = await waiting;
  assert.equal(selected?.rid, 'node-b');

  // Actual host disposal still fails waiting placement with ShuttingDown.
  rows = [{ ...serving, state: 0 }];
  await requestSources.refreshLiveDescriptors('mesh-a');
  const duringShutdown = requestSources.selectPlacement('mesh-a', 'actor', 'room');
  await manager.dispose();
  await assert.rejects(duringShutdown, { kind: ZLinkFrameworkErrorKind.ShuttingDown });
});

test('repeated accept for remembered peer does not call node.status()', async (t) => {
  const meshName = 'game';
  const nodeRid = 'self-node';
  const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
    builder.addLocationStore(new ZLinkInMemoryProviderLocationStore());
    builder.addRouteMesh(meshName).objects().server();
  });
  const mesh = registration.spotNodes.get(meshName);
  registration.spotNodes.set(meshName, {
    ...mesh,
    router: { bind: 'tcp://127.0.0.1:0', routingId: nodeRid }
  });

  const factory = new ZLinkNodeBackendAdapterFactory();
  const context = factory.createChannelAdapter().createContext();
  const errorSink = new ZLinkRuntimeTaskErrorSink();
  const detachedTaskRunner = new ZLinkRuntimeTaskRunner(errorSink, new AbortController().signal);
  const manager = new ZLinkSpotNodeRuntimeManager({
    registration,
    backendAdapterFactory: factory,
    context,
    errorSink,
    detachedTaskRunner
  });
  t.after(async () => {
    await manager.dispose();
    await context.dispose();
  });

  await manager.start();
  const peer = makeDescriptor({
    meshName,
    rid: 'peer-remote',
    lifecycleGeneration: 3n,
    ownerId: 'owner-peer',
    leaseGeneration: 2n
  });
  const mockStore = {
    async listMeshNodes() {
      return { items: [peer] };
    },
    async readOwnerLease(ownerId) {
      return {
        kind: 'found',
        token: { ownerId, leaseGeneration: 2n },
        leaseExpiresAt: new Date(BASE_STORE_MS + LEASE_TTL_MS),
        storeNow: new Date(BASE_STORE_MS)
      };
    }
  };
  manager.configureLocationAutoConnect(
    {
      currentOwnerToken: { ownerId: 'owner-self', leaseGeneration: 1n },
      hasStoreTimeReached: () => false,
      directNews: () => ({}),
      confirmation: () => 0,
      peerReady: () => {},
      peerClosed: () => {},
      probeAcknowledged: () => {}
    },
    { locationStore: mockStore, ownerLeaseStore: mockStore },
    {}
  );

  const requestSources = manager.locationAutoConnect.requestSources;
  await requestSources.refreshLiveDescriptors(meshName);

  const node = manager.meshNode(meshName);
  let statusCalls = 0;
  const originalStatus = node.status.bind(node);
  node.status = () => {
    statusCalls += 1;
    return originalStatus();
  };

  const peerHex = encodeRoutingIdStorageHex(peer.rid);
  for (let i = 0; i < 10; i++) {
    const fence = requestSources.accept(meshName, peer.rid, peer.lifecycleGeneration, peerHex);
    assert.deepEqual(fence, {
      ownerId: peer.ownerId,
      leaseGeneration: peer.leaseGeneration,
      nodeRid: peer.rid,
      nodeGeneration: peer.lifecycleGeneration
    });
  }
  assert.equal(statusCalls, 0);
});
