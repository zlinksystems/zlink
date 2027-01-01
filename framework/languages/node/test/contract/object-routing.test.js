const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { CanonicalRelocationAuthorityFixture } = require('./fixtures/canonical-relocation-authority');
const {
  prepareZLinkRequestReply,
  identityRequestReply
} = require('../../packages/framework/dist/runtime/messaging/request-result');
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  ZLinkFrameworkInternalErrorKind
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { idleTime } = require('../helpers/fixed-rid-host-clock');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');

function relocationAuthorityPayload(payload) {
  return new CanonicalRelocationAuthorityFixture().publish(payload, {
    reference: 'relocation-root',
    checksumCrc32c: 7,
    aggregateId: '11111111-1111-4111-8111-111111111111',
    aggregateGeneration: 2n,
    targetOwnerId: 'owner-a',
    targetOwnerLeaseGeneration: 13n
  });
}

async function resolveReadyActorRoute(resolver, actorId) {
  const resolution = await resolver.resolveDirectActorRoute(actorId);
  assert.equal(resolution.kind, 'ready');
  return resolution.route;
}

test('service authority relocation rewrite replaces owner and target route', () => {
  const rewritten = internal.rewriteServiceAuthorityRoute(
    internal.encodeServiceInstanceAuthorityPayload({
      state: 'ready',
      stableType: 'Room',
      spotId: 'room-rewrite',
      ownerId: 'a',
      ownerLeaseGeneration: 2n,
      ownerMeshName: 'play',
      ownerNodeRid: 'node-a',
      ownerNodeGeneration: 3n
    }),
    { ownerId: 'target-owner-with-a-longer-id', leaseGeneration: 13n },
    { meshName: 'play-next', nodeRid: 'node-b', nodeGeneration: 17n }
  );
  const decoded = internal.decodeServiceReadySpotAuthority(rewritten);
  assert.equal(decoded.ownerId, 'target-owner-with-a-longer-id');
  assert.equal(decoded.ownerLeaseGeneration, 13n);
  assert.equal(decoded.ownerMeshName, 'play-next');
  assert.equal(decoded.ownerNodeRid, 'node-b');
  assert.equal(decoded.ownerNodeGeneration, 17n);
  assert.equal(decoded.spotId, 'room-rewrite');
});

function actorRow(actorId, nodeRid = 'node-a') {
  return {
    meshName: 'play',
    actorId,
    actorType: 'Player',
    actorRef: { nodeRid, actorId, objectGeneration: 1n },
    ownerNodeRid: nodeRid,
    ownerNodeGeneration: 1n,
    spotKind: framework.ZLinkSpotKind.Entry,
    spotId: `${nodeRid}-entry-test`,
    spotGeneration: 1n,
    membershipEpoch: 1n,
    ownerId: 'owner-a',
    leaseGeneration: 2n,
    updatedAt: new Date()
  };
}

function resolverFor(resolveActor, now) {
  const unused = () => {
    throw new Error('unexpected store operation');
  };
  return new internal.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: { readAuthority: unused },
      locationStore: { listMeshNodes: unused },
      peerStore: { listPeers: unused },
      spotStore: { resolveSpot: unused },
      actorStore: { resolveActor },
      routeStore: { resolveRoute: unused }
    },
    leaseTracker: {
      isOwnerTokenLive: async () => true,
      ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000
    },
    spotMeshNames: ['play'],
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: now
  });
}

test('direct Actor resolution caches only positive Ready routes and supports explicit invalidation', async () => {
  let now = 0;
  let reads = 0;
  let current = actorRow('actor-1');
  const resolver = resolverFor(
    async ({ actorId }) => {
      reads += 1;
      return actorId === current?.actorId ? current : undefined;
    },
    () => now
  );

  assert.equal(
    (await resolver.resolveActorRow({ meshName: '', actorId: 'actor-1' })).actorRef.nodeRid,
    'node-a'
  );
  current = actorRow('actor-1', 'node-b');
  assert.equal(
    (await resolver.resolveActorRow({ meshName: '', actorId: 'actor-1' })).actorRef.nodeRid,
    'node-a'
  );
  assert.equal(reads, 1);

  resolver.invalidateActorRoute('actor-1');
  assert.equal(
    (await resolver.resolveActorRow({ meshName: '', actorId: 'actor-1' })).actorRef.nodeRid,
    'node-b'
  );
  assert.equal(reads, 2);

  now = 15_000;
  current = actorRow('actor-1', 'node-c');
  assert.equal(
    (await resolver.resolveActorRow({ meshName: '', actorId: 'actor-1' })).actorRef.nodeRid,
    'node-c'
  );
  assert.equal(reads, 3);
});

test('direct Actor resolution does not negative-cache Missing results', async () => {
  let reads = 0;
  const resolver = resolverFor(
    async () => {
      reads += 1;
      return undefined;
    },
    () => 0
  );

  assert.equal(await resolver.resolveActorRow({ meshName: '', actorId: 'missing' }), undefined);
  assert.equal(await resolver.resolveActorRow({ meshName: '', actorId: 'missing' }), undefined);
  assert.equal(reads, 2);
});

test('authority-backed Spot resolution uses the same positive-only cache boundary', async () => {
  let reads = 0;
  const authority = {
    async readAuthority() {
      reads += 1;
      return {
        kind: 'snapshot',
        storeVersion: { value: '1' },
        payload: internal.encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'Room',
          spotId: 'room-1',
          ownerId: 'owner-a',
          ownerLeaseGeneration: 2n,
          ownerMeshName: 'play',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 3n
        }),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date()
      };
    }
  };
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
    authority,
    (meshName) => meshName,
    undefined,
    { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 },
    15_000,
    () => 0
  );

  assert.equal((await resolver.resolve('room-1')).targetNodeRid, 'node-a');
  assert.equal((await resolver.resolve('room-1')).authorityOwnerGeneration, 5n);
  assert.equal(reads, 1);
  resolver.invalidate('room-1');
  await resolver.resolve('room-1');
  assert.equal(reads, 2);
});

test('Ready Spot caching keeps the observed lease deadline until expiry', async () => {
  let now = 0;
  let leaseReads = 0;
  let reads = 0;
  const authority = {
    async readAuthority() {
      reads += 1;
      return {
        kind: 'snapshot',
        storeVersion: { value: '1' },
        payload: internal.encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'Room',
          spotId: 'room-1',
          ownerId: 'owner-a',
          ownerLeaseGeneration: 2n,
          ownerMeshName: 'play',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 3n
        }),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date()
      };
    }
  };
  const tracker = new internal.ZLinkOwnerLeaseTracker({
    monotonicNowMs: () => now,
    store: {
      async readOwnerLease() {
        leaseReads++;
        return {
          kind: 'found',
          token: { ownerId: 'owner-a', leaseGeneration: 2n },
          storeNow: new Date(now),
          leaseExpiresAt: new Date(100)
        };
      }
    }
  });
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
    authority,
    (meshName) => meshName,
    undefined,
    tracker,
    15_000,
    () => now
  );

  assert.equal((await resolver.resolve('room-1')).targetNodeRid, 'node-a');
  now = 90;
  assert.equal((await resolver.resolve('room-1')).authorityOwnerGeneration, 5n);
  assert.equal(reads, 1);
  assert.equal(leaseReads, 1);
  now = 100;
  await assert.rejects(() => resolver.resolve('room-1'), /owner lease is unavailable/);
  assert.equal(reads, 2);
  assert.equal(leaseReads, 2);
});

test('Ready Instance authority with an expired owner remains unavailable instead of missing', async () => {
  const authority = {
    async readAuthority() {
      return {
        kind: 'snapshot',
        storeVersion: { value: '1' },
        payload: relocationAuthorityPayload(
          internal.encodeServiceInstanceAuthorityPayload({
            state: 'ready',
            stableType: 'Room',
            spotId: 'room-owner-lost',
            ownerId: 'owner-a',
            ownerLeaseGeneration: 2n,
            ownerMeshName: 'play',
            ownerNodeRid: 'node-a',
            ownerNodeGeneration: 3n
          })
        ),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'instance_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date()
      };
    }
  };
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
    authority,
    (meshName) => meshName,
    undefined,
    { ownerTokenLeaseDeadlineMs: async () => -Infinity },
    15_000,
    () => 0
  );

  await assert.rejects(
    () => resolver.resolve('room-owner-lost'),
    (error) =>
      error.kind === framework.ZLinkFrameworkErrorKind.Unavailable &&
      internal.internalFrameworkErrorKind(error) === undefined
  );
});

test('Closing Spot authority retains the owner route without caching it as Ready', async () => {
  let reads = 0;
  const authority = {
    async readAuthority() {
      reads++;
      return {
        kind: 'snapshot',
        storeVersion: { value: 'closing-v1' },
        payload: internal.encodeServiceUserSpotAuthorityPayload({
          state: 'closing',
          stableType: 'Room',
          spotId: 'closing-room',
          ownerId: 'owner-a',
          ownerLeaseGeneration: 2n,
          ownerMeshName: 'play',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 3n
        }),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date()
      };
    }
  };
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
    authority,
    (meshName) => meshName,
    undefined,
    { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 },
    15_000,
    () => 0
  );
  assert.equal((await resolver.resolve('closing-room')).targetNodeRid, 'node-a');
  assert.equal((await resolver.resolve('closing-room')).targetSpotGeneration, 4n);
  assert.equal(reads, 2);
});

test('target owner maps absent direct Spot to NotFound', () => {
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/internal');
  const runtime = new ServiceStatefulRuntime({ setServiceIngress() {} }, 'node-a', 3n);
  const fence = {
    spot: { spotId: 'closing-room', generation: 4n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 5n,
    ownerLeaseGeneration: 2n,
    storeVersion: 'closing-v1'
  };
  assert.throws(
    () => runtime.validateDirectSpotFence(fence),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
});

test('cached Ready direct Spot route applies host admission before Spot Close seal', async () => {
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/internal');
  class Lookup {}
  let authorityState = 'ready';
  let routedCalls = 0;
  const admission = new internal.ZLinkRuntimeAdmissionGate();
  admission.register('play');
  const { ZLinkExecutionBarrier } = require('../../packages/framework/dist/runtime/execution');
  const barrier = new ZLinkExecutionBarrier();
  const authority = {
    async readAuthority() {
      if (authorityState === 'missing') return { kind: 'missing' };
      return {
        kind: 'snapshot',
        storeVersion: { value: 'v1' },
        payload: internal.encodeServiceUserSpotAuthorityPayload({
          state: authorityState,
          stableType: 'Room',
          spotId: 'room-direct',
          ownerId: 'owner-a',
          ownerLeaseGeneration: 2n,
          ownerMeshName: 'play',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 3n
        }),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date()
      };
    }
  };
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
    authority,
    (meshName) => meshName,
    undefined,
    { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 },
    15_000,
    () => 0
  );
  const owner = new ServiceStatefulRuntime({ setServiceIngress() {} }, 'node-a', 3n);
  owner.restoreUserSpotAuthority('room-direct', 'Room', 4n, 5n);
  const addressTransport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => resolver,
    routed: {
      async sendToSpot() {
        throw new Error('send is not used.');
      },
      requestToSpot(route) {
        return prepareZLinkRequestReply(
          (async () => {
            routedCalls++;
            const claim = admission.claim('play', 'direct Spot request');
            try {
              const spotClaim = await barrier.enter();
              spotClaim.release();
            } finally {
              claim.close();
            }
            owner.validateDirectSpotFence({
              spot: { spotId: String(route.spotId), generation: route.targetSpotGeneration },
              targetNodeRid: String(route.targetNodeRid),
              targetNodeGeneration: route.targetNodeGeneration,
              authorityOwnerGeneration: route.authorityOwnerGeneration,
              ownerLeaseGeneration: route.ownerLeaseGeneration,
              storeVersion: route.authorityStoreVersion
            });
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['play'],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 1_000
  });
  const request = () => addressTransport.requestToSpotAddress('room-direct', new Lookup(), {});
  await resolver.resolve('room-direct');
  const seal = barrier.seal('close');
  assert.equal(barrier.commit(seal), true);
  authorityState = 'closing';
  await assert.rejects(
    request,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  admission.close();
  await assert.rejects(
    request,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown
  );
  authorityState = 'creating';
  resolver.invalidate('room-direct');
  await assert.rejects(
    request,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  authorityState = 'missing';
  await assert.rejects(
    request,
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
  assert.equal(routedCalls, 2);
});

for (const [local, title] of [
  [false, 'owner ingress admits a direct request before the Close authority commit'],
  [true, 'local loopback Spot request admits before the Close authority commit']
]) {
  test(title, async (t) => {
    const { admitRawMeshPeer, rawMeshFixture, serviceNodeDescriptor } = require('./fixtures/raw-mesh-binding');
    const { ApplicationIngressRecordOwner } = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
    const { encodeSpotHeader } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
    const { serviceRecord } = require('./helpers/framework-record');
    const queue = new internal.ApplicationJobQueue(internal.resolveApplicationJobQueueConfiguration());
    const { runtime: raw } = rawMeshFixture({
      descriptor: serviceNodeDescriptor('node-a', { lifecycleGeneration: 3n }),
      applicationJobQueue: queue
    });
    const owner = new internal.ServiceStatefulRuntime(raw, 'node-a', 3n);
    t.after(() => {
      owner.close();
      raw.close();
    });
    const route = {
      spot: { spotId: 'close-race-room', generation: 4n },
      targetNodeRid: 'node-a',
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 5n,
      ownerLeaseGeneration: 2n,
      storeVersion: 'ready-v1'
    };
    owner.restoreUserSpotAuthority(route.spot.spotId, 'Room', 4n, 5n);
    owner.rememberSpotRoute(route);
    const payload = {
      packetName: 'Fixture',
      contentType: 'application/octet-stream',
      payload: Buffer.alloc(0)
    };
    if (local) {
      let admitted;
      const accepted = new Promise(resolve => { admitted = resolve; });
      const pending = owner.requestToSpot('caller', route, payload, 1000, admitted);
      await Promise.race([accepted, pending.promise.then(() => assert.fail('reply before admission'))]);
    } else {
      const parts = [
        encodeSpotHeader('spotRequest', 'caller', route, 1n, undefined, 0, payload),
        payload.payload
      ];
      const now = performance.now();
      const peer = serviceNodeDescriptor('node-b');
      const received = {
        sourceRid: peer.nodeRoutingId,
        sourceRoute: Buffer.from(peer.nodeRoutingId),
        routeGeneration: 1n,
        requestSeq: 1n,
        parts: serviceRecord(parts),
        close() {}
      };
      admitRawMeshPeer(raw, peer, received.routeGeneration, now);
      const applicationJobOwner = ApplicationIngressRecordOwner.create(
        queue, await queue.acquire(undefined, 'remote'), received, received.parts[0].length
      );
      try {
        const result = await raw.processReceived(received, now, applicationJobOwner);
        assert.equal(result, 'application');
      } finally {
        applicationJobOwner.close();
      }
    }
    const claim = raw.mailbox.tryClaim('application', 1, Number.MAX_SAFE_INTEGER);
    assert.ok(claim);
    try {
      assert.equal(claim.owner, 'spot:close-race-room');
      assert.equal(claim.records.length, 1);
      assert.equal(claim.records[0].stateful.receiveKind, internal.ReceiveKind.SpotRequest);
      claim.records[0].applicationJob.close();
    } finally {
      raw.mailbox.release(claim);
    }
    assert.equal(queue.snapshot().permitsInUse, 0n);
  });
}

test('authority Spot resolution does not re-cache a route invalidated during the read', async () => {
  let reads = 0;
  let nodeRid = 'node-a';
  let storeVersion = 'v1';
  let releaseRead;
  let signalReadStarted;
  const readStarted = new Promise((resolve) => {
    signalReadStarted = resolve;
  });
  const authority = {
    async readAuthority() {
      reads += 1;
      const readNodeRid = nodeRid;
      const readStoreVersion = storeVersion;
      if (reads === 1) {
        signalReadStarted();
        await new Promise((resolve) => {
          releaseRead = resolve;
        });
      }
      return {
        kind: 'snapshot',
        storeVersion: { value: readStoreVersion },
        payload: internal.encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'Room',
          spotId: 'room-epoch',
          ownerId: 'owner-a',
          ownerLeaseGeneration: 2n,
          ownerMeshName: 'play',
          ownerNodeRid: readNodeRid,
          ownerNodeGeneration: 3n
        }),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: readNodeRid },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date()
      };
    }
  };
  const resolver = new internal.ZLinkAuthoritySpotRouteResolver(
    authority,
    (meshName) => meshName,
    undefined,
    { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 },
    15_000,
    () => 0
  );

  const pending = resolver.resolve('room-epoch');
  await readStarted;
  resolver.invalidate('room-epoch');
  nodeRid = 'node-b';
  storeVersion = 'v2';
  releaseRead();

  assert.equal((await pending).targetNodeRid, 'node-a');
  assert.equal((await resolver.resolve('room-epoch')).targetNodeRid, 'node-b');
  assert.equal(reads, 2);
});

test('authority Actor route carries every fence and a changed StoreVersion invalidates it', async () => {
  let reads = 0;
  let storeVersion = 'v1';
  const authority = {
    async readAuthority() {
      reads += 1;
      return {
        kind: 'snapshot',
        storeVersion: { value: storeVersion },
        payload: relocationAuthorityPayload(
          internal.encodeActorAuthorityIdentity({
            actorType: 'Player',
            actor: { actorId: 'actor-1', nodeRid: 'node-a', objectGeneration: 7n },
            meshName: 'play',
            ownerNodeGeneration: 11n,
            owner: { ownerId: 'owner-a', leaseGeneration: 13n },
            spotId: 'entry-a',
            spotGeneration: 11n,
            spotKind: framework.ZLinkSpotKind.Entry
          })
        ),
        objectGeneration: 7n,
        authorityOwnerGeneration: 17n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 13n,
        allocation: {
          state: 'active',
          objectKind: 'actor',
          stableType: 'Player',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 11n,
          capacity: { actors: 1, spots: 0 }
        },
        storeNow: new Date()
      };
    }
  };
  const unused = () => {
    throw new Error('legacy object row must not be read');
  };
  const resolver = new internal.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: authority,
      locationStore: { listMeshNodes: unused },
      peerStore: { listPeers: unused },
      spotStore: { resolveSpot: unused },
      actorStore: { resolveActor: unused },
      routeStore: { resolveRoute: unused }
    },
    leaseTracker: { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => 0
  });

  const first = await resolveReadyActorRoute(resolver, 'actor-1');
  assert.equal(first.authorityStoreVersion, 'v1');
  assert.equal(first.authorityOwnerGeneration, 17n);
  assert.equal(first.ownerLeaseGeneration, 13n);
  await resolveReadyActorRoute(resolver, 'actor-1');
  assert.equal(reads, 1);

  storeVersion = 'v2';
  resolver.observeActorAuthorityVersion('actor-1', 'v2');
  assert.equal((await resolveReadyActorRoute(resolver, 'actor-1')).authorityStoreVersion, 'v2');
  assert.equal(reads, 2);
});

test('Actor routing projects canonical authority fences and reports unreadable payloads', async () => {
  let payload = Buffer.from('foreign-payload-codec-is-opaque');
  let reads = 0;
  const leases = [];
  const authority = {
    async readAuthority() {
      reads++;
      return {
        kind: 'snapshot',
        storeVersion: { value: 'foreign-v1' },
        payload,
        objectGeneration: 7n,
        authorityOwnerGeneration: 17n,
        ownerId: 'foreign-owner',
        ownerLeaseGeneration: 13n,
        allocation: {
          state: 'active',
          objectKind: 'actor',
          stableType: 'ForeignPlayer',
          descriptor: { meshName: 'foreign-play', rid: 'foreign-node' },
          descriptorLifecycleGeneration: 11n,
          capacity: { actors: 1, spots: 0 }
        },
        storeNow: new Date()
      };
    }
  };
  const unused = () => {
    throw new Error('legacy object row must not be read');
  };
  const resolver = new internal.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: authority,
      locationStore: { listMeshNodes: unused },
      peerStore: { listPeers: unused },
      spotStore: { resolveSpot: unused },
      actorStore: { resolveActor: unused },
      routeStore: { resolveRoute: unused }
    },
    leaseTracker: {
      async ownerTokenLeaseDeadlineMs(owner) {
        leases.push(owner);
        return performance.now() + 60_000;
      }
    },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => 0
  });

  await assert.rejects(resolver.resolveDirectActorRoute('foreign-actor'), {
    kind: framework.ZLinkFrameworkErrorKind.DataLost,
    message: /Stored Actor authority payload is invalid/
  });
  assert.equal(reads, 1);
  assert.deepEqual(leases, []);

  payload = internal.encodeActorAuthorityIdentity({
    actorType: 'ForeignPlayer',
    actor: {
      actorId: 'foreign-actor',
      objectGeneration: 7n,
      meshName: 'captured-play',
      nodeRid: 'captured-node'
    },
    meshName: 'captured-play',
    ownerNodeGeneration: 3n,
    owner: { ownerId: 'captured-owner', leaseGeneration: 2n },
    spotId: 'captured-entry',
    spotGeneration: 1n,
    spotKind: framework.ZLinkSpotKind.Entry
  });
  const route = await resolveReadyActorRoute(resolver, 'foreign-actor');
  assert.equal(route.actorType, 'ForeignPlayer');
  assert.equal(route.actorRef.actorId, 'foreign-actor');
  assert.equal(route.actorRef.objectGeneration, 7n);
  assert.equal(route.actorRef.meshName, 'foreign-play');
  assert.equal(route.actorRef.nodeRid, 'foreign-node');
  assert.equal(route.ownerNodeGeneration, 11n);
  assert.equal(route.authorityOwnerGeneration, 17n);
  assert.equal(route.ownerLeaseGeneration, 13n);
  assert.equal(route.authorityStoreVersion, 'foreign-v1');
  assert.deepEqual(await resolveReadyActorRoute(resolver, 'foreign-actor'), route);
  assert.equal(reads, 2);
  assert.deepEqual(leases, [{ ownerId: 'foreign-owner', leaseGeneration: 13n }]);
});

test('Message Follow invalidation deletes only the exact cached Actor route fence', async () => {
  let nodeRid = 'node-a';
  let nodeGeneration = 11n;
  let authorityOwnerGeneration = 17n;
  let ownerLeaseGeneration = 13n;
  const authority = {
    async readAuthority() {
      return {
        kind: 'snapshot',
        storeVersion: { value: `v-${authorityOwnerGeneration}` },
        payload: internal.encodeActorAuthorityIdentity({
          actorType: 'Player',
          actor: { actorId: 'actor-follow', nodeRid, objectGeneration: 7n },
          meshName: 'play',
          ownerNodeGeneration: nodeGeneration,
          owner: { ownerId: 'owner-a', leaseGeneration: ownerLeaseGeneration },
          spotId: 'entry-a',
          spotGeneration: nodeGeneration,
          spotKind: framework.ZLinkSpotKind.Entry
        }),
        objectGeneration: 7n,
        authorityOwnerGeneration,
        ownerId: 'owner-a',
        ownerLeaseGeneration,
        allocation: {
          state: 'active',
          objectKind: 'actor',
          stableType: 'Player',
          descriptor: { meshName: 'play', rid: nodeRid },
          descriptorLifecycleGeneration: nodeGeneration,
          capacity: { actors: 1, spots: 0 }
        },
        storeNow: new Date()
      };
    }
  };
  const unused = () => {
    throw new Error('unexpected legacy store access');
  };
  const resolver = new internal.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: authority,
      locationStore: { listMeshNodes: unused },
      peerStore: { listPeers: unused },
      spotStore: { resolveSpot: unused },
      actorStore: { resolveActor: unused },
      routeStore: { resolveRoute: unused }
    },
    leaseTracker: { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 },
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => 0
  });
  await resolveReadyActorRoute(resolver, 'actor-follow');

  nodeRid = 'node-b';
  nodeGeneration = 19n;
  authorityOwnerGeneration = 23n;
  ownerLeaseGeneration = 29n;
  assert.equal(
    resolver.invalidateActorRouteIfMatches({
      actorId: 'actor-follow',
      objectGeneration: 7n,
      targetNodeRid: 'node-stale-not-current',
      targetNodeGeneration: 11n,
      authorityOwnerGeneration: 17n,
      ownerLeaseGeneration: 13n
    }),
    false
  );
  assert.equal((await resolveReadyActorRoute(resolver, 'actor-follow')).actorRef.nodeRid, 'node-a');

  assert.equal(
    resolver.invalidateActorRouteIfMatches({
      actorId: 'actor-follow',
      objectGeneration: 7n,
      targetNodeRid: 'node-a',
      targetNodeGeneration: 11n,
      authorityOwnerGeneration: 17n,
      ownerLeaseGeneration: 13n
    }),
    true
  );
  assert.equal((await resolveReadyActorRoute(resolver, 'actor-follow')).actorRef.nodeRid, 'node-b');
});

test('stale Join invalidates only the Spot route fence it used', async () => {
  const {
    ZLinkAuthoritySpotRouteResolver
  } = require('../../packages/framework/dist/runtime/locations/resolvers');
  const {
    encodeServiceUserSpotAuthorityPayload
  } = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
  const spotId = 'table';
  const ownerId = 'owner';
  const targetNodeRid = 'node';
  const ownerLeaseGeneration = 3n;
  const snapshot = {
    kind: 'snapshot',
    objectGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerId,
    ownerLeaseGeneration,
    allocation: { state: 'active', descriptorLifecycleGeneration: 2n },
    storeVersion: { value: 'old-version' },
    payload: encodeServiceUserSpotAuthorityPayload({
      state: 'ready',
      stableType: 'Table',
      spotId,
      ownerId,
      ownerLeaseGeneration,
      ownerMeshName: 'play',
      ownerNodeRid: targetNodeRid,
      ownerNodeGeneration: 2n
    })
  };
  let current = snapshot;
  let reads = 0;
  const resolver = new ZLinkAuthoritySpotRouteResolver(
    {
      async readAuthority() {
        reads++;
        return current;
      }
    },
    (mesh) => mesh,
    undefined,
    {
      async ownerTokenLeaseDeadlineMs() {
        return 30_000;
      }
    },
    15_000,
    () => 0
  );

  const used = await resolver.resolve(spotId);
  current = { ...snapshot, storeVersion: { value: 'current-version' } };
  resolver.invalidateIfMatches?.({ ...used, authorityOwnerGeneration: 10n });
  assert.equal(await resolver.resolve(spotId), used);
  assert.equal(reads, 1);

  resolver.invalidateIfMatches?.(used);
  const replacement = await resolver.resolve(spotId);
  assert.equal(replacement.authorityStoreVersion, 'current-version');
  assert.equal(reads, 2);

  resolver.invalidateIfMatches?.(used);
  assert.equal(await resolver.resolve(spotId), replacement);
  assert.equal(reads, 2);
});

test('Session Actor relay route is the stored binding route rather than a per-message Store lookup', async () => {
  const bindings = new internal.ZLinkActorSessionBindingRegistry();
  const localBindings = [];
  const context = {
    bindLocal(actor, bindingToken) {
      localBindings.push({ actor, bindingToken });
    },
    unbindLocal() {}
  };
  const actor = {
    actorId: 'actor-1',
    ref: { actorId: 'actor-1', nodeRid: 'node-a', generation: 7n }
  };

  await bindings.bind(context, actor, 'binding-11');

  const route = await bindings.requireRoute('actor-1');
  assert.equal(route.context, context);
  assert.equal(route.actor.ref.nodeRid, 'node-a');
  assert.equal(route.bindingToken, 'binding-11');
  assert.deepEqual(localBindings, [{ actor, bindingToken: 'binding-11' }]);
});

test('Session owner replaces one stored Actor route without exposing a missing-route window', async () => {
  const bindings = new internal.ZLinkActorSessionBindingRegistry();
  const events = [];
  const oldActor = {
    actorId: 'actor-atomic',
    ref: { actorId: 'actor-atomic', nodeRid: 'node-old', generation: 9n }
  };
  const newActor = {
    actorId: 'actor-atomic',
    ref: { actorId: 'actor-atomic', nodeRid: 'node-new', generation: 9n }
  };
  const oldContext = {
    bindLocal() {},
    unbindLocal(actorId, token) {
      events.push(`old-unbind:${actorId}:${token}`);
    }
  };
  const newContext = {
    bindLocal(actor, token) {
      events.push(`new-bind:${actor.actorId}:${token}`);
    },
    unbindLocal() {}
  };

  await bindings.bind(oldContext, oldActor, 'binding-old');
  await bindings.bind(newContext, newActor, 'binding-new');

  assert.deepEqual(events, [
    'new-bind:actor-atomic:binding-new',
    'old-unbind:actor-atomic:binding-old'
  ]);
  assert.equal((await bindings.requireRoute(oldActor.actorId)).actor, newActor);
  await bindings.unbind(oldActor.actorId, oldContext, 'binding-old');
  assert.equal((await bindings.requireRoute(oldActor.actorId)).actor, newActor);
});

test('request reply preserves its reply correlation without resolving the requester object route', () => {
  const request = {
    kind: internal.ZLinkStreamMessageKind.Request,
    codec: internal.ZLinkStreamCodec.Json,
    flags:
      internal.ZLinkStreamHeaderFlags.HasRequestSeq | internal.ZLinkStreamHeaderFlags.HasMetadata,
    requestSeq: 731n,
    name: 'Lookup',
    metadata: new Map([['request-only', 'value']]),
    correlationId: 'reply-route-731',
    flowId: 'flow-731',
    flowOrigin: 'Inbound'
  };

  const reply = internal.createStreamReplyHeader(
    request,
    internal.ZLinkStreamMessageKind.Response,
    internal.ZLinkStreamCodec.Json,
    internal.ZLinkStreamHeaderFlags.HasRequestSeq,
    new Map()
  );

  assert.equal(reply.requestSeq, 731n);
  assert.equal(reply.correlationId, 'reply-route-731');
  assert.equal(reply.flowId, 'flow-731');
  assert.equal(reply.flowOrigin, 'Inbound');
  assert.equal(reply.metadata.has('request-only'), false);
});

test('a failed direct Spot operation does not refresh and resubmit to a fresh owner', async () => {
  class Notice {}
  let refreshCount = 0;
  let submitCount = 0;
  const handle = internal.createSpotHandle(
    'spot-1',
    {
      meshName: 'play',
      nodeRid: 'node-old',
      spotId: 'spot-1',
      spotKind: framework.ZLinkSpotKind.User
    },
    async () => {
      refreshCount += 1;
      return {
        meshName: 'play',
        nodeRid: 'node-new',
        spotId: 'spot-1',
        spotKind: framework.ZLinkSpotKind.User
      };
    }
  );

  const result = await internal.sendToSpotHandle(
    {
      async sendToSpot() {
        submitCount += 1;
        return { status: ZLinkSubmitStatus.TargetNotFound };
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('unexpected request');
          })(),
          identityRequestReply
        );
      }
    },
    handle,
    new Notice()
  );

  assert.equal(result.status, ZLinkSubmitStatus.TargetNotFound);
  assert.equal(submitCount, 1);
  assert.equal(refreshCount, 0);
});

test('a direct Spot handle request preserves a route disconnect without refreshing', async () => {
  class Lookup {}
  let refreshCount = 0;
  let requestCount = 0;
  const routeError = internal.createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RouteNotConnected,
    'SpotNode router request failed with result 109.'
  );
  const handle = internal.createSpotHandle(
    'spot-1',
    {
      meshName: 'play',
      nodeRid: 'node-a',
      spotId: 'spot-1',
      spotKind: framework.ZLinkSpotKind.User
    },
    async () => {
      refreshCount += 1;
      return {
        meshName: 'play',
        nodeRid: 'node-a',
        spotId: 'spot-1',
        spotKind: framework.ZLinkSpotKind.User
      };
    }
  );

  await assert.rejects(
    () =>
      internal.requestToSpotHandle(
        {
          async sendToSpot() {},
          requestToSpot() {
            return prepareZLinkRequestReply(
              (async () => {
                requestCount += 1;
                throw routeError;
              })(),
              identityRequestReply
            );
          }
        },
        handle,
        new Lookup()
      ),
    (error) => error === routeError && error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(requestCount, 1);
  assert.equal(refreshCount, 0);
});

test('Spot address requests preserve the original route failure after invalidation', async () => {
  class Lookup {}
  let invalidated = 0;
  const resolver = {
    async resolve() {
      return {
        routerChannelId: 'play',
        targetNodeRid: 'node-a',
        spotId: 'spot-1',
        spotKind: framework.ZLinkSpotKind.User
      };
    },
    invalidate() {
      invalidated += 1;
    }
  };
  const addressTransport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => resolver,
    routed: {
      async sendToSpot() {},
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw internal.createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RouteNotConnected,
              'MeshNode request failed with result 109.'
            );
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => [],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 1_000
  });

  await assert.rejects(
    () =>
      addressTransport.requestToSpotAddress('spot-1', new Lookup(), {
        instanceSpot: false
      }),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(invalidated, 1);
});

// Failover policy §4.4: only the owner's pre-admission owner-fence refusal
// (SpotMoving) lets an Instance intent request follow current authority.
// Missing activates a new incarnation; Ready sends to its current owner.
for (const terminalKind of ['SpotMoving', 'RequestTargetNotFound']) {
  for (const instanceIntent of [true, false]) {
    for (const nextAuthority of ['changed', 'missing', 'unchanged']) {
      const rereads = instanceIntent && terminalKind === 'SpotMoving';
      const reactivates = rereads && nextAuthority === 'missing';
      test(`Instance Spot ${terminalKind} from a cached Ready route ${
        rereads ? 'follows current authority' : 'keeps the first terminal'
      } when authority becomes ${nextAuthority} (instanceIntent=${instanceIntent})`, async () => {
        class Lookup {}
        const route = {
          routerChannelId: 'play',
          targetNodeRid: 'node-a',
          spotId: 'spot-1',
          spotKind: framework.ZLinkSpotKind.Instance,
          stableType: 'chat-room',
          targetSpotGeneration: 1n,
          targetNodeGeneration: 1n
        };
        const terminal = internal.createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind[terminalKind],
          'stale instance owner fence'
        );
        let resolves = 0;
        let requests = 0;
        let invalidated = 0;
        let coldSubmits = 0;
        let replyParts;
        const transport = new internal.ZLinkHostSpotAddressTransport({
          resolver: () => ({
            async resolve() {
              resolves += 1;
              if (invalidated === 0 || nextAuthority === 'unchanged') return route;
              if (nextAuthority === 'changed') return { ...route, targetNodeRid: 'node-b' };
              throw internal.createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
                'authority released by Close'
              );
            },
            invalidate() {
              invalidated += 1;
            }
          }),
          routed: {
            async sendToSpot() {
              throw new Error('Unexpected send.');
            },
            requestToSpot() {
              return prepareZLinkRequestReply(
                (async () => {
                  requests += 1;
                  if (requests === 1 || !rereads) throw terminal;
                  return { activated: false };
                })(),
                identityRequestReply
              );
            }
          },
          meshNames: () => ['play'],
          meshNode: () => ({
            instanceSpotPlacementTypes: () => ['chat-room'],
            selectObjectPlacement: () => ({
              kind: 'selected',
              target: {
                targetNodeRid: 'node-b',
                targetNodeGeneration: 2n,
                descriptorVersion: '2'
              }
            }),
            requestToMissingInstanceSpot(_target, encoded) {
              coldSubmits += 1;
              replyParts = channelEnvelope
                .encodeChannelReplyParts(
                  channelEnvelope.decodeChannelEnvelope(encoded.map(ZLinkBufferMessage.from))
                    .header,
                  { activated: true }
                )
                .map(ZLinkBufferMessage.from);
              return { high: 1n, low: 1n };
            }
          }),
          completions: () => ({
            async submit(operation) {
              operation();
              return { terminalResult: 0, failureCode: 0, parts: replyParts };
            }
          }),
          defaultRequestTimeoutMs: 1_000
        });
        const call = () =>
          transport.requestToSpotAddress('spot-1', new Lookup(), {
            instanceSpot: instanceIntent,
            instanceSpotType: 'chat-room'
          });
        if (reactivates) {
          assert.deepEqual(await call(), { activated: true });
        } else if (rereads) {
          assert.deepEqual(await call(), { activated: false });
        } else {
          await assert.rejects(call, (error) => error === terminal);
        }
        assert.equal(resolves, rereads ? 2 : 1);
        assert.equal(requests, rereads && !reactivates ? 2 : 1);
        assert.equal(invalidated, 1);
        assert.equal(coldSubmits, reactivates ? 1 : 0);
      });
    }
  }
}

test('Missing Instance synchronous rejection is preserved without a second submission', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => ++now);
  t.after(() => t.mock.restoreAll());
  class Lookup {}
  const terminal = internal.createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
    'native rejection'
  );
  let resolves = 0;
  let invalidated = 0;
  let selections = 0;
  let submits = 0;
  const transport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        resolves += 1;
        throw internal.createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'missing instance'
        );
      },
      invalidate() {
        invalidated += 1;
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Unexpected send.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('Unexpected existing route request.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['play'],
    meshNode: () => ({
      instanceSpotPlacementTypes: () => ['chat-room'],
      selectObjectPlacement() {
        selections += 1;
        return {
          kind: 'selected',
          target: {
            targetNodeRid: 'node-a',
            targetNodeGeneration: 1n,
            descriptorVersion: '1'
          }
        };
      },
      requestToMissingInstanceSpot() {
        submits += 1;
        throw terminal;
      }
    }),
    completions: () => ({
      submit(operation) {
        return operation();
      }
    }),
    defaultRequestTimeoutMs: 100
  });
  await assert.rejects(
    () =>
      transport.requestToSpotAddress('spot-1', new Lookup(), {
        instanceSpot: true,
        instanceSpotType: 'chat-room'
      }),
    (error) => error === terminal
  );
  assert.equal(resolves, 1);
  assert.equal(selections, 1);
  assert.equal(submits, 1);
  assert.equal(invalidated, 0);
});

test('Missing Instance terminal NotFound is not resubmitted after completion', async () => {
  class Lookup {}
  const freshRoute = {
    routerChannelId: 'play',
    targetNodeRid: 'node-b',
    spotId: 'spot-1',
    spotKind: framework.ZLinkSpotKind.Instance,
    stableType: 'chat-room',
    targetSpotGeneration: 2n,
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 2n,
    targetOwnerId: 'owner-b',
    ownerLeaseGeneration: 2n,
    authorityStoreVersion: 'v2'
  };
  let invalidated = 0;
  let missingRequests = 0;
  const addressTransport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        if (invalidated === 0) {
          throw internal.createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
            'missing instance'
          );
        }
        return freshRoute;
      },
      invalidate() {
        invalidated += 1;
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('send is not used by this test.');
      },
      requestToSpot(route) {
        return prepareZLinkRequestReply(
          (async () => {
            assert.equal(route, freshRoute);
            return { route: route.targetNodeRid };
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['play'],
    meshNode: () => ({
      instanceSpotPlacementTypes: () => ['chat-room'],
      selectObjectPlacement: () => ({
        kind: 'selected',
        target: {
          targetNodeRid: 'node-a',
          targetNodeGeneration: 1n,
          descriptorVersion: '1'
        }
      }),
      requestToMissingInstanceSpot: () => {
        missingRequests += 1;
        return { high: 1n, low: BigInt(missingRequests) };
      }
    }),
    completions: () => ({
      async submit(operation) {
        operation();
        return {
          terminalResult: 102,
          failureCode: code.actorLocationStale,
          operationKind: 0,
          kindData: null,
          parts: []
        };
      }
    }),
    defaultRequestTimeoutMs: 1_000
  });

  await assert.rejects(
    () =>
      addressTransport.requestToSpotAddress('spot-1', new Lookup(), {
        instanceSpot: true,
        instanceSpotType: 'chat-room'
      }),
    /Instance Spot request failed with result 102/
  );
  assert.equal(invalidated, 0);
  assert.equal(missingRequests, 1);
});

test('Ready Instance owner loss does not enter cold activation', async () => {
  class Lookup {}
  let coldActivations = 0;
  const addressTransport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        throw new framework.ZLinkFrameworkException(
          framework.ZLinkFrameworkErrorKind.Unavailable,
          'Ready authority owner lease is unavailable.'
        );
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Ready route must not be used.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('Ready route must not be used.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['play'],
    meshNode: () => ({
      instanceSpotPlacementTypes: () => ['chat-room'],
      selectObjectPlacement: () => ({
        kind: 'selected',
        target: {
          targetNodeRid: 'node-b',
          targetNodeGeneration: 2n,
          descriptorVersion: '2'
        }
      }),
      requestToMissingInstanceSpot: () => {
        coldActivations += 1;
        return { high: 1n, low: 1n };
      }
    }),
    completions: () => undefined,
    defaultRequestTimeoutMs: 1_000
  });

  await assert.rejects(
    () =>
      addressTransport.requestToSpotAddress('spot-owner-lost', new Lookup(), {
        instanceSpot: true,
        instanceSpotType: 'chat-room'
      }),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(coldActivations, 0);
});

test('Spot send route resolution has no time limit and submits once when authority becomes ready', async (t) => {
  const passTime = idleTime(t);
  let resolveAuthority;
  let submits = 0;
  const authorityRead = new Promise((resolve) => {
    resolveAuthority = resolve;
  });
  const addressTransport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        await authorityRead;
        return {
          routerChannelId: 'play',
          targetNodeRid: 'node-a',
          spotId: 'spot-1',
          spotKind: framework.ZLinkSpotKind.User
        };
      }
    }),
    routed: {
      async sendToSpot(_target, _message, options) {
        assert.equal(options.timeoutMs, undefined);
        assert.equal(options.signal, undefined);
        submits += 1;
        return { status: ZLinkSubmitStatus.Submitted };
      }
    },
    meshNames: () => [],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 20
  });
  let completed = false;
  const pending = addressTransport
    .sendToSpotAddress('spot-1', { value: 1 }, { instanceSpot: false })
    .finally(() => {
      completed = true;
    });
  await passTime(3100);
  assert.equal(completed, false);
  assert.equal(submits, 0);
  resolveAuthority();
  assert.deepEqual(await pending, { status: ZLinkSubmitStatus.Submitted });
  assert.equal(submits, 1);
});

test('Missing Instance send directly awaits binding admission and submits once', async () => {
  class Notice {}
  let sendAttempts = 0;
  const node = {
    instanceSpotPlacementTypes() {
      return ['chat-room'];
    },
    selectObjectPlacement() {
      return {
        kind: 'selected',
        target: {
          targetNodeRid: 'node-b',
          targetNodeGeneration: 7n,
          descriptorVersion: '11'
        }
      };
    },
    async sendToMissingInstanceSpot() {
      sendAttempts += 1;
      return 0;
    }
  };
  const addressTransport = new internal.ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        throw internal.createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'missing'
        );
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Ready route must not be used.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('Ready route must not be used.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['play'],
    meshNode: () => node,
    completions: () => undefined,
    defaultRequestTimeoutMs: 100
  });

  assert.deepEqual(
    await addressTransport.sendToSpotAddress('instance-1', new Notice(), {
      instanceSpot: true,
      instanceSpotType: 'chat-room',
      initialMeshName: 'play'
    }),
    { status: ZLinkSubmitStatus.Submitted }
  );
  assert.equal(sendAttempts, 1);
});

test('old route disconnect preserves the terminal seal after a successor binding', async () => {
  const bindings = new internal.ZLinkActorSessionBindingRegistry();
  const actor = {
    actorId: 'actor-reconnect',
    ref: {
      actorId: 'actor-reconnect',
      nodeRid: 'node-a',
      objectGeneration: 1n,
      bindingGeneration: 1n
    }
  };
  const oldContext = {
    routingId: 'session-old',
    bindLocal() {},
    unbindLocal() {}
  };

  await bindings.bind(oldContext, actor, 'binding-old');

  const fence = { objectGeneration: 1n, bindingGeneration: 1n };
  const claim = {
    actorId: 'actor-reconnect',
    actorGeneration: 1n,
    bindingGeneration: 1n,
    sessionIdentity: 'session-old',
    actorNodeRid: 'node-a',
    actorNodeGeneration: 1n,
    sealId: 'seal-1'
  };

  // seal -> apply(commit) -> terminal: the seal reaches the bounded terminal
  // retention (spec 48 §137) that a late same-seal relay is meant to find.
  await bindings.sealRelocation(claim, fence);
  await bindings.applyRelocation('actor-reconnect', 'seal-1', 'fingerprint-1', async () => {});
  await bindings.observeRelocationTerminal('actor-reconnect', 'seal-1', 'fingerprint-1');
  assert.equal((await bindings.relocationSnapshot('actor-reconnect', 'seal-1'))?.phase, 'terminal');

  // Old physical connection disconnects (unbind). This must retire only
  // what that exact route owns; it owns nothing open any more (the seal is
  // already terminal), so the terminal retention must survive.
  await bindings.unbind('actor-reconnect', oldContext, 'binding-old');
  assert.equal(
    (await bindings.relocationSnapshot('actor-reconnect', 'seal-1'))?.phase,
    'terminal',
    'unbind must not erase an already-terminal relocation seal it does not own'
  );

  // New physical connection (successor route) binds.
  const newContext = {
    routingId: 'session-new',
    bindLocal() {},
    unbindLocal() {}
  };
  await bindings.bind(newContext, actor, 'binding-new');

  await bindings.requireCurrentToken('actor-reconnect', 'binding-new');
  assert.equal((await bindings.relocationSnapshot('actor-reconnect', 'seal-1'))?.phase, 'terminal');
});

test('unbind does not retire a still-open relocation seal whose Session identity differs from the route being unbound', async () => {
  const bindings = new internal.ZLinkActorSessionBindingRegistry();
  const actor = {
    actorId: 'actor-foreign-seal',
    ref: {
      actorId: 'actor-foreign-seal',
      nodeRid: 'node-a',
      objectGeneration: 1n,
      bindingGeneration: 1n
    }
  };
  const context = {
    routingId: 'session-old',
    bindLocal() {},
    unbindLocal() {}
  };
  await bindings.bind(context, actor, 'binding-old');

  // The active seal's own Session identity does not match the currently
  // bound route's identity (e.g. a relocation source proof recorded under a
  // different Session than the one about to disconnect).
  const fence = { objectGeneration: 1n, bindingGeneration: 1n };
  const claim = {
    actorId: 'actor-foreign-seal',
    actorGeneration: 1n,
    bindingGeneration: 1n,
    sessionIdentity: 'session-different-owner',
    actorNodeRid: 'node-a',
    actorNodeGeneration: 1n,
    sealId: 'seal-foreign'
  };
  await bindings.sealRelocation(claim, fence);
  assert.equal(
    (await bindings.relocationSnapshot('actor-foreign-seal', 'seal-foreign'))?.phase,
    'sealed'
  );

  await bindings.unbind('actor-foreign-seal', context, 'binding-old');

  assert.equal(
    (await bindings.relocationSnapshot('actor-foreign-seal', 'seal-foreign'))?.phase,
    'sealed',
    'a route must not retire a relocation seal whose Session identity differs from its own'
  );
});

test('cached sendToSpot and requestToSpot make zero Location Store calls on route cache hit (primary and fallback resolvers)', async () => {
  const {
    ZLinkStoreLocationResolvers,
    ZLinkLocationSpotRouteResolver,
    ZLinkAuthoritySpotRouteResolver
  } = require('../../packages/framework/dist/runtime/locations/resolvers');

  // 1. Fallback path: ZLinkLocationSpotRouteResolver
  let resolveSpotCalls = 0;
  let listMeshNodesCalls = 0;
  let ownerLeaseReads = 0;
  let now = 1_000;
  const spotStore = {
    async resolveSpot(query) {
      resolveSpotCalls += 1;
      return {
        meshName: query.meshName,
        spotId: query.spotId,
        spotKind: framework.ZLinkSpotKind.User,
        ownerNodeRid: 'node-a',
        ownerNodeGeneration: 3n,
        spotGeneration: 4n,
        ownerId: 'owner-a',
        leaseGeneration: 2n
      };
    }
  };
  const locationStore = {
    async listMeshNodes(meshName) {
      listMeshNodesCalls += 1;
      return {
        items: [
          {
            meshName,
            rid: 'node-a',
            lifecycleGeneration: 3n,
            state: framework.ZLinkFrameworkRuntimeState.Serving
          }
        ]
      };
    }
  };
  const leaseTracker = new internal.ZLinkOwnerLeaseTracker({
    monotonicNowMs: () => now,
    store: {
      async readOwnerLease() {
        ownerLeaseReads += 1;
        return {
          kind: 'found',
          token: { ownerId: 'owner-a', leaseGeneration: 2n },
          storeNow: new Date(now),
          leaseExpiresAt: new Date(now + 60_000)
        };
      }
    }
  });

  const rows = new ZLinkStoreLocationResolvers({
    stores: { locationStore, spotStore },
    leaseTracker,
    routeCacheMaxAgeMs: 15_000,
    monotonicNowMs: () => now
  });
  const fallbackResolver = new ZLinkLocationSpotRouteResolver(rows, ['play'], (mesh) => mesh);

  let sendCount = 0;
  let requestCount = 0;
  const makeTransport = (resolver) =>
    new internal.ZLinkHostSpotAddressTransport({
      resolver: () => resolver,
      routed: {
        async sendToSpot() {
          sendCount += 1;
          return { status: ZLinkSubmitStatus.Ok };
        },
        requestToSpot() {
          requestCount += 1;
          return prepareZLinkRequestReply(Promise.resolve({ ok: true }), identityRequestReply);
        }
      },
      meshNames: () => ['play'],
      meshNode: () => undefined,
      completions: () => undefined,
      defaultRequestTimeoutMs: 1_000
    });

  const fallbackTransport = makeTransport(fallbackResolver);
  // Cold cache miss: Spot row + owner lease lookup only, never listMeshNodes.
  await fallbackTransport.sendToSpotAddress('spot-cached-1', { seq: 1 }, { instanceSpot: false });
  assert.equal(sendCount, 1);
  assert.equal(resolveSpotCalls, 1);
  assert.equal(ownerLeaseReads, 1);
  assert.equal(listMeshNodesCalls, 0);

  // Subsequent cache hits within routeCacheMaxAgeMs must make 0 Store calls.
  now = 2_000;
  await fallbackTransport.sendToSpotAddress('spot-cached-1', { seq: 2 }, { instanceSpot: false });
  const fallbackReply = await fallbackTransport.requestToSpotAddress(
    'spot-cached-1',
    { seq: 3 },
    { instanceSpot: false }
  );
  assert.deepEqual(fallbackReply, { ok: true });
  assert.equal(sendCount, 2);
  assert.equal(requestCount, 1);
  assert.equal(resolveSpotCalls, 1);
  assert.equal(ownerLeaseReads, 1);
  assert.equal(listMeshNodesCalls, 0);

  // 2. Primary host path: ZLinkAuthoritySpotRouteResolver
  let authorityReads = 0;
  let authorityLeaseReads = 0;
  let authNow = 1_000;
  const authorityStore = {
    async readAuthority() {
      authorityReads += 1;
      return {
        kind: 'snapshot',
        storeVersion: { value: '1' },
        payload: internal.encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'Room',
          spotId: 'spot-auth-1',
          ownerId: 'owner-a',
          ownerLeaseGeneration: 2n,
          ownerMeshName: 'play',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 3n
        }),
        objectGeneration: 4n,
        authorityOwnerGeneration: 5n,
        ownerId: 'owner-a',
        ownerLeaseGeneration: 2n,
        allocation: {
          state: 'active',
          objectKind: 'user_spot',
          stableType: 'Room',
          descriptor: { meshName: 'play', nodeRid: 'node-a' },
          descriptorLifecycleGeneration: 3n,
          capacity: { actors: 0, spots: 1 }
        },
        storeNow: new Date(authNow)
      };
    }
  };
  const authorityLeaseTracker = new internal.ZLinkOwnerLeaseTracker({
    monotonicNowMs: () => authNow,
    store: {
      async readOwnerLease() {
        authorityLeaseReads += 1;
        return {
          kind: 'found',
          token: { ownerId: 'owner-a', leaseGeneration: 2n },
          storeNow: new Date(authNow),
          leaseExpiresAt: new Date(authNow + 60_000)
        };
      }
    }
  });
  const authorityResolver = new ZLinkAuthoritySpotRouteResolver(
    authorityStore,
    (mesh) => mesh,
    fallbackResolver,
    authorityLeaseTracker,
    15_000,
    () => authNow
  );
  const authorityTransport = makeTransport(authorityResolver);

  // Cold cache miss: authority read + owner lease read only (no listMeshNodes).
  await authorityTransport.sendToSpotAddress('spot-auth-1', { seq: 1 }, { instanceSpot: false });
  assert.equal(sendCount, 3);
  assert.equal(authorityReads, 1);
  assert.equal(authorityLeaseReads, 1);
  assert.equal(listMeshNodesCalls, 0);

  // Subsequent cache hits within routeCacheMaxAgeMs must make 0 Store calls.
  authNow = 2_000;
  await authorityTransport.sendToSpotAddress('spot-auth-1', { seq: 2 }, { instanceSpot: false });
  const authReply = await authorityTransport.requestToSpotAddress(
    'spot-auth-1',
    { seq: 3 },
    { instanceSpot: false }
  );
  assert.deepEqual(authReply, { ok: true });
  assert.equal(sendCount, 4);
  assert.equal(requestCount, 2);
  assert.equal(authorityReads, 1);
  assert.equal(authorityLeaseReads, 1);
  assert.equal(listMeshNodesCalls, 0);
});
