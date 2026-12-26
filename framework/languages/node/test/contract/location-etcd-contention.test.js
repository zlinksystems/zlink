const assert = require('node:assert/strict');
const test = require('node:test');
const { RoutingId } = require('@zlink-systems/zlink');
const {
  ZLinkLocationStoreRepository,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} = require('../../packages/framework/dist/internal');
const {
  aggregateDescriptor,
  actorAuthorityPayload
} = require('./helpers/location-aggregate-fixture');
const { etcdFixture } = require('./helpers/redis-etcd-fixture');
const {
  distinctActorCreations: fixture
} = require('../../../../runtime/conformance/location-contention-v1.json');

function actorRequest(target, index) {
  const globalId = fixture.actorIdPrefix + index;
  return {
    key: { kind: 'actor', globalId },
    intent: { stableType: fixture.actorType, requestBytes: Buffer.alloc(1, 1) },
    target,
    capacity: { actors: 1, spots: 0 },
    creatingPayload: actorAuthorityPayload(globalId, target, 'creating', fixture.actorType)
  };
}

function transition(request, reservation) {
  return {
    key: request.key,
    target: request.target,
    reservationId: reservation.reservationId,
    expectedStoreVersion: reservation.creating.storeVersion.value
  };
}

function capacityKey(state) {
  return {
    value: `zlink:v12:capacity\0${fixture.mesh}\0${Buffer.from('contention-node').toString('hex')}\0actors\0${state}`
  };
}

async function counter(store, key) {
  const read = await store.read(key);
  return read.kind === 'missing' ? '0' : Buffer.from(read.value.bytes).toString();
}

for (const [scenario, { actorLimit, expectedReservationConditions }] of Object.entries(
  fixture.cases
)) {
  test(`fresh etcd Store creates ${fixture.actorCount} distinct Actors (${scenario})`, async (t) => {
    const setupStart = performance.now();
    const etcd = await etcdFixture(t);
    if (etcd === undefined) return;
    const store = etcd.location;
    const counts = { reads: 0, floorReads: 0, writes: 0, conflicts: 0, sumAtMost: 0 };
    let measuring = false;
    const repository = new ZLinkLocationStoreRepository({
      async read(key, signal) {
        if (measuring) {
          if (key.value === 'zlink:v12:generation-floor') counts.floorReads += 1;
          else counts.reads += 1;
        }
        return store.read(key, signal);
      },
      scan: (request, signal) => store.scan(request, signal),
      async write(request, signal) {
        const authority = request.mutations.some((m) => m.key.value.startsWith('authority\0'));
        if (measuring && authority) {
          counts.writes += 1;
          counts.sumAtMost += request.conditions.filter((c) => c.kind === 'sumAtMost').length;
        }
        const result = await store.write(request, signal);
        if (measuring && authority && result.kind === 'conflict') counts.conflicts += 1;
        return result;
      }
    });
    const lease = await repository.claimOwnerLease('contention-owner', 60_000);
    assert.equal(lease.kind, 'claimed');
    const target = {
      meshName: fixture.mesh,
      nodeRid: RoutingId.from('contention-node'),
      nodeLifecycleGeneration: 1n,
      owner: lease.token
    };
    const descriptor = aggregateDescriptor(target, 0);
    descriptor.populationCapacity.actors.limit = actorLimit;
    descriptor.objectCapabilities = [
      {
        objectKind: 'actor',
        stableType: fixture.actorType,
        policy: 'disabled',
        hasSnapshotAdapter: false,
        limit: actorLimit
      }
    ];
    assert.equal(
      (await repository.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim)).status,
      ZLinkLocationWriteStatus.Stored
    );

    const setupMs = Math.round(performance.now() - setupStart);
    const deadline = BigInt(Date.now() + 30_000);
    const creationStart = performance.now();
    measuring = true;
    const generations = await Promise.all(
      Array.from({ length: fixture.actorCount }, async (_, index) => {
        const request = actorRequest(target, index);
        const reserved = await repository.reserve(request, undefined, deadline);
        assert.equal(reserved.kind, 'reserved');
        const completed = await repository.completeCreation({
          ...transition(request, reserved),
          completion: {
            kind: 'created',
            readyPayload: actorAuthorityPayload(
              request.key.globalId,
              target,
              'ready',
              fixture.actorType
            ),
            terminal: {
              operation: {
                sourceNodeRid: target.nodeRid,
                sourceNodeGeneration: target.nodeLifecycleGeneration,
                operationId: { high: BigInt(index + 1), low: 1n }
              },
              terminalEnvelope: Buffer.from('terminal'),
              operationDeadline: new Date(Number(deadline))
            }
          }
        });
        assert.equal(completed.kind, 'created');
        return reserved.creating.objectGeneration;
      })
    );
    const creationMs = Math.round(performance.now() - creationStart);
    measuring = false;
    t.diagnostic(JSON.stringify({ created: generations.length, setupMs, creationMs, ...counts }));
    assert.equal(generations.length, fixture.expected.createdActors);
    assert.equal(counts.conflicts, fixture.expected.writeConflicts);
    assert.equal(counts.writes, fixture.actorCount * fixture.expected.authorityWritesPerActor);
    assert.equal(counts.sumAtMost, expectedReservationConditions);
    assert.equal(counts.floorReads, 1);
    assert.ok(counts.reads <= 1800, `Store reads: ${counts.reads}`);
    for (const generation of generations) {
      assert.equal(generation, BigInt(fixture.expected.objectGeneration));
    }
    assert.equal(
      await counter(store, capacityKey('active')),
      String(fixture.expected.activeActorSlots)
    );
    assert.equal(
      await counter(store, capacityKey('pending')),
      String(fixture.expected.pendingActorSlots)
    );
    if (actorLimit !== 0) {
      const overflow = await repository.reserve(
        actorRequest(target, fixture.actorCount),
        undefined,
        deadline
      );
      assert.equal(overflow.kind, 'placementCapacityExhausted');
      const overflowId = fixture.actorIdPrefix + fixture.actorCount;
      for (const value of [
        `authority\0actor\0${overflowId}`,
        `zlink:v12:object-counter\0actor\0${overflowId}`,
        `zlink:v12:authority-owner-counter\0actor\0${overflowId}`
      ]) {
        assert.equal((await store.read({ value })).kind, 'missing');
      }
      assert.equal(
        await counter(store, capacityKey('active')),
        String(fixture.expected.activeActorSlots)
      );
      assert.equal(await counter(store, capacityKey('pending')), '0');
    }
  });
}
