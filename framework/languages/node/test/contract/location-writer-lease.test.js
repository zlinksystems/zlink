'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind, ZLinkLocationStoreRepository, ZLinkLocationWriteIntent, ZLinkLocationWriteStatus, ZLinkRouteKind } = require('../../packages/framework/dist/internal');
const { RoutingId } = require('@zlink-systems/zlink');
const {
  aggregateKey
} = require('../../packages/framework/dist/runtime/locations/aggregate-record');
const {
  aggregateDescriptor,
  aggregateRequest,
  createReadyUserSpot,
  userSpotReserveRequest
} = require('./helpers/location-aggregate-fixture');

const LEASE_TTL_MS = 60_000;
const leaseKey = (ownerId) => `owner-lease\0${ownerId}`;

/** One Store and the repositories of two hosts. The caller creates records on the target. */
async function twoHosts() {
  const store = createEmptyInMemoryLocationStoreForTesting();
  const host = async (name) => {
    const repository = new ZLinkLocationStoreRepository(store);
    const lease = await repository.claimOwnerLease(name, LEASE_TTL_MS);
    assert.equal(lease.kind, 'claimed');
    const target = {
      meshName: 'play',
      nodeRid: name,
      nodeLifecycleGeneration: 1n,
      owner: lease.token
    };
    assert.equal(
      (
        await repository.updateMeshNode(
          aggregateDescriptor(target, 4),
          ZLinkLocationWriteIntent.NewClaim
        )
      ).status,
      ZLinkLocationWriteStatus.Stored
    );
    return { name, repository, target };
  };
  return { store, caller: await host('caller'), target: await host('target') };
}

/** Another process emptied the Store, or the lease expired, and this host does not know it yet. */
const endLease = (store, { name }) =>
  store.write({
    conditions: [],
    mutations: [{ kind: 'delete', key: { value: leaseKey(name) } }]
  });

const createsRecord = ({ conditions, mutations }) =>
  mutations.some(
    ({ kind, key }) =>
      kind === 'put' &&
      conditions.some((held) => held.kind === 'missing' && held.key.value === key.value)
  );

/** The batches of `operation` that create a record, and which leases each one holds. */
async function submitted(t, store, operation) {
  const writes = t.mock.method(store, 'write');
  try {
    const result = await operation();
    const requests = writes.mock.calls.map((call) => call.arguments[0]).filter(createsRecord);
    return {
      result,
      created: requests.flatMap(({ mutations }) => mutations.map(({ key }) => key.value)),
      leases: requests.map((request) =>
        request.conditions
          .filter(({ kind, key }) => kind === 'value' && key.value.startsWith('owner-lease\0'))
          .map(({ key }) => key.value)
      )
    };
  } finally {
    writes.mock.restore();
  }
}

test('Reserve holds the lease of the requesting host and of the target', async (t) => {
  const { store, caller, target } = await twoHosts();
  const reserve = (host, spotId) => () =>
    host.repository.reserve(userSpotReserveRequest(spotId, target.target));

  const remote = await submitted(t, store, reserve(caller, 'remote'));
  assert.equal(remote.result.kind, 'reserved');
  assert.deepEqual(remote.leases, [[leaseKey('target'), leaseKey('caller')]]);
  // One lease is one key when the host creates on itself.
  const local = await submitted(t, store, reserve(target, 'local'));
  assert.equal(local.result.kind, 'reserved');
  assert.deepEqual(local.leases, [[leaseKey('target')]]);
});

test('Reserve writes nothing after the lease of the requesting host ended', async () => {
  const { store, caller, target } = await twoHosts();
  await endLease(store, caller);
  const request = userSpotReserveRequest('late', target.target);
  assert.equal((await caller.repository.reserve(request)).kind, 'conflict');
  const other = await target.repository.reserve(request);
  assert.equal(other.kind, 'reserved', 'the refused host left no record');
});

test('Reserve is refused in a repository that never claimed a lease', async () => {
  const { store, target } = await twoHosts();
  const reader = new ZLinkLocationStoreRepository(store);
  assert.equal(
    (await reader.reserve(userSpotReserveRequest('unclaimed', target.target))).kind,
    'conflict'
  );
});

test('a host that finds its claim after a lost reply creates records with it', async (t) => {
  const { store, target } = await twoHosts();
  const repository = new ZLinkLocationStoreRepository(store);
  const write = store.write.bind(store);
  const lost = t.mock.method(store, 'write', async (request, signal) => {
    await write(request, signal);
    throw new Error('claim reply lost');
  });
  await assert.rejects(repository.claimOwnerLease('late', LEASE_TTL_MS));
  lost.mock.restore();
  const found = await repository.readOwnerLease('late');
  assert.equal(found.kind, 'found');

  const reserve = () => repository.reserve(userSpotReserveRequest('after-loss', target.target));
  assert.equal((await reserve()).kind, 'conflict');
  await repository.confirmIsolation(found.token, { releaseWaitMs: 35_000, async close() {} });
  const reserved = await submitted(t, store, reserve);
  assert.equal(reserved.result.kind, 'reserved');
  assert.deepEqual(reserved.leases, [[leaseKey('target'), leaseKey('late')]]);
});

async function aggregate(hosts) {
  const { caller, target } = hosts;
  const spot = await createReadyUserSpot(caller.repository, 'moving', caller.target);
  return aggregateRequest(
    { value: 'dddddddd-dddd-4ddd-8ddd-dddddddddddd' },
    1n,
    [spot],
    target.target,
    ['moving']
  );
}

test('every batch that stages an aggregate holds the lease of the writing host', async (t) => {
  const hosts = await twoHosts();
  const { store, caller } = hosts;
  const request = await aggregate(hosts);
  const staged = await submitted(t, store, () => caller.repository.prepareAggregate(request));
  assert.equal(staged.result.kind, 'prepared');
  const root = aggregateKey(request);
  assert.ok(staged.created.includes(root.value));
  assert.ok(staged.leases.length > 1, 'the inventory is created before the aggregate record');
  for (const leases of staged.leases) assert.deepEqual(leases, [leaseKey('caller')]);
});

test('staging an aggregate writes nothing after the lease ended', async () => {
  const hosts = await twoHosts();
  const { store, caller } = hosts;
  const request = await aggregate(hosts);
  await endLease(store, caller);
  const rows = async () =>
    (await store.scan({ prefix: '', limit: 1000 })).value.items.map(({ key }) => key.value);
  const before = await rows();
  await assert.rejects(caller.repository.prepareAggregate(request), {
    kind: ZLinkFrameworkErrorKind.Unavailable
  });
  assert.deepEqual(await rows(), before);
});

test('a new route row holds the lease, and an existing row its version', async (t) => {
  const { store, caller } = await twoHosts();
  const route = {
    routeKind: ZLinkRouteKind.ActorSession,
    routeKey: 'actor-1',
    ownerNodeRid: RoutingId.from('caller'),
    ownerId: 'caller',
    generation: caller.target.owner.leaseGeneration,
    value: Buffer.from([1]),
    updatedAt: new Date(0)
  };
  const claim = (routeKey) => () =>
    caller.repository.updateRoute({ ...route, routeKey }, ZLinkLocationWriteIntent.NewClaim);
  const created = await submitted(t, store, claim('actor-1'));
  assert.equal(created.result.status, ZLinkLocationWriteStatus.Stored);
  assert.deepEqual(created.leases, [[leaseKey('caller')]]);

  await endLease(store, caller);
  assert.equal((await claim('actor-2')()).status, ZLinkLocationWriteStatus.RejectedConflict);
  assert.equal(
    await caller.repository.resolveRoute({
      routeKind: ZLinkRouteKind.ActorSession,
      routeKey: 'actor-2'
    }),
    undefined
  );
});
