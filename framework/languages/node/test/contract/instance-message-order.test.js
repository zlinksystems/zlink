'use strict';
// Location runtime §7.1, Spot messaging §4.1: messages of one Instance Spot run in arrival order,
// also when they arrive while the Spot is made.
const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');

const SOURCE = { rid: 'source', generation: 5n };
const TARGET = { rid: 'target', generation: 7n };
const PLACEMENT = {
  targetNodeRid: TARGET.rid,
  targetNodeGeneration: TARGET.generation,
  targetSpotId: 'room',
  stableType: 'Room',
  targetMeshName: 'mesh',
  descriptorVersion: '1'
};
const ROUTE = {
  targetNodeRid: TARGET.rid,
  targetNodeGeneration: TARGET.generation,
  targetSpotId: 'room',
  objectGeneration: 3n,
  authorityOwnerGeneration: 4n,
  ownerId: 'owner',
  leaseGeneration: 1n,
  storeVersion: 'ready'
};

const RECORD_BYTES = 50;
/** Execution §2: 4 KiB and twice the bytes of the record. */
const JOB_MEMORY_BYTES = 4096 + 2 * RECORD_BYTES;

/** One target node. `store` holds the Store calls that a test names. */
function fixture(t) {
  const queued = [];
  const jobs = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let ingress;
  let committed = false;
  const store = { heldReads: undefined, heldCommit: undefined };
  const runtime = new ServiceStatefulRuntime(
    {
      peerLifecycleGeneration: () => SOURCE.generation,
      topology: { peer: () => ({ descriptor: { lifecycleGeneration: SOURCE.generation } }) },
      setServiceIngress(handler) {
        ingress = handler;
      },
      mailbox: {
        tryEnqueue(record) {
          queued.push(record);
          return true;
        }
      }
    },
    TARGET.rid,
    TARGET.generation
  );
  const finishAll = () => {
    for (const record of queued.splice(0)) record.applicationJob.close();
  };
  t.after(() => {
    runtime.close();
    finishAll();
  });
  runtime.registerAsyncInstanceActivationAuthority({
    async read() {
      await store.heldReads?.promise;
      return committed ? { kind: 'ready', route: ROUTE } : { kind: 'missing' };
    },
    async reserve() {
      return {
        kind: 'reserved',
        reservation: {
          attempt: ROUTE.objectGeneration,
          authorityOwnerGeneration: ROUTE.authorityOwnerGeneration,
          token: 'reservation'
        }
      };
    },
    async commit() {
      committed = true;
      store.committed?.resolve();
      await store.heldCommit?.promise;
      if (store.commitFailure !== undefined) throw store.commitFailure;
      return { kind: 'committed', route: ROUTE };
    },
    async abort() {
      assert.notEqual(store.commitFailure, undefined, 'A successful activation is not released.');
    }
  });

  let operations = 0n;
  const receive = async (header) => {
    const parts = [header, Buffer.from('{}')];
    const applicationJobOwner = ApplicationIngressRecordOwner.create(
      jobs,
      await jobs.acquire(undefined, 'remote'),
      { close() {} },
      RECORD_BYTES
    );
    try {
      return await ingress({
        ...decodeRouteMeshIngress(parts, false),
        sourceRoutingId: SOURCE.rid,
        sourceNodeGeneration: SOURCE.generation,
        parts,
        applicationJobOwner
      });
    } finally {
      applicationJobOwner.close();
    }
  };
  const payload = (name) => ({ packetName: name, contentType: 'application/json' });
  return {
    runtime,
    store,
    /** A message whose sender knows no route yet. */
    receiveFirst: (name) =>
      receive(
        wire.encodeInstanceSpotActivationHeader(
          PLACEMENT,
          SOURCE.generation,
          SOURCE.rid,
          undefined,
          'send',
          { high: SOURCE.generation, low: ++operations },
          BigInt(Date.now() + 60_000),
          undefined,
          undefined,
          payload(name)
        )
      ),
    /** A message whose sender read the Ready record. */
    receiveReady: (name) =>
      receive(
        wire.encodeInstanceSpotHeader(
          ROUTE,
          SOURCE.generation,
          SOURCE.rid,
          undefined,
          'send',
          { high: 0n, low: 0n },
          undefined,
          undefined,
          false,
          payload(name)
        )
      ),
    waiting: () => ({
      jobs: Number(jobs.snapshot().queuedApplicationJobs),
      memory: jobs.jobMemoryBytes
    }),
    finishAll,
    order: () => queued.map((record) => record.stateful.payloadDescriptor.packetName)
  };
}

/** Every Store call of these tests is held by a signal, so all other work ends in one macrotask. */
const settled = () => new Promise((resolve) => setImmediate(resolve));

test('a message that joined the activation stays ahead of a later one to the Ready Spot', async (t) => {
  const f = fixture(t);
  f.store.committed = deferred();
  f.store.heldCommit = deferred();
  await f.receiveFirst('first');
  await f.store.committed.promise;
  await f.receiveFirst('joined');
  await settled();
  f.store.heldReads = deferred();
  f.store.heldCommit.resolve();
  await settled();
  await f.receiveReady('later');
  f.store.heldReads.resolve();
  await settled();
  assert.deepEqual(f.order(), ['first', 'joined', 'later']);
});

test('a message to the Ready Spot stays behind the first message while its queue is closed', async (t) => {
  const f = fixture(t);
  f.store.committed = deferred();
  f.store.heldCommit = deferred();
  await f.receiveFirst('first');
  await f.store.committed.promise;
  await f.receiveReady('later');
  await settled();
  f.store.heldCommit.resolve();
  await settled();
  assert.deepEqual(f.order(), ['first', 'later']);
});

for (const [end, failure] of [
  ['opens', undefined],
  ['fails', new Error('Ready was not written.')]
])
  test(`messages that wait for a Spot that ${end} count as jobs of the host`, async (t) => {
    const f = fixture(t);
    f.store.committed = deferred();
    f.store.heldCommit = deferred();
    f.store.commitFailure = failure;
    await f.receiveFirst('first');
    assert.deepEqual(f.waiting(), { jobs: 1, memory: JOB_MEMORY_BYTES });
    await f.store.committed.promise;
    await f.receiveFirst('joined');
    await f.receiveReady('later');
    assert.deepEqual(f.waiting(), { jobs: 3, memory: 3 * JOB_MEMORY_BYTES });

    f.store.heldCommit.resolve();
    await settled();
    const left = failure === undefined ? 3 : 0;
    assert.equal(f.order().length, left);
    assert.deepEqual(f.waiting(), { jobs: left, memory: left * JOB_MEMORY_BYTES });
    f.finishAll();
    assert.deepEqual(f.waiting(), { jobs: 0, memory: 0 });
  });
