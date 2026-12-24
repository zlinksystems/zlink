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

function ingressOwner() {
  const permit = {
    origin: 'remote',
    markApplicationQueued() {},
    detachForHandlerTurn() {},
    releaseBeforeHandler() {},
    releaseAfterInternalProcessing() {}
  };
  return ApplicationIngressRecordOwner.create(
    { acquire: async () => permit },
    permit,
    { close() {} },
    0
  );
}

/** One target node. `reads` and `commits` hold the Store calls that a test names. */
function fixture(t, { lifecycle } = {}) {
  const queued = [];
  const reads = [];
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
  t.after(() => {
    runtime.close();
    for (const record of queued) record.applicationJob.close();
  });
  runtime.registerAsyncInstanceActivationAuthority({
    async read() {
      reads.push('read');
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
      return { kind: 'committed', route: ROUTE };
    },
    complete: async () => ROUTE,
    abort: async () => assert.fail('A successful activation is not released.')
  });
  if (lifecycle !== undefined) runtime.registerInstanceApplicationLifecycle(lifecycle);

  let operations = 0n;
  const receive = (header) => {
    const parts = [header, Buffer.from('{}')];
    return ingress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: SOURCE.rid,
      sourceNodeGeneration: SOURCE.generation,
      parts,
      applicationJobOwner: ingressOwner()
    });
  };
  const payload = (name) => ({ packetName: name, contentType: 'application/json' });
  return {
    runtime,
    store,
    reads,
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

test('a first-form message that reads the Store stays ahead of a later one to the Ready Spot', async (t) => {
  const f = fixture(t);
  await f.receiveFirst('first');
  await settled();
  assert.deepEqual(f.order(), ['first']);
  f.store.heldReads = deferred();
  await f.receiveFirst('second');
  await f.receiveReady('third');
  f.store.heldReads.resolve();
  await settled();
  assert.deepEqual(f.order(), ['first', 'second', 'third']);
});

test('messages that arrive while the Spot object is made again keep their order', async (t) => {
  let materialized = true;
  const made = [];
  const f = fixture(t, {
    lifecycle: {
      isMaterialized: () => materialized,
      materialize() {
        const turn = deferred();
        made.push(turn);
        return turn.promise.then(() => {
          materialized = true;
        });
      },
      async discard() {},
      beginTerminal() {},
      async completeTerminal() {
        return false;
      }
    }
  });
  const opened = f.receiveFirst('first');
  await settled();
  for (const turn of made.splice(0)) turn.resolve();
  await opened;
  await settled();
  assert.deepEqual(f.order(), ['first']);

  materialized = false;
  await f.receiveReady('second');
  await f.receiveReady('third');
  await settled();
  made.shift().resolve();
  await settled();
  await f.receiveReady('fourth');
  for (const turn of made) turn.resolve();
  await settled();
  assert.deepEqual(f.order(), ['first', 'second', 'third', 'fourth']);
});
