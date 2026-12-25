'use strict';
// Location runtime §7.1, Spot messaging §4.1: messages of one Instance Spot run in arrival order,
// also when they arrive while the Spot is made.
const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');
const {
  ReadyDomain
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  ZLinkMeshDispatchPump
} = require('../../packages/framework/dist/runtime/backend/mesh-dispatch-pump');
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

function failableDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

/** One target node. `store` holds the Store calls that a test names. */
function fixture(t, { lifecycle, defaultRequestTimeoutMs, requestSourceAcceptance } = {}) {
  const queued = [];
  const diagnostics = [];
  const jobs = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let ingress;
  let committed = false;
  const store = {
    heldReads: undefined,
    heldCommit: undefined,
    readQueue: [],
    readCount: 0,
    onRead: undefined,
    readySpots: new Set()
  };
  const sourceGenerations = new Map([
    [SOURCE.rid, SOURCE.generation],
    [TARGET.rid, TARGET.generation]
  ]);
  const runtime = new ServiceStatefulRuntime(
    {
      peerLifecycleGeneration: (rid) => sourceGenerations.get(rid) ?? SOURCE.generation,
      topology: {
        peer: (rid) => ({
          descriptor: { lifecycleGeneration: sourceGenerations.get(rid) ?? SOURCE.generation }
        })
      },
      reserveLocalIngress: async (bytes) =>
        ApplicationIngressRecordOwner.create(
          jobs,
          await jobs.acquire(undefined, 'local'),
          { close() {} },
          bytes
        ),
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
  runtime.setDispatchErrorReporter(
    {
      captureEnabled: () => true,
      report: (record) => diagnostics.push(record),
      flow: {
        flowCreationEnabled: () => false,
        enabled: () => false,
        accepts: () => false
      }
    },
    PLACEMENT.targetMeshName
  );
  if (defaultRequestTimeoutMs !== undefined) {
    runtime.setDefaultRequestTimeoutMs?.(defaultRequestTimeoutMs);
  }
  if (requestSourceAcceptance !== undefined) {
    runtime.setRequestSourceAcceptance(requestSourceAcceptance);
  }
  const finishAll = () => {
    for (const record of queued.splice(0)) record.applicationJob.close();
  };
  t.after(() => {
    runtime.close();
    finishAll();
  });
  runtime.registerAsyncInstanceActivationAuthority({
    async read(target) {
      store.readCount += 1;
      store.onRead?.(store.readCount);
      const queuedRead = store.readQueue.shift();
      if (queuedRead !== undefined) await queuedRead.promise;
      else await store.heldReads?.promise;
      if (store.readySpots.has(target.targetSpotId)) {
        return { kind: 'ready', route: { ...ROUTE, targetSpotId: target.targetSpotId } };
      }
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
  if (lifecycle !== undefined) runtime.registerInstanceApplicationLifecycle(lifecycle);

  let operations = 0n;
  const receive = async (header, source = SOURCE) => {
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
        sourceRoutingId: source.rid,
        sourceNodeGeneration: source.generation,
        parts,
        applicationJobOwner
      });
    } finally {
      applicationJobOwner.close();
    }
  };
  const receiveRequest = async (header, source = SOURCE) => {
    const replies = [];
    const parts = [header, Buffer.from('{}')];
    const applicationJobOwner = ApplicationIngressRecordOwner.create(
      jobs,
      await jobs.acquire(undefined, 'remote'),
      { close() {} },
      RECORD_BYTES
    );
    try {
      await ingress({
        ...decodeRouteMeshIngress(parts, true),
        sourceRoutingId: source.rid,
        sourceNodeGeneration: source.generation,
        requestSequence: operations,
        reply: (replyParts) => replies.push(replyParts),
        parts,
        applicationJobOwner
      });
      return replies;
    } finally {
      applicationJobOwner.close();
    }
  };
  const payload = (name) => ({ packetName: name, contentType: 'application/json' });
  const placementFor = (spotId) => ({ ...PLACEMENT, targetSpotId: spotId });
  const routeFor = (spotId) => ({ ...ROUTE, targetSpotId: spotId });
  const userRouteFor = (spotId) => ({
    spot: { spotId, generation: 1n },
    targetNodeRid: TARGET.rid,
    targetNodeGeneration: TARGET.generation,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    storeVersion: 'user-ready'
  });
  return {
    runtime,
    store,
    diagnostics,
    queued,
    sourceGenerations,
    markReady: (spotId) => {
      store.readySpots.add(spotId);
      const route = { ...ROUTE, targetSpotId: spotId };
      runtime.restoreSpotAuthority(
        spotId,
        'instance_spot',
        PLACEMENT.stableType,
        route.objectGeneration,
        route.authorityOwnerGeneration
      );
      runtime.registerInstanceIntent(PLACEMENT.stableType, route);
      runtime.rememberSpotRoute({
        spot: { spotId, generation: route.objectGeneration },
        targetNodeRid: route.targetNodeRid,
        targetNodeGeneration: route.targetNodeGeneration,
        authorityOwnerGeneration: route.authorityOwnerGeneration,
        ownerLeaseGeneration: route.leaseGeneration,
        storeVersion: route.storeVersion
      });
    },
    sendLocalFirst: (name, spotId = 'room') =>
      runtime.sendToMissingInstanceSpot(
        placementFor(spotId),
        { ...payload(name), payload: Buffer.from('{}') },
        BigInt(Date.now() + 60_000)
      ),
    /** A message whose sender knows no route yet. */
    receiveFirst: (name, { spotId = 'room', source = SOURCE, deadlineUnixMs } = {}) =>
      receive(
        wire.encodeInstanceSpotActivationHeader(
          placementFor(spotId),
          source.generation,
          source.rid,
          undefined,
          'send',
          { high: source.generation, low: ++operations },
          deadlineUnixMs ?? BigInt(Date.now() + 60_000),
          undefined,
          undefined,
          payload(name)
        ),
        source
      ),
    receiveFirstRequest: (name, { spotId = 'room', source = SOURCE, deadlineUnixMs } = {}) => {
      const id = ++operations;
      return receiveRequest(
        wire.encodeInstanceSpotActivationHeader(
          placementFor(spotId),
          source.generation,
          source.rid,
          undefined,
          'request',
          { high: source.generation, low: id },
          deadlineUnixMs ?? BigInt(Date.now() + 60_000),
          id,
          undefined,
          payload(name)
        ),
        source
      );
    },
    /** A message whose sender read the Ready record. */
    receiveReady: (name, { spotId = 'room', source = SOURCE } = {}) =>
      receive(
        wire.encodeInstanceSpotHeader(
          routeFor(spotId),
          source.generation,
          source.rid,
          undefined,
          'send',
          { high: 0n, low: 0n },
          undefined,
          undefined,
          false,
          payload(name)
        ),
        source
      ),
    registerUserSpot: (spotId = 'user-room') => {
      runtime.restoreUserSpotAuthority(spotId, 'UserRoom', 1n, 1n);
      runtime.rememberSpotRoute(userRouteFor(spotId));
      return userRouteFor(spotId);
    },
    receiveUserSend: (name, spotId = 'user-room', source = SOURCE) =>
      receive(
        wire.encodeSpotHeader(
          'spotSend',
          'caller',
          userRouteFor(spotId),
          undefined,
          { high: source.generation, low: ++operations },
          0,
          payload(name)
        ),
        source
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

test('a message to the Ready Spot still runs when the message before it cannot read the Store', async (t) => {
  const f = fixture(t);
  await f.receiveFirst('first');
  await settled();
  const answer = deferred();
  f.store.heldReads = {
    promise: answer.promise.then(() => {
      throw new Error('the Store is not available');
    })
  };
  await f.receiveFirst('second');
  await f.receiveReady('third');
  answer.resolve();
  await settled();
  assert.deepEqual(f.order(), ['first', 'third']);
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

test('a Ready Spot runs another Spot while A waits on the Store and then runs A and B in order', async (t) => {
  const f = fixture(t);
  f.markReady('room');
  f.markReady('other');
  const readA = deferred();
  const readC = deferred();
  f.store.readQueue.push(readA, readC);
  await f.receiveFirst('A');
  await f.receiveFirst('B');
  await f.receiveFirst('C', { spotId: 'other' });
  readC.resolve();
  await settled();
  assert.deepEqual(f.order(), ['C']);
  readA.resolve();
  await settled();
  assert.deepEqual(f.order(), ['C', 'A', 'B']);
});

test('a Ready Spot runs B with its own read when A fails to read the Store', async (t) => {
  const f = fixture(t);
  f.markReady('room');
  const readA = failableDeferred();
  const readB = failableDeferred();
  f.store.readQueue.push(readA, readB);
  await f.receiveFirst('A');
  await f.receiveFirst('B');
  await f.receiveReady('R');
  readA.reject(new Error('Store read failed for A'));
  await settled();
  assert.deepEqual(f.order(), []);
  assert.equal(f.diagnostics.length, 1);
  assert.equal(f.diagnostics[0].packetName, 'A');
  readB.resolve();
  await settled();
  assert.deepEqual(f.order(), ['B', 'R']);
});

test('a Spot whose Store read answered Ready on this node ends only A when materialization fails', async (t) => {
  let materialized = false;
  const prepTurns = [];
  const f = fixture(t, {
    lifecycle: {
      isMaterialized: () => materialized,
      materialize() {
        const turn = failableDeferred();
        prepTurns.push(turn);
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
  // Store reports Ready for this node while local instanceIntents does not have the Spot yet.
  f.store.readySpots.add('room');
  const readA = failableDeferred();
  const readB = failableDeferred();
  f.store.readQueue.push(readA, readB);
  await f.receiveFirst('A');
  await f.receiveFirst('B');
  readA.resolve();
  await settled();
  assert.equal(prepTurns.length, 1);
  prepTurns[0].reject(new Error('materialize failed for A'));
  await settled();
  assert.deepEqual(f.order(), []);
  assert.equal(f.diagnostics.length, 1);
  assert.equal(f.diagnostics[0].packetName, 'A');
  readB.resolve();
  await settled();
  assert.equal(prepTurns.length, 2);
  prepTurns[1].resolve();
  await settled();
  assert.deepEqual(f.order(), ['B']);
});

test(
  'a Ready Spot ends only a one-way send whose Store read exceeds the target default request timeout',
  { timeout: 2000 },
  async (t) => {
    const f = fixture(t, { defaultRequestTimeoutMs: 40 });
    f.markReady('room');
    const diagnosticSeen = deferred();
    f.runtime.setDispatchErrorReporter(
      {
        captureEnabled: () => true,
        report: (record) => {
          f.diagnostics.push(record);
          diagnosticSeen.resolve(record);
        },
        flow: {
          flowCreationEnabled: () => false,
          enabled: () => false,
          accepts: () => false
        }
      },
      PLACEMENT.targetMeshName
    );
    const readA = deferred();
    const readB = deferred();
    f.store.readQueue.push(readA, readB);
    await f.receiveFirst('A');
    await f.receiveFirst('B');
    await diagnosticSeen.promise;
    assert.equal(f.diagnostics.length, 1);
    assert.equal(f.diagnostics[0].packetName, 'A');
    assert.equal(f.diagnostics[0].error?.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
    readB.resolve();
    await settled();
    assert.deepEqual(f.order(), ['B']);
    readA.resolve();
  }
);

test(
  'a Ready Spot keeps the own deadline of a request while B continues',
  { timeout: 2000 },
  async (t) => {
    const f = fixture(t, { defaultRequestTimeoutMs: 60_000 });
    f.markReady('room');
    const readA = deferred();
    const readB = deferred();
    const secondReadStarted = deferred();
    f.store.readQueue.push(readA, readB);
    f.store.onRead = (count) => {
      if (count >= 2) secondReadStarted.resolve();
    };
    const replies = [];
    await f
      .receiveFirstRequest('A', { deadlineUnixMs: BigInt(Date.now() + 40) })
      .then((r) => replies.push(...r));
    await f.receiveFirst('B');
    await secondReadStarted.promise;
    assert.deepEqual(f.order(), []);
    readB.resolve();
    await settled();
    assert.deepEqual(f.order(), ['B']);
    readA.resolve();
  }
);

test('a missing Spot shares a read failure with messages that joined the activation', async (t) => {
  const f = fixture(t);
  const readA = failableDeferred();
  f.store.readQueue.push(readA);
  await f.receiveFirst('A');
  await f.receiveFirst('B');
  readA.reject(new Error('Store read failed during activation'));
  await settled();
  assert.deepEqual(f.order(), []);
  assert.equal(f.diagnostics.length, 2);
  assert.deepEqual(
    f.diagnostics.map((record) => record.packetName),
    ['A', 'B']
  );
});

test('the target default request timeout does not limit local Spot preparation', async (t) => {
  let materialized = false;
  const finishPrep = deferred();
  const prepStarted = deferred();
  const f = fixture(t, {
    defaultRequestTimeoutMs: 30,
    lifecycle: {
      isMaterialized: () => materialized,
      materialize() {
        prepStarted.resolve();
        return finishPrep.promise.then(() => {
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
  f.markReady('room');
  await f.receiveReady('A');
  await f.receiveReady('B');
  await prepStarted.promise;
  await new Promise((resolve) => setTimeout(resolve, 70));
  assert.equal(f.diagnostics.length, 0);
  finishPrep.resolve();
  await settled();
  assert.deepEqual(f.order(), ['A', 'B']);
});

test(
  'a User Spot one-way send drops only the timed-out source read and lets the next run',
  { timeout: 2000 },
  async (t) => {
    const readA = deferred();
    const readB = deferred();
    const pendingReads = [readA, readB];
    const f = fixture(t, {
      defaultRequestTimeoutMs: 40,
      requestSourceAcceptance: () => pendingReads.shift()?.promise
    });
    f.registerUserSpot('user-a');
    f.registerUserSpot('user-b');
    await f.receiveUserSend('A', 'user-a');
    await f.receiveUserSend('B', 'user-a');
    await f.receiveUserSend('C', 'user-b');
    assert.deepEqual(f.order(), ['A', 'B', 'C']);

    const first = f.queued[0];
    const second = f.queued[1];
    const ac = new AbortController();
    const firstPrep = f.runtime.prepareDispatch(first, ac.signal);
    await settled();
    const secondPrep = f.runtime.prepareDispatch(second, ac.signal);
    assert.equal(await firstPrep, false);
    assert.equal(f.diagnostics.length, 1);
    assert.equal(f.diagnostics[0].packetName, 'A');
    assert.equal(f.diagnostics[0].error?.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
    readB.resolve({
      ownerId: 'owner',
      leaseGeneration: 1n,
      nodeRid: SOURCE.rid,
      nodeGeneration: SOURCE.generation
    });
    assert.equal(await secondPrep, true);
    readA.resolve(undefined);
  }
);

test('same-host and multi-source messages to a Ready Spot keep arrival order when A fails', async (t) => {
  const f = fixture(t);
  f.markReady('room');
  const otherSource = { rid: 'other-source', generation: 9n };
  f.sourceGenerations.set(otherSource.rid, otherSource.generation);
  const readA = failableDeferred();
  const readB = failableDeferred();
  f.store.readQueue.push(readA, readB);
  await f.sendLocalFirst('A');
  await f.receiveFirst('B', { source: otherSource });
  await f.receiveReady('C', { source: SOURCE });
  readA.reject(new Error('local A read failed'));
  await settled();
  assert.deepEqual(f.order(), []);
  readB.resolve();
  await settled();
  assert.deepEqual(f.order(), ['B', 'C']);
});

test('ready-form messages behind a failed rematerialization are all delivered without key collision', async (t) => {
  let materialized = false;
  const attempts = [];
  const f = fixture(t, {
    lifecycle: {
      isMaterialized: () => materialized,
      materialize() {
        const turn = failableDeferred();
        attempts.push(turn);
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
  f.markReady('room');
  await f.receiveReady('A');
  await f.receiveReady('B');
  await f.receiveReady('C');
  await settled();
  attempts[0].reject(new Error('first materialize failed'));
  await settled();
  await f.receiveReady('D');
  await settled();
  assert.equal(attempts.length, 2);
  attempts[1].resolve();
  await settled();
  assert.deepEqual(f.order(), ['B', 'C', 'D']);
});

test('dispatch pump keeps A ahead of B for one Spot while A waits on source preparation and runs other Spot C', async (t) => {
  const prepA = deferred();
  const dispatched = [];
  let released = 0;
  const recordFor = (name, prepareDispatch) => ({
    kind: 1,
    operationKind: 0,
    packetName: name,
    sourceNodeRid: SOURCE.rid,
    parts: [],
    prepareDispatch,
    applicationJobPermit: {
      isReleased: false,
      markApplicationQueued() {},
      releaseBeforeHandler() {},
      releaseAfterInternalProcessing() {
        released += 1;
      },
      close() {}
    }
  });
  const ownerA = {
    ownerKind: 1,
    domain: ReadyDomain.Application,
    ordinaryIngressPreAdmitted: true,
    spotId: 'spot-a',
    actor: null
  };
  const ownerC = {
    ownerKind: 1,
    domain: ReadyDomain.Application,
    ordinaryIngressPreAdmitted: true,
    spotId: 'spot-c',
    actor: null
  };
  const claims = [
    {
      owner: ownerA,
      records: [recordFor('A', () => prepA.promise.then(() => true)), recordFor('B', () => true)]
    },
    {
      owner: ownerC,
      records: [recordFor('C', () => true)]
    }
  ];
  let readyHandler;
  const node = {
    setReadyHandler(handler) {
      readyHandler = handler;
    },
    drainReady(_domain, batch) {
      const next = claims.shift();
      if (next === undefined) return { ok: true, records: [], hasResidue: false };
      batch.owner = next.owner;
      batch.claim = next;
      return { ok: true, records: [next.owner], hasResidue: claims.length > 0 };
    },
    createReadyBatch() {
      return {
        owner: undefined,
        claim: undefined,
        reset() {},
        takeClaim() {
          const current = this.claim;
          return {
            recvBatch(receiveBatch) {
              receiveBatch.records = current.records;
              return { ok: true, records: current.records };
            },
            release() {
              released += 100;
            }
          };
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return { records: [], reset() {}, close() {} };
    }
  };
  const jobs = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const pump = new ZLinkMeshDispatchPump(node, {
    applicationJobQueue: jobs,
    dispatch: (_owner, record) => {
      dispatched.push(record.packetName);
    }
  });
  pump.start();
  t.after(() => pump.dispose());
  readyHandler(ReadyDomain.Application);
  await settled();
  assert.deepEqual(dispatched, ['C']);
  assert.equal(released, 101);
  prepA.resolve();
  await settled();
  assert.deepEqual(dispatched, ['C', 'A', 'B']);
  assert.equal(released, 203);
});
