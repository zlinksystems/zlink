const {
  OperationCancelledError
} = require('../../packages/framework/dist/runtime/foundation/operation-registry');
const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const { holdJobMemory } = require('./helpers/job-memory');
const { RequestResult } = require('@zlink-systems/zlink');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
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
const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  createServiceMetadata
} = require('../../packages/framework/dist/runtime/foundation/service-metadata-codec');
const TEST_APPLICATION_JOB_CAPACITY = 1n;
const TEST_NATIVE_REQUEST_SEQUENCE = 1n;

function ingressOwner(onClosed = () => {}) {
  const permit = {
    origin: 'remote',
    markApplicationQueued() {},
    detachForHandlerTurn() {},
    releaseBeforeHandler() {},
    releaseAfterInternalProcessing() {}
  };
  return ApplicationIngressRecordOwner.create({ acquire: async () => permit }, permit, {
    close: onClosed
  }, 0);
}

// Core Request supplies the inbound request sequence and opaque reply capability.
function pair({ commit } = {}) {
  const nodes = new Map();
  function node(rid, generation) {
    const queued = [];
    const sent = [];
    const requests = [];
    const replyDeliveries = [];
    const activeRequests = new Set();
    const applicationJobQueue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration(
        { maxQueuedApplicationJobs: TEST_APPLICATION_JOB_CAPACITY },
        () => TEST_APPLICATION_JOB_CAPACITY
      )
    );
    let ingress;
    let openRecords = 0;
    const countedOwner = () => {
      openRecords++;
      return ingressOwner(() => void openRecords--);
    };
    let connected = true;
    const disconnect = new Set();
    const raw = {
      peerLifecycleGeneration: (peer) => (connected ? nodes.get(peer)?.generation : undefined),
      topology: {
        peer: (peer) =>
          connected && nodes.has(peer)
            ? { descriptor: { lifecycleGeneration: nodes.get(peer).generation } }
            : undefined
      },
      isPeerRouteReady: () => true,
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved(callback) {
        disconnect.add(callback);
        return () => disconnect.delete(callback);
      },
      setServiceIngress(handler) {
        ingress = handler;
      },
      reserveLocalIngress: async () => countedOwner(),
      mailbox: {
        tryEnqueue(record) {
          queued.push(record);
          return true;
        }
      },
      async sendService(target, parts) {
        sent.push({ target, parts });
        const destination = nodes.get(target);
        const received = { sourceRoutingId: rid, sourceNodeGeneration: generation, parts };
        const permit = await destination.applicationJobQueue.acquire(undefined, 'remote');
        try {
          await destination.receive(received);
          return true;
        } finally {
          permit.releaseAfterInternalProcessing();
        }
      },
      requestService(target, parts, timeoutMs) {
        requests.push({ target, parts, timeoutMs });
        const destination = nodes.get(target);
        return new Promise((resolve, reject) => {
          let settled = false;
          const finish = (callback, value) => {
            if (settled) return;
            settled = true;
            activeRequests.delete(pendingRequest);
            callback(value);
          };
          const pendingRequest = {
            target,
            fail: (error) => finish(reject, error)
          };
          activeRequests.add(pendingRequest);
          if (!connected || destination === undefined) {
            pendingRequest.fail(new Error(`Core request target '${target}' is disconnected.`));
            return;
          }
          const received = {
            sourceRoutingId: rid,
            sourceNodeGeneration: generation,
            parts,
            requestSequence: BigInt(requests.length - 1) + TEST_NATIVE_REQUEST_SEQUENCE,
            reply: (replyParts) => {
              replyDeliveries.push(Promise.resolve());
              finish(
                resolve,
                replyParts.map((part) => Buffer.from(part))
              );
            }
          };
          void destination.applicationJobQueue.acquire(undefined, 'remote').then(
            async (permit) => {
              if (settled) {
                permit.releaseAfterInternalProcessing();
                return;
              }
              try {
                await destination.receive(received);
              } catch (error) {
                pendingRequest.fail(error);
              } finally {
                permit.releaseAfterInternalProcessing();
              }
            },
            (error) => pendingRequest.fail(error)
          );
        });
      },
      replyService(record, parts) {
        if (record.requestSequence === undefined || record.reply === undefined)
          throw new Error('Native reply requires the original request capability.');
        record.reply(parts);
      }
    };
    const runtime = new ServiceStatefulRuntime(raw, rid, generation);
    const value = {
      generation,
      runtime,
      queued,
      sent,
      requests,
      replyDeliveries,
      applicationJobQueue,
      raw,
      /** Received records that nothing has released yet. */
      openRecords: () => openRecords,
      async receive(record) {
        const applicationJobOwner = countedOwner();
        try {
          return await ingress({
            ...decodeRouteMeshIngress(record.parts, record.requestSequence !== undefined),
            applicationJobOwner,
            ...record
          });
        } finally {
          applicationJobOwner.close();
        }
      },
      disconnect(peer) {
        connected = false;
        for (const request of [...activeRequests]) {
          if (request.target === peer) {
            request.fail(new Error(`Core request target '${peer}' disconnected.`));
          }
        }
        for (const listener of disconnect) listener(peer);
      },
      observerCount: () => disconnect.size,
      hidePeer() {
        connected = false;
      },
      /** Leaves no permit for any source, and as many waiting jobs as the maximum. */
      occupyAllApplicationPermits() {
        const jobs = [holdJobMemory(applicationJobQueue)];
        const limit = applicationJobQueue.snapshot().effectiveMaxQueuedApplicationJobs;
        while (BigInt(jobs.length) < limit) {
          const job = applicationJobQueue.takeResident('remote');
          job.markApplicationQueued(0);
          jobs.push(job);
        }
        return () => {
          for (const job of jobs) job.releaseAfterInternalProcessing();
        };
      }
    };
    nodes.set(rid, value);
    return value;
  }
  const source = node('source', 5n);
  const target = node('target', 7n);
  const placement = {
    targetNodeRid: 'target',
    targetNodeGeneration: 7n,
    targetSpotId: 'room',
    stableType: 'T',
    targetMeshName: 'mesh',
    descriptorVersion: '1'
  };
  const route = {
    ...placement,
    objectGeneration: 3n,
    authorityOwnerGeneration: 4n,
    ownerId: 'target',
    leaseGeneration: 1n,
    storeVersion: 'ready'
  };
  const authority = {
    read: async () => ({ kind: 'missing' }),
    reserve: async () => ({
      kind: 'reserved',
      reservation: { attempt: 3n, authorityOwnerGeneration: 4n, token: 'reservation' }
    }),
    async commit() {
      await commit?.();
      return { kind: 'committed', route };
    },
    abort: async () => assert.notEqual(commit, undefined, 'Successful activation must not abort')
  };
  target.runtime.registerAsyncInstanceActivationAuthority(authority);
  const payload = {
    packetName: 'Lookup',
    contentType: 'application/json',
    payload: Buffer.from('{"value":1}')
  };
  return {
    source,
    target,
    placement,
    route,
    payload,
    close() {
      source.runtime.close();
      target.runtime.close();
    }
  };
}

for (const terminal of [RequestResult.Ok, RequestResult.Busy]) {
  test(`cold request uses the Core reply capability (terminal=${terminal})`, async (t) => {
    const p = pair();
    t.after(() => p.close());
    const metadataFrame = createServiceMetadata(new Map([['test', 'first']]));
    const pending = p.source.runtime.requestToMissingInstanceSpot(
      p.placement,
      p.payload,
      10000,
      'origin',
      metadataFrame
    );
    pending.promise.catch(() => {});
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(p.source.requests.length, 1);
    const request = wire.decodeStatefulHeader(decodeRouteMeshIngress(p.source.requests[0].parts, true).wire);
    assert.equal(request.kind, 'instanceSpot');
    assert.equal(p.target.queued.length, 1);
    const mailbox = p.target.queued.shift();
    assert.equal(mailbox.stateful.sourceSpotId, 'origin');
    assert.deepEqual(mailbox.stateful.applicationMetadata, metadataFrame);
    assert.equal(mailbox.stateful.deadlineUnixMs, request.deadlineUnixMs);
    assert.deepEqual(mailbox.parts[1], p.payload.payload);
    assert.deepEqual(mailbox.stateful.payloadDescriptor, { packetName: p.payload.packetName, contentType: p.payload.contentType });
    mailbox.stateful.reply(terminal, 0, terminal === RequestResult.Ok ? p.payload : undefined);
    mailbox.applicationJob.close();
    await Promise.all(p.source.replyDeliveries);
    assert.equal(p.source.runtime.pendingOperationCount, 0);
    assert.equal(p.target.sent.length, 0);
    const result = await pending.promise;
    assert.equal(result.terminalResult, terminal);
    if (terminal === RequestResult.Ok)
      assert.deepEqual(result.payload.payload, p.payload.payload);
    assert.equal(p.source.sent.length, 0);
  });
}

test('cold Core reply completes while source application permits are full', async (t) => {
  const p = pair();
  let releasePermits;
  t.after(async () => {
    releasePermits?.();
    await new Promise((resolve) => setImmediate(resolve));
    p.close();
  });
  const pending = p.source.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
  pending.promise.catch(() => {});
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(p.source.requests.length, 1);
  assert.equal(p.target.queued.length, 1);
  releasePermits = p.source.occupyAllApplicationPermits();
  const full = p.source.applicationJobQueue.snapshot();
  assert.equal(full.permitsInUse, full.effectiveMaxQueuedApplicationJobs);

  try {
    const mailbox = p.target.queued.shift();
    mailbox.stateful.reply(RequestResult.Ok, 0, p.payload);
    mailbox.applicationJob.close();
    await Promise.all(p.source.replyDeliveries);

    const outcome = await Promise.race([
      pending.promise.then((result) => ({ kind: 'completed', result })),
      new Promise((resolve) => setImmediate(() => resolve({ kind: 'blocked' })))
    ]);
    assert.equal(outcome.kind, 'completed');
    assert.equal(outcome.result.terminalResult, RequestResult.Ok);
    assert.equal(p.source.runtime.pendingOperationCount, 0);
    assert.equal(p.source.applicationJobQueue.snapshot().permitsInUse, full.permitsInUse);
    assert.equal(p.target.sent.length, 0);
  } finally {
    releasePermits();
    await new Promise((resolve) => setImmediate(resolve));
  }
});

test('target disconnect fails the cold Core request and suppresses a late reply', async (t) => {
  const p = pair();
  t.after(() => p.close());
  const pending = p.source.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
  const rejected = assert.rejects(pending.promise, /disconnected/);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(p.source.requests.length, 1);
  p.source.disconnect('target');
  await rejected;
  assert.equal(p.source.runtime.pendingOperationCount, 0);
  const mailbox = p.target.queued.shift();
  mailbox.stateful.reply(RequestResult.Ok, 0, p.payload);
  mailbox.applicationJob.close();
  assert.equal(p.target.sent.length, 0);
  assert.equal(p.source.runtime.pendingOperationCount, 0);
});

for (const winner of ['timeout', 'cancellation', 'disconnect', 'close']) {
  test(`cold late reply preserves ${winner} terminal`, async (t) => {
    const p = pair();
    t.after(() => p.close());
    const pending = p.source.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
    let completions = 0;
    const rejected = assert.rejects(pending.promise.finally(() => completions++));
    await new Promise((resolve) => setImmediate(resolve));
    if (winner === 'timeout')
      p.source.runtime.expireOperations(performance.now() + 20000, performance.now() + 1000);
    if (winner === 'cancellation')
      p.source.runtime.cancelPendingOperations(new OperationCancelledError(pending.id));
    if (winner === 'disconnect') p.source.disconnect('target');
    if (winner === 'close') p.source.runtime.close();
    await rejected;
    const mailbox = p.target.queued.shift();
    mailbox.stateful.reply(RequestResult.Ok, 0, p.payload);
    mailbox.applicationJob.close();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(completions, 1);
    assert.equal(p.source.runtime.pendingOperationCount, 0);
  });
}

test('cold Core reply with a mismatched logical correlation fails the pending request', async (t) => {
  const p = pair();
  t.after(() => p.close());
  const pending = p.source.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
  const rejected = assert.rejects(
    pending.promise,
    (error) => error.kind === ZLinkFrameworkErrorKind.ProtocolError
  );
  await new Promise((resolve) => setImmediate(resolve));
  p.target.raw.replyService = (record) => {
    assert.notEqual(record.requestSequence, undefined);
    assert.equal(typeof record.reply, 'function');
    record.reply([wire.encodeStatefulReply(pending.id + 1n, RequestResult.Ok, 0)]);
  };
  const mailbox = p.target.queued.shift();
  mailbox.stateful.reply(RequestResult.Ok, 0, p.payload);
  mailbox.applicationJob.close();
  await rejected;
  assert.equal(p.source.runtime.pendingOperationCount, 0);
});

test('cold Core request admission rejection fails the source pending request', async (t) => {
  const p = pair();
  t.after(() => p.close());
  p.source.raw.requestService = async () => {
    throw new Error('Core request admission rejected.');
  };
  const pending = p.source.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
  await assert.rejects(pending.promise, /admission rejected/);
  assert.equal(p.source.runtime.pendingOperationCount, 0);
  assert.equal(p.source.observerCount(), 0);
  assert.equal(p.target.queued.length, 0);
});

test('cold pending requests use Core disconnect completion without Framework observers', async (t) => {
  const p = pair();
  t.after(() => p.close());
  const requests = Array.from({ length: 2 }, () =>
    p.source.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000)
  );
  const rejected = requests.map((pending) => assert.rejects(pending.promise, /disconnected/));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(p.source.requests.length, 2);
  assert.equal(p.source.observerCount(), 0);
  p.source.disconnect('target');
  await Promise.all(rejected);
  assert.equal(p.source.runtime.pendingOperationCount, 0);
  assert.equal(p.source.observerCount(), 0);
  for (const mailbox of p.target.queued) mailbox.applicationJob.close();
});

test('source-local cold request uses the same logical pending completion without a native reply token', async (t) => {
  const p = pair();
  t.after(() => p.close());
  const pending = p.target.runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
  await new Promise((resolve) => setImmediate(resolve));
  const mailbox = p.target.queued.shift();
  mailbox.stateful.reply(RequestResult.Ok, 0, p.payload);
  mailbox.applicationJob.close();
  assert.equal((await pending.promise).terminalResult, RequestResult.Ok);
  assert.equal(p.target.runtime.pendingOperationCount, 0);
  assert.equal(p.target.sent.length, 0);
});

for (const written of [true, false]) {
  test(`a node that closes while its Ready write ${written ? 'succeeds' : 'fails'} ends every waiting request once`, async (t) => {
    const committing = deferred();
    const answer = deferred();
    const p = pair({
      async commit() {
        committing.resolve();
        await answer.promise;
        if (!written) throw new Error('Ready was not written.');
      }
    });
    t.after(() => p.close());
    const ended = [];
    const firstOf = ({ runtime }) =>
      runtime.requestToMissingInstanceSpot(p.placement, p.payload, 10000);
    const requests = [
      firstOf(p.source),
      firstOf(p.source),
      firstOf(p.target),
      p.source.runtime.requestToInstanceSpot(p.route, p.payload, 10000)
    ].map(({ promise }, index) =>
      promise.then(
        () => assert.fail('No handler ran.'),
        () => void ended.push(index)
      )
    );
    await committing.promise;
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(p.target.openRecords(), 4);

    // The socket closes after the runtime, and a closed socket refuses every reply.
    p.target.runtime.close();
    p.target.raw.replyService = () => {
      throw new Error('socket is closed');
    };
    p.source.disconnect('target');
    await Promise.all(requests);
    answer.resolve();
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(ended.sort(), [0, 1, 2, 3]);
    assert.equal(p.target.queued.length, 0);
    assert.equal(p.target.openRecords(), 0);
    assert.equal(p.source.runtime.pendingOperationCount, 0);
    assert.equal(p.target.runtime.pendingOperationCount, 0);
  });
}

test('a node that closes while an Instance object is made again sends no reply', async (t) => {
  const making = deferred();
  const answer = deferred();
  const p = pair();
  t.after(() => p.close());
  p.target.runtime.registerInstanceIntent(p.placement.stableType, p.route);
  p.target.runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => false,
    async materialize() {
      making.resolve();
      await answer.promise;
      throw new Error('factory failed');
    }
  });
  const pending = p.source.runtime.requestToInstanceSpot(p.route, p.payload, 10000);
  const rejected = assert.rejects(pending.promise, /disconnected/);
  await making.promise;
  p.target.runtime.close();
  p.target.raw.replyService = () => {
    throw new Error('socket is closed');
  };
  p.source.disconnect('target');
  await rejected;
  answer.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(p.target.openRecords(), 0);
});
