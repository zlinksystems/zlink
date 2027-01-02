'use strict';
// Session-Actor binding §4, §5, §7 and Location runtime §9.3.
const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  encodeStreamHeader,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET
} = require('../../packages/framework/dist/runtime/actors/actor-packet-relay-wire');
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
  ServiceStaleGenerationError
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-registry');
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

const SOURCE = { rid: 'session-node', generation: 5n };
const TARGET = { rid: 'actor-node', generation: 7n };
const ACTOR = { nodeRid: TARGET.rid, actorId: 'actor-1', generation: 3n };
const TARGET_FENCE = {
  actor: ACTOR,
  targetNodeGeneration: TARGET.generation,
  authorityOwnerGeneration: 4n,
  ownerLeaseGeneration: 1n
};
const SESSION_RID = 'session-1';
const BINDING_GENERATION = 2n;
const SESSION_OWNER_ID = 'session-owner-1';
const SESSION_OWNER_LEASE_GEN = 10n;
const RECORD_BYTES = 50;

const settled = () => new Promise((resolve) => setImmediate(resolve));

function createDisconnectPayload() {
  const header = encodeStreamHeader({
    kind: ZLinkStreamMessageKind.Request,
    requestSeq: 1n,
    codec: 0,
    flags: 0,
    name: ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET,
    metadata: new Map()
  });
  return encodeMultipartPayload([header, Buffer.from('{}')]);
}

function createFixture(t, { requestSourceAcceptance } = {}) {
  const queued = [];
  const jobs = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  let ingress;
  let operations = 0n;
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
      replyService(record, parts) {
        record.reply(parts);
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
  if (requestSourceAcceptance !== undefined) {
    runtime.setRequestSourceAcceptance(requestSourceAcceptance);
  }
  const entrySpot = runtime.entrySpot();
  runtime.restoreActorAuthority(
    ACTOR.actorId,
    'Actor',
    ACTOR.generation,
    TARGET_FENCE.authorityOwnerGeneration,
    entrySpot.ref.spotId,
    entrySpot.ref.generation,
    1n
  );
  runtime.restoreActorSessionBinding(
    ACTOR,
    SOURCE.rid,
    SESSION_RID,
    BINDING_GENERATION,
    {
      sessionOwnerNodeGeneration: SOURCE.generation,
      sessionOwnerId: SESSION_OWNER_ID,
      sessionOwnerLeaseGeneration: SESSION_OWNER_LEASE_GEN
    }
  );
  t.after(() => {
    runtime.close();
    for (const record of queued.splice(0)) record.applicationJob.close();
  });

  const receive = async (header, payloadFrame, { source = SOURCE, isRequest = false } = {}) => {
    operations += 1n;
    const replies = [];
    const parts = [header, payloadFrame];
    const applicationJobOwner = ApplicationIngressRecordOwner.create(
      jobs,
      await jobs.acquire(undefined, 'ingress'),
      { close() {} },
      RECORD_BYTES
    );
    try {
      await ingress({
        ...decodeRouteMeshIngress(parts, isRequest),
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

  const receiveActorSend = (opts = {}) => {
    const packetName = opts.packetName ?? 'Relay';
    const boundSession =
      'boundSession' in opts
        ? opts.boundSession
        : {
            sessionRid: SESSION_RID,
            bindingGeneration: BINDING_GENERATION,
            sequence: 1n
          };
    const source = opts.source ?? SOURCE;
    const hopCount = opts.hopCount ?? 0;
    return receive(
      wire.encodeActorHeader(
        'actorSend',
        TARGET_FENCE,
        undefined,
        undefined,
        boundSession,
        { high: 0n, low: operations + 1n },
        hopCount,
        { packetName, contentType: 'application/json' }
      ),
      Buffer.from('{}'),
      { source }
    );
  };

  const receiveDisconnect = ({ source = SOURCE } = {}) =>
    receive(
      wire.encodeActorHeader(
        'actorRequest',
        TARGET_FENCE,
        operations + 100n,
        undefined,
        undefined,
        { high: 0n, low: operations + 1n },
        0,
        {
          packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
          contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        }
      ),
      createDisconnectPayload(),
      { source, isRequest: true }
    );

  return { runtime, jobs, queued, receiveActorSend, receiveDisconnect };
}

test('bound session Send is accepted from local binding and precedes disconnect when sender lease is missing', async (t) => {
  let storeCalls = 0;
  const f = createFixture(t, {
    requestSourceAcceptance: () => {
      storeCalls += 1;
      return undefined;
    }
  });

  await f.receiveActorSend({
    packetName: 'Relay1',
    boundSession: { sessionRid: SESSION_RID, bindingGeneration: BINDING_GENERATION, sequence: 1n }
  });
  await f.receiveDisconnect();
  assert.equal(f.queued.length, 2);

  const ac = new AbortController();
  const observed = [];
  for (const record of f.queued) {
    const accepted =
      record.sourcePreparationOwner === undefined
        ? true
        : await record.sourcePreparationOwner.prepareDispatch(record, ac.signal);
    if (accepted) {
      observed.push(
        record.stateful.payloadDescriptor.packetName === SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
          ? 'disconnect'
          : record.stateful.payloadDescriptor.packetName
      );
    }
  }

  assert.equal(storeCalls, 0);
  assert.deepEqual(observed, ['Relay1', 'disconnect']);
  assert.deepEqual(f.queued[0].ingress.requestSource, {
    ownerId: SESSION_OWNER_ID,
    leaseGeneration: SESSION_OWNER_LEASE_GEN,
    nodeRid: SOURCE.rid,
    nodeGeneration: SOURCE.generation
  });
});

test('bound session Send records refreshed session owner lease generation from current binding snapshot', async (t) => {
  let storeCalls = 0;
  const f = createFixture(t, {
    requestSourceAcceptance: () => {
      storeCalls += 1;
      return undefined;
    }
  });

  f.runtime.refreshSessionOwnerLeases([
    {
      rid: SOURCE.rid,
      lifecycleGeneration: SOURCE.generation,
      ownerId: SESSION_OWNER_ID,
      leaseGeneration: 15n
    }
  ]);

  await f.receiveActorSend({
    packetName: 'RelayRefreshed',
    boundSession: { sessionRid: SESSION_RID, bindingGeneration: BINDING_GENERATION, sequence: 1n }
  });
  assert.equal(f.queued.length, 1);

  const ac = new AbortController();
  const accepted = await f.queued[0].sourcePreparationOwner.prepareDispatch(f.queued[0], ac.signal);
  assert.equal(accepted, true);
  assert.equal(storeCalls, 0);
  assert.deepEqual(f.queued[0].ingress.requestSource, {
    ownerId: SESSION_OWNER_ID,
    leaseGeneration: 15n,
    nodeRid: SOURCE.rid,
    nodeGeneration: SOURCE.generation
  });
});

test('bound session Send with mismatched identity falls through to Store and downstream rejects stale lifecycle generation', async (t) => {
  let storeCalls = 0;
  const f = createFixture(t, {
    requestSourceAcceptance: () => {
      storeCalls += 1;
      return undefined;
    }
  });

  // Wrong lifecycle generation (hop 0) must be rejected downstream by acceptBoundSessionSequence.
  await f.receiveActorSend({
    packetName: 'WrongGen',
    boundSession: {
      sessionRid: SESSION_RID,
      bindingGeneration: BINDING_GENERATION,
      sequence: 1n
    },
    source: { rid: SOURCE.rid, generation: SOURCE.generation + 1n }
  });
  assert.equal(f.queued.length, 0);

  // Wrong sourceNodeRid (hop 0) must be rejected downstream.
  await f.receiveActorSend({
    packetName: 'WrongNode',
    boundSession: {
      sessionRid: SESSION_RID,
      bindingGeneration: BINDING_GENERATION,
      sequence: 1n
    },
    source: { rid: 'other-node', generation: SOURCE.generation }
  });
  assert.equal(f.queued.length, 0);

  // If the local binding changes before source preparation, fast path must not match and must fall through to Store.
  await f.receiveActorSend({
    packetName: 'StaleBeforePrep',
    boundSession: {
      sessionRid: SESSION_RID,
      bindingGeneration: BINDING_GENERATION,
      sequence: 1n
    }
  });
  assert.equal(f.queued.length, 1);
  f.runtime.restoreActorSessionBinding(
    ACTOR,
    SOURCE.rid,
    SESSION_RID,
    BINDING_GENERATION + 1n,
    {
      sessionOwnerNodeGeneration: SOURCE.generation,
      sessionOwnerId: SESSION_OWNER_ID,
      sessionOwnerLeaseGeneration: SESSION_OWNER_LEASE_GEN
    }
  );
  const ac = new AbortController();
  const staleAccepted = await f.queued[0].sourcePreparationOwner.prepareDispatch(
    f.queued[0],
    ac.signal
  );
  assert.equal(staleAccepted, false);
  assert.equal(storeCalls, 1);

  // Non-bound Send still goes through Store lookup (unchanged).
  await f.receiveActorSend({
    packetName: 'UnboundSend',
    boundSession: undefined
  });
  assert.equal(f.queued.length, 2);
  const unboundAccepted = await f.queued[1].sourcePreparationOwner.prepareDispatch(
    f.queued[1],
    ac.signal
  );
  assert.equal(unboundAccepted, false);
  assert.equal(storeCalls, 2);
});

test('fast-path bound session Send and disconnect do not overtake an earlier message waiting on Store', async (t) => {
  const storeWait = deferred();
  let storeCalls = 0;
  const f = createFixture(t, {
    requestSourceAcceptance: () => {
      storeCalls += 1;
      return storeWait.promise;
    }
  });

  await f.receiveActorSend({ packetName: 'StoreWaitSend', boundSession: undefined });
  await f.receiveActorSend({
    packetName: 'FastBoundSend',
    boundSession: { sessionRid: SESSION_RID, bindingGeneration: BINDING_GENERATION, sequence: 1n }
  });
  await f.receiveDisconnect();
  assert.equal(f.queued.length, 3);

  const dispatched = [];
  const owner = {
    ownerKind: 1,
    domain: ReadyDomain.Application,
    ordinaryIngressPreAdmitted: true,
    spotId: null,
    actor: ACTOR
  };
  const records = f.queued.map((queuedRecord) => ({
    kind: 1,
    operationKind: 0,
    packetName:
      queuedRecord.stateful.payloadDescriptor.packetName === SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
        ? 'disconnect'
        : queuedRecord.stateful.payloadDescriptor.packetName,
    sourceNodeRid: SOURCE.rid,
    parts: [],
    applicationJobPermit: {
      isReleased: false,
      markApplicationQueued() {},
      releaseBeforeHandler() {},
      releaseAfterInternalProcessing() {},
      close() {}
    },
    prepareDispatch:
      queuedRecord.sourcePreparationOwner === undefined
        ? undefined
        : (signal) => queuedRecord.sourcePreparationOwner.prepareDispatch(queuedRecord, signal)
  }));
  const claims = [{ owner, records }];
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
            release() {}
          };
        },
        close() {}
      };
    },
    createReceiveBatch() {
      return { records: [], reset() {}, close() {} };
    }
  };
  const pump = new ZLinkMeshDispatchPump(node, {
    applicationJobQueue: f.jobs,
    dispatch: (_owner, record) => {
      dispatched.push(record.packetName);
    }
  });
  pump.start();
  t.after(() => pump.dispose());

  readyHandler(ReadyDomain.Application);
  await settled();
  assert.equal(storeCalls, 1);
  assert.deepEqual(dispatched, []);

  storeWait.resolve({
    ownerId: 'other-owner',
    leaseGeneration: 1n,
    nodeRid: SOURCE.rid,
    nodeGeneration: SOURCE.generation
  });
  await settled();
  assert.equal(storeCalls, 1);
  assert.deepEqual(dispatched, ['StoreWaitSend', 'FastBoundSend', 'disconnect']);
});
