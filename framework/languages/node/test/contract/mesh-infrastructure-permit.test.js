const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  runWithApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/internal');
const { ZLinkFrameworkRuntimeHost } = require('../../packages/framework/dist/internal');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function queueWithOnePermit() {
  return new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 8n)
  );
}

test('canonical Actor Join returns the ingress permit before waiting for the Location Store', async () => {
  await checkJoinAdmission(true);
});

test('canonical Actor Join completes accepted work under Host relocation §15', async () => {
  await checkJoinAdmission(false);
});

async function checkJoinAdmission(success) {
  const queue = queueWithOnePermit();
  const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
  const admission = new ZLinkRuntimeAdmissionGate();
  const { ZLinkRouteMeshRuntimeCoordinator } = require('../../packages/framework/dist/internal');
  const runtime = new ZLinkRouteMeshRuntimeCoordinator({
    meshNames: ['mesh-a'],
    meshOptions: new Map([['mesh-a', {}]]),
    meshNode: () => undefined,
    admission,
    publishDraining: async () => {},
    publishHostDraining: async () => {},
    cleanupHostResources: async () => {}
  });
  runtime.markServing();
  let closes = 0;
  const claim = admission.claim.bind(admission);
  admission.claim = (...args) => {
    const work = claim(...args);
    return {
      close() {
        closes++;
        work.close();
      }
    };
  };
  const store = deferred();
  const entered = deferred();
  const activation = {
    domain: { kind: 'user' },
    spotId: 'spot-a',
    serial: { executeLifecycleOperation: async (callback) => callback() }
  };
  const manager = {
    activations: { resolve: () => activation },
    isSpotClosing: () => false,
    requireActorJoinTarget: DefaultZLinkSpotManager.prototype.requireActorJoinTarget,
    formalRemoteActorAdmissions: {
      fail: (id, error) => assert.equal(error, failure),
      beginProvisional: () => ({ record: {}, created: false }),
      finalizeProvisional: () => ({ result: { accepted: true } })
    },
    options: {
      admission,
      canonicalActorJoinResolver: () => {
        entered.resolve();
        return store.promise;
      }
    },
    dispatchMeshActorJoinCore: DefaultZLinkSpotManager.prototype.dispatchMeshActorJoinCore
  };
  const failure = new Error('Store unavailable');
  const replies = [];
  const request = ZLinkBufferMessage.from('join');
  const record = {
    kindData: {
      kind: 'actorControl',
      currentActor: { actorId: 'actor-a', nodeRid: 'node-a', generation: 1n },
      canonicalActorJoin: { handoffId: 'join-a', actorNodeRid: 'node-a' }
    },
    parts: [request],
    replyFailure: () => {
      replies.push('failure');
      return SubmitResult.Ok;
    },
    replyActorJoin: (status) => {
      replies.push(status);
      return SubmitResult.Ok;
    }
  };
  const first = await queue.acquire(undefined, 'remote');
  first.markApplicationQueued(0);
  const dispatch = runWithApplicationJobPermit(first, () =>
    DefaultZLinkSpotManager.prototype.dispatchMeshActorJoin.call(
      manager,
      'mesh-a',
      { spotId: 'spot-a' },
      record
    )
  );
  try {
    await entered.promise;
    assert.equal(admission.pending('mesh-a'), 1);
    assert.equal(queue.snapshot().permitsInUse, 0n);
    const next = await queue.acquire(undefined, 'remote');
    next.releaseAfterInternalProcessing();
  } finally {
    store.resolve(success ? { actorType: 'Player' } : Promise.reject(failure));
    await dispatch;
    request.close();
  }
  assert.deepEqual(replies, success ? [0] : ['failure']);
  const shutdown = new AbortController();
  const deadline = setTimeout(() => shutdown.abort(), 5000);
  try {
    const result = await runtime.shutdownHost(5000, shutdown.signal);
    assert.equal(result.kind, 'drained');
  } finally {
    clearTimeout(deadline);
  }
  assert.equal(admission.pending('mesh-a'), 0);
  assert.equal(closes, 1);
}

test('ActorBinding tombstone returns the ingress permit before remote binding retirement', async () => {
  const queue = queueWithOnePermit();
  const retired = deferred();
  const entered = deferred();
  const actor = { actorId: 'actor-a', nodeRid: 'node-a', generation: 1n };
  const binding = {
    kind: 'actorBinding',
    transition: 'tombstone',
    actor,
    actorNodeGeneration: 2n,
    authorityOwnerGeneration: 3n,
    sessionNodeRid: 'node-a',
    sessionOwnerNodeGeneration: 2n,
    sessionRid: 'session-a',
    bindingGeneration: 4n
  };
  const state = {
    nativeActorRef: actor,
    meshName: 'mesh-a',
    locationGeneration: 3n,
    isMoving: false,
    retireBoundSessionBinding() {}
  };
  const host = {
    dispatchMeshActorBinding: ZLinkFrameworkRuntimeHost.prototype.dispatchMeshActorBinding,
    actorManager: { getState: () => state },
    spotNodeRuntime: {
      meshNode: () => ({ status: () => ({ routingId: 'node-a', lifecycleGeneration: 2n }) })
    },
    streamBindingRuntime: {
      retireRemoteBinding: () => {
        entered.resolve();
        return retired.promise;
      }
    }
  };
  const record = {
    kind: ReceiveKind.ActorBinding,
    kindData: binding,
    reply: () => SubmitResult.Ok
  };
  const first = await queue.acquire(undefined, 'remote');
  first.markApplicationQueued(0);
  const dispatch = runWithApplicationJobPermit(first, () =>
    ZLinkFrameworkRuntimeHost.prototype.dispatchMeshRecord.call(
      host,
      () => 'remote',
      'mesh-a',
      {},
      record
    )
  );
  try {
    await entered.promise;
    assert.equal(queue.snapshot().permitsInUse, 0n);
    const next = await queue.acquire(undefined, 'remote');
    next.releaseAfterInternalProcessing();
  } finally {
    retired.resolve(true);
    await dispatch;
  }
});
