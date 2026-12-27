'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ServiceWireFrameworkErrorCode: code
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  SubmitResult,
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { createAbortError } = require('../../packages/framework/dist/runtime/abort');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotKind,
  ZLinkHostServiceRelocationRuntime,
  ZLinkRuntimeAdmissionGate,
  ZLinkFrameworkInternalErrorKind,
  frameworkRelocationFailureCode,
  internalFrameworkErrorKindFromWireFailureCode,
  wireReplyFailureException,
  relocationFailedFailureCode
} = require('../../packages/framework/dist/internal');
const relocationHostModule = require('../../packages/framework/dist/runtime/host/service-relocation-host-runtime');
const {
  ZLinkRemoteActorJoinReceiver
} = require('../../packages/framework/dist/runtime/host/remote-actor-join-receiver');
const {
  decodeServiceRelocationControlResponse,
  encodeServiceRelocationControlRequest
} = require('../../packages/framework/dist/runtime/host/service-relocation-control');
const relocationControlIngress = require('./helpers/relocation-control-ingress');

function createDeferred() {
  let resolve;
  const promise = new Promise((resolvePromise) => { resolve = resolvePromise; });
  return { promise, resolve };
}

function waitForReply(promise, timeoutMs) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`Timed out waiting for relocation reply after ${timeoutMs} ms.`));
    }, timeoutMs);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

function makePrepare(low = 201n) {
  return {
    kind: 'prepare',
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    relocation: { high: 127n, low },
    targetAttemptGeneration: 1n,
    coordinator: {
      ownerId: 'source-owner',
      leaseGeneration: 3n,
      nodeRid: 'source',
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'source-v1'
    },
    target: {
      nodeRid: 'target',
      nodeGeneration: 6n,
      ownerId: 'target-owner',
      ownerLeaseGeneration: 14n
    },
    initiatorRole: 'source',
    object: {
      kind: 'actor',
      actorId: 'actor-join-error',
      objectGeneration: 5n,
      expectedAuthorityOwnerGeneration: 11n
    },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 2n,
    payloadTotalLength: 24n,
    payloadChunkCount: 1,
    payloadChecksumCrc32c: 123,
    applicationVersion: 4n
  };
}

function makeJoinInput() {
  return {
    meshName: 'mesh-a',
    actor: { context: { actorId: 'actor-join-error', meshName: 'mesh-a' } },
    state: {
      actorId: 'actor-join-error',
      actorType: 'Player',
      meshName: 'mesh-a',
      spotId: 'spot-source',
      spotMembershipEpoch: 1n,
      nativeActorRef: { actorId: 'actor-join-error', generation: 5n, nodeRid: 'source' }
    },
    target: {
      spotId: 'spot-target',
      targetNodeRid: 'target',
      targetNodeGeneration: 6n,
      targetSpotGeneration: 4n,
      spotKind: ZLinkSpotKind.User
    },
    relocationId: '00000000-0000-0000-0000-000000000201',
    operationId: { high: 1n, low: 2n },
    completionRequested: false
  };
}

function prepareKey(prepare) {
  return `${prepare.relocation.high}:${prepare.relocation.low}:${prepare.targetAttemptGeneration}`;
}

function createTargetRuntime(options = {}) {
  return new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    meshNode: () => ({
      status: () => ({ routingId: 'target', lifecycleGeneration: 6n })
    }),
    currentOwner: () => ({ ownerId: 'target-owner', leaseGeneration: 14n }),
    localDescriptor: () => ({ applicationVersion: 4n }),
    ...options
  });
}

function dispatchPrepare(runtime, prepare, sent, signal, onSent) {
  const bytes = encodeServiceRelocationControlRequest(prepare);
  const record = relocationControlIngress({
    kind: ReceiveKind.NodeRequest,
    sourceNodeRid: 'source',
    parts: [{ data: () => bytes, close() {} }],
    reply: (reply) => {
      sent.push(Buffer.from(Array.isArray(reply) ? reply[0] : reply));
      onSent?.();
      return SubmitResult.Ok;
    }
  });
  return runtime.tryHandleControl('mesh-a', record, signal);
}

function callerExceptionFromFailureCode(failureCode) {
  const internalKind = internalFrameworkErrorKindFromWireFailureCode(failureCode);
  assert.ok(internalKind !== undefined, `unexpected wire failureCode ${failureCode}`);
  return wireReplyFailureException(RequestResult.InternalError, failureCode, 'fixture');
}

// Sender-side liveDescriptors validation
for (const [label, descriptors] of [
  ['missing target descriptor', []],
  [
    'changed target lifecycleGeneration',
    [
      {
        rid: 'target',
        lifecycleGeneration: 99n,
        ownerId: 'target-owner',
        leaseGeneration: 14n,
        applicationVersion: 4n,
        entrySpotId: 'entry-target'
      }
    ]
  ]
]) {
  test(`relocateActorJoin throws Unavailable on ${label}`, async () => {
    const runtime = new ZLinkHostServiceRelocationRuntime({
      spotManager: () => undefined,
      liveDescriptors: async () => descriptors
    });
    try {
      await assert.rejects(
        () => runtime.relocateActorJoin(makeJoinInput()),
        (error) => {
          assert.ok(
            error instanceof ZLinkFrameworkException,
            `expected ZLinkFrameworkException, got ${error?.constructor?.name}: ${error}`
          );
          assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
          return true;
        }
      );
    } finally {
      await runtime.dispose();
    }
  });
}

// Remote Join overlapping with target shutdown or unavailable Store
test('remote Join receiver classifies shutdown and store loss as routeNotConnected/Unavailable', async () => {
  const join = {
    actorId: 'actor-join-error',
    actorNodeRid: 'source',
    actorGeneration: 5n,
    actorNodeGeneration: 2n,
    expectedAuthorityOwnerGeneration: 11n,
    expectedOwnerLeaseGeneration: 3n
  };
  const actorManager = () => ({ requireRelocationActorFactory() {} });
  const spotManager = () => undefined;

  const missingStoreReceiver = new ZLinkRemoteActorJoinReceiver({
    actorManager,
    spotManager,
    authorityStore: () => undefined
  });
  await assert.rejects(
    () => missingStoreReceiver.prepareCanonicalActorJoin(join),
    (error) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      return true;
    }
  );

  const failingStoreReceiver = new ZLinkRemoteActorJoinReceiver({
    actorManager,
    spotManager,
    authorityStore: () => ({
      async readAuthority() {
        throw new Error('store shutdown');
      }
    })
  });
  await assert.rejects(
    () => failingStoreReceiver.prepareCanonicalActorJoin(join),
    (error) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      return true;
    }
  );

  const admission = new ZLinkRuntimeAdmissionGate();
  admission.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.RuntimeShutdown);
  const shutdownReceiver = new ZLinkRemoteActorJoinReceiver({
    actorManager,
    spotManager,
    authorityStore: () => undefined,
    admission
  });
  await assert.rejects(
    () => shutdownReceiver.prepareCanonicalActorJoin(join),
    (error) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.ShuttingDown);
      const wireCode = frameworkRelocationFailureCode(error);
      assert.equal(wireCode, code.routeNotConnected);
      assert.equal(
        callerExceptionFromFailureCode(wireCode).kind,
        ZLinkFrameworkErrorKind.Unavailable
      );
      return true;
    }
  );
});

// Target already sealed for shutdown rejects received PREPARE with routeNotConnected -> Unavailable
test('shutdown-sealed target replies routeNotConnected and caller maps it to Unavailable', async () => {
  const runtime = createTargetRuntime({ shutdownRequested: AbortSignal.abort });
  const sent = [];
  const replySent = createDeferred();
  const prepare = makePrepare(203n);
  try {
    await dispatchPrepare(runtime, prepare, sent, undefined, replySent.resolve);
    await waitForReply(replySent.promise, 1_000);
    assert.equal(sent.length, 1);
    const response = decodeServiceRelocationControlResponse(sent[0]);
    assert.equal(response.kind, 'failed');
    assert.equal(response.failureCode, code.routeNotConnected);
    assert.equal(
      callerExceptionFromFailureCode(response.failureCode).kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
  } finally {
    await runtime.dispose();
  }
});

// Pending assembly failed by drainTargetAttempts() and dispose()
test('drainTargetAttempts fails pending assembly with ShuttingDown and replies routeNotConnected', async () => {
  const runtime = createTargetRuntime();
  const sent = [];
  const replySent = createDeferred();
  const prepare = makePrepare(204n);
  try {
    await dispatchPrepare(runtime, prepare, sent, undefined, replySent.resolve);
    const pending = runtime.targetAssemblies.get(prepareKey(prepare));
    assert.ok(pending, 'expected pending payload assembly');
    const payloadPromise = pending.assembly.payload();
    payloadPromise.catch(() => {});

    await runtime.drainTargetAttempts();
    await assert.rejects(
      () => payloadPromise,
      (error) => {
        assert.ok(
          error instanceof ZLinkFrameworkException,
          `expected ZLinkFrameworkException, got ${error?.constructor?.name}: ${error}`
        );
        assert.equal(error.kind, ZLinkFrameworkErrorKind.ShuttingDown);
        return true;
      }
    );
    await waitForReply(replySent.promise, 1_000);
    assert.equal(sent.length, 1);
    const response = decodeServiceRelocationControlResponse(sent[0]);
    assert.equal(response.kind, 'failed');
    assert.equal(response.failureCode, code.routeNotConnected);
    assert.equal(
      callerExceptionFromFailureCode(response.failureCode).kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
  } finally {
    await runtime.dispose();
  }
});

test('dispose fails pending assembly directly with ShuttingDown', async (t) => {
  const runtime = createTargetRuntime();
  const sent = [];
  const replySent = createDeferred();
  const prepare = makePrepare(205n);
  const drainError = new Error('forced drain rejection');
  try {
    await dispatchPrepare(runtime, prepare, sent, undefined, replySent.resolve);
    const pending = runtime.targetAssemblies.get(prepareKey(prepare));
    assert.ok(pending, 'expected pending payload assembly');
    const payloadPromise = pending.assembly.payload();
    payloadPromise.catch(() => {});

    t.mock.method(runtime, 'drainTargetAttempts', async () => {
      throw drainError;
    });
    await assert.rejects(() => runtime.dispose(), (error) => error === drainError);
    await assert.rejects(
      () => payloadPromise,
      (error) => {
        assert.ok(
          error instanceof ZLinkFrameworkException,
          `expected ZLinkFrameworkException, got ${error?.constructor?.name}: ${error}`
        );
        assert.equal(error.kind, ZLinkFrameworkErrorKind.ShuttingDown);
        return true;
      }
    );
    await waitForReply(replySent.promise, 1_000);
    assert.equal(sent.length, 1);
    const response = decodeServiceRelocationControlResponse(sent[0]);
    assert.equal(response.kind, 'failed');
    assert.equal(response.failureCode, code.routeNotConnected);
    assert.equal(
      callerExceptionFromFailureCode(response.failureCode).kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
  } finally {
    t.mock.restoreAll();
    await runtime.dispose();
  }
});

// Cancellation and runtime-stop errors map to routeNotConnected; untyped Error stays requestFailed
test('relocationFailedFailureCode maps AbortError and runtime-stop errors to routeNotConnected', () => {
  assert.equal(
    relocationFailedFailureCode(new DOMException('The operation was aborted.', 'AbortError')),
    code.routeNotConnected
  );
  assert.equal(relocationFailedFailureCode(createAbortError()), code.routeNotConnected);
  const StoppedError = relocationHostModule.ServiceRelocationRuntimeStoppedError;
  assert.equal(typeof StoppedError, 'function', 'ServiceRelocationRuntimeStoppedError must be exported');
  assert.equal(relocationFailedFailureCode(new StoppedError()), code.routeNotConnected);
  assert.equal(
    callerExceptionFromFailureCode(relocationFailedFailureCode(new StoppedError())).kind,
    ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(
    relocationFailedFailureCode(new Error('untyped restore failure')),
    code.requestFailed
  );
});

test('external AbortError during pending assembly replies routeNotConnected -> Unavailable', async () => {
  const runtime = createTargetRuntime();
  const sent = [];
  const replySent = createDeferred();
  const prepare = makePrepare(206n);
  const controller = new AbortController();
  try {
    await dispatchPrepare(runtime, prepare, sent, controller.signal, replySent.resolve);
    const pending = runtime.targetAssemblies.get(prepareKey(prepare));
    assert.ok(pending, 'expected pending payload assembly');
    controller.abort();
    await waitForReply(replySent.promise, 1_000);
    assert.equal(sent.length, 1);
    const response = decodeServiceRelocationControlResponse(sent[0]);
    assert.equal(response.kind, 'failed');
    assert.equal(response.failureCode, code.routeNotConnected);
    assert.equal(
      callerExceptionFromFailureCode(response.failureCode).kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
  } finally {
    await runtime.dispose();
  }
});
