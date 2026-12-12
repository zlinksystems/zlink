'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');

const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  encodeLocationCreationContent
} = require('../../packages/framework/dist/runtime/locations/creation-content-reference');

test('Actor create caller returns at its deadline while Ready commit reply is delayed', async () => {
  const timeoutMs = 40;
  const COMPLETION_TOLERANCE_MS = 1000; // Allows CI scheduling delay while still bounding the 40 ms deadline.
  const startedAt = performance.now();
  let authority = { kind: 'missing' };
  let creationTerminal = { kind: 'missing' };
  let operation;
  const storeCalls = { reserve: [], abort: [], completeCreation: [] };
  const ready = deferred();
  const creating = {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 2n,
    ownerId: 'owner',
    ownerLeaseGeneration: 3n,
    storeVersion: { value: 'version-1' },
    pendingCreation: {
      reservationId: 'reservation-1',
      requestContentReference: Buffer.alloc(0),
      requestSha256: Buffer.alloc(32),
      requestEncodedSize: 0n
    }
  };
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return authority;
      },
      async reserve(request) {
        storeCalls.reserve.push(request);
        return { kind: 'reserved', creating };
      },
      async abort(request) {
        storeCalls.abort.push(request);
        return { kind: 'aborted' };
      },
      async completeCreation(request) {
        storeCalls.completeCreation.push(request);
        return { kind: 'created', ready: authority };
      },
      async readCreationTerminal(requestedOperation) {
        return creationTerminal.kind === 'found' &&
          requestedOperation.sourceNodeRid === operation.sourceNodeRid &&
          requestedOperation.sourceNodeGeneration === operation.sourceNodeGeneration &&
          requestedOperation.operationId.high === operation.operationId.high &&
          requestedOperation.operationId.low === operation.operationId.low
          ? creationTerminal
          : { kind: 'missing' };
      }
    },
    target: async () => ({
      meshName: 'play',
      nodeRid: 'target',
      nodeGeneration: 4n,
      entrySpotId: 'entry',
      owner: { ownerId: 'owner', leaseGeneration: 3n },
      isLocal: false,
      sourceNodeRid: 'source',
      sourceNodeGeneration: 1n
    }),
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    remoteCreate: async (_meshName, _targetNodeRid, request) => {
      operation = {
        sourceNodeRid: request.sourceNodeRid,
        sourceNodeGeneration: request.sourceNodeGeneration,
        operationId: request.operation
      };
      return ready.promise;
    }
  });
  const caller = coordinator.create('alice', 'player', false, 'play', Buffer.from('{}'), timeoutMs);
  await caller.then(
    () => assert.fail('caller should reject at its deadline'),
    (error) => error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.ok(performance.now() - startedAt <= timeoutMs + COMPLETION_TOLERANCE_MS);
  // Store has accepted Ready and the terminal, but the remote CAS response remains unresolved.
  authority = { kind: 'snapshot', allocation: { state: 'active' } };
  creationTerminal = { kind: 'found', terminalEnvelope: Buffer.from('Created') };
  ready.resolve({
    terminalResult: 0,
    failureCode: 0,
    tail: {
      kind: 'actorCreate',
      createResult: 'created',
      actor: { actorId: 'alice', generation: 1n, nodeRid: 'target' }
    }
  });
  await ready.promise;
  assert.equal((await coordinator.options.store.readAuthority()).allocation.state, 'active');
  const replayed = await coordinator.options.store.readCreationTerminal(operation);
  assert.equal(replayed.kind, 'found');
  assert.equal(replayed.terminalEnvelope.toString(), 'Created');
  assert.equal(storeCalls.reserve.length, 1);
  assert.equal(storeCalls.abort.length, 0, 'late accepted authority must not be rolled back');
  assert.equal(
    storeCalls.completeCreation.length,
    0,
    'late accepted terminal must not be rewritten'
  );
});

function deferred() {
  let resolve;
  const promise = new Promise((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

test('remote Actor factory failure aborts the exact authority capacity reservation', async (t) => {
  const timeoutSpy = t.mock.method(globalThis, 'setTimeout');
  const requestPayload = Buffer.from('{}');
  const snapshot = {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 3n,
    storeVersion: { value: 'version-1' },
    payload: Buffer.alloc(0),
    allocation: {
      state: 'reserved',
      objectKind: 'actor',
      stableType: 'Config6Actor',
      descriptor: { meshName: 'profile', rid: 'api-a' },
      descriptorLifecycleGeneration: 9n,
      capacity: { actors: 1, spots: 0 }
    },
    pendingCreation: {
      reservationId: 'reservation-1',
      requestContentReference: encodeLocationCreationContent(requestPayload),
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
    }
  };
  const aborts = [];
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return snapshot;
      },
      async abort(request) {
        aborts.push(request);
        return { kind: 'aborted' };
      }
    }
  });
  const record = {
    actorId: 'failed',
    stableType: 'Config6Actor',
    correlation: 4n,
    operation: { high: 1n, low: 2n },
    sourceNodeRid: 'caller',
    sourceNodeGeneration: 1n,
    deadlineUnixMs: BigInt(Date.now() + 1000),
    reservation: {
      reservationId: 'reservation-1',
      expectedStoreVersion: 'version-1',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: 'api-a',
      targetNodeGeneration: 9n,
      targetOwnerId: 'owner-a',
      targetOwnerLeaseGeneration: 3n,
      pendingCapacityDelta: 1
    }
  };

  await assert.rejects(
    () =>
      coordinator.handleRemoteCreate(
        record,
        async () => {
          throw new Error('factory failed');
        },
        new AbortController().signal
      ),
    /factory failed/
  );
  assert.equal(timeoutSpy.mock.calls[0].arguments[1], 1000);

  assert.deepEqual(aborts, [
    {
      key: { kind: 'actor', globalId: 'failed' },
      reservationId: 'reservation-1',
      expectedStoreVersion: 'version-1',
      target: {
        meshName: 'profile',
        nodeRid: 'api-a',
        nodeLifecycleGeneration: 9n,
        owner: { ownerId: 'owner-a', leaseGeneration: 3n }
      }
    }
  ]);
});
