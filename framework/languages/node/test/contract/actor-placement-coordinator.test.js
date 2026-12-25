'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkRuntimeState
} = require('../../packages/framework/dist');
const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  encodeCreationOperationTerminal
} = require('../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const {
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkUnconfirmedReservationTracker
} = require('../../packages/framework/dist/runtime/locations/target-creation-settlement');

test('Actor create caller returns at its deadline while remote create reply is delayed', async () => {
  const timeoutMs = 40;
  const COMPLETION_TOLERANCE_MS = 1000;
  const startedAt = performance.now();
  let authority = { kind: 'missing' };
  let creationTerminal = { kind: 'missing' };
  let operation;
  const storeCalls = { reserve: [], abort: [], completeCreation: [] };
  const ready = deferred();
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return authority;
      },
      async reserve(request) {
        storeCalls.reserve.push(request);
        return { kind: 'placementCapacityExhausted' };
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
    (error) => assert.equal(error.kind, ZLinkFrameworkErrorKind.DeadlineExceeded)
  );
  assert.ok(performance.now() - startedAt <= timeoutMs + COMPLETION_TOLERANCE_MS);
  authority = { kind: 'snapshot', allocation: { state: 'active' } };
  creationTerminal = {
    kind: 'found',
    terminalEnvelope: encodeCreationOperationTerminal({
      terminalResult: RequestResult.Ok,
      failureCode: ServiceWireFrameworkErrorCode.none,
      creation: { createResult: 'created', actor: { actorId: 'alice', objectGeneration: 1n } }
    })
  };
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
  assert.equal(storeCalls.reserve.length, 0);
  assert.equal(storeCalls.abort.length, 0);
  assert.equal(storeCalls.completeCreation.length, 0);
});

function deferred() {
  let resolve;
  const promise = new Promise((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

test('remote Actor callback failure records typed failed terminal and removes reservation', async () => {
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
    pendingCreation: { reservationId: 'reservation-1' },
    storeNow: new Date()
  };
  const completions = [];
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return { kind: 'missing', storeNow: new Date() };
      },
      async readCreationTerminal() {
        return { kind: 'missing', storeNow: new Date() };
      },
      async reserve(request) {
        return {
          kind: 'reserved',
          reservationId: request.reservationId,
          creating: {
            ...snapshot,
            pendingCreation: { reservationId: request.reservationId }
          }
        };
      },
      async completeCreation(request) {
        completions.push(request);
        return {
          kind: 'failed',
          terminal: {
            ...request.completion.terminal,
            expiresAt: new Date(Date.now() + 300_000),
            storeNow: new Date()
          }
        };
      }
    },
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    targetHost: () => ({
      meshName: 'profile',
      nodeRid: 'api-a',
      nodeGeneration: 9n,
      entrySpotId: 'entry-a',
      owner: () => ({ ownerId: 'owner-a', leaseGeneration: 3n }),
      state: () => ZLinkFrameworkRuntimeState.Serving,
      canHostActor: () => true
    }),
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  const record = {
    actorId: 'failed',
    stableType: 'Config6Actor',
    correlation: 4n,
    operation: { high: 1n, low: 2n },
    sourceNodeRid: 'caller',
    sourceNodeGeneration: 1n,
    targetNodeRid: 'api-a',
    targetNodeGeneration: 9n,
    payloadDescriptor: {
      packetName: 'ZLinkFrameworkCreationRequest',
      contentType: 'application/octet-stream'
    },
    deadlineUnixMs: BigInt(Date.now() + 1000)
  };

  await assert.rejects(
    () =>
      coordinator.handleRemoteCreate(
        record,
        Buffer.from('{}'),
        async () => ({ result: 'failed', error: new Error('factory failed') }),
        new AbortController().signal,
        'profile'
      ),
    /factory failed/
  );

  assert.equal(completions.length, 1);
  assert.equal(completions[0].completion.kind, 'failed');
  assert.equal(completions[0].expectedStoreVersion, 'version-1');
});
