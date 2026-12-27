'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkRuntimeState,
  ZLinkSpotKind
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
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');

const ACTOR_ID = 'alice';
const ACTOR_TYPE = 'player';

function authoritySnapshot(state, stableType = ACTOR_TYPE, objectGeneration = 1n) {
  const owner = { ownerId: 'owner', leaseGeneration: 3n };
  return {
    kind: 'snapshot',
    objectGeneration,
    authorityOwnerGeneration: 1n,
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    storeVersion: { value: `version-${state}` },
    pendingCreation: state === 'creating' ? { reservationId: 'reservation-1' } : undefined,
    payload: encodeActorAuthorityIdentity({
      actorType: stableType,
      actor: {
        actorId: ACTOR_ID,
        objectGeneration,
        meshName: 'play',
        nodeRid: 'target'
      },
      meshName: 'play',
      ownerNodeGeneration: 4n,
      owner,
      state,
      spotId: 'entry',
      spotGeneration: 4n,
      spotKind: ZLinkSpotKind.Entry
    }),
    allocation: {
      state: state === 'creating' ? 'reserved' : 'active',
      objectKind: 'actor',
      stableType,
      descriptor: { meshName: 'play', rid: 'target' },
      descriptorLifecycleGeneration: 4n,
      capacity: { actors: 1, spots: 0 }
    }
  };
}

function createCoordinator(
  readAuthority,
  onCreate = () => assert.fail('unexpected remote creation')
) {
  return new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return readAuthority();
      },
      async reserve() {
        assert.fail('only the target may reserve an Actor');
      },
      async releaseEndedReservation() {
        assert.fail('a live owner still holds the reservation');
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
    remoteCreate: async () => {
      onCreate();
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: { actorId: ACTOR_ID, generation: 2n, nodeRid: 'target' }
        }
      };
    }
  });
}

function createActor(coordinator, timeoutMs = 1000) {
  return coordinator.create(ACTOR_ID, ACTOR_TYPE, true, 'play', Buffer.from('{}'), timeoutMs);
}

test('Actor Create returns AlreadyExists immediately for a live Closing record', async (t) => {
  let readCalls = 0;
  const scheduledDelays = [];
  const originalSetTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (fn, delay, ...args) => {
    scheduledDelays.push(delay);
    return originalSetTimeout(fn, delay, ...args);
  });
  const coordinator = createCoordinator(() => {
    readCalls += 1;
    return authoritySnapshot('closing');
  });
  await assert.rejects(
    () => createActor(coordinator, 1000),
    (error) => error.kind === ZLinkFrameworkErrorKind.AlreadyExists
  );
  assert.equal(readCalls, 1);
  assert.deepEqual(scheduledDelays, [1000]);
});

test('Actor Create waits for Creating to become Ready or Missing', async () => {
  for (const nextState of ['ready', 'missing']) {
    const observedStates = [];
    let state = 'creating';
    const coordinator = createCoordinator(
      () => {
        observedStates.push(state);
        if (state === 'creating') {
          state = nextState;
          return authoritySnapshot('creating');
        }
        if (state === 'missing') return { kind: 'missing' };
        return authoritySnapshot('ready', ACTOR_TYPE, nextState === 'missing' ? 2n : 1n);
      },
      () => {
        assert.equal(state, 'missing');
        observedStates.push('remoteCreate');
        state = 'ready';
      }
    );

    if (nextState === 'ready') {
      await assert.rejects(
        () => createActor(coordinator),
        (error) => error.kind === ZLinkFrameworkErrorKind.AlreadyExists
      );
      assert.deepEqual(observedStates, ['creating', 'ready']);
    } else {
      const result = await createActor(coordinator);
      assert.equal(result.status, 'created');
      assert.equal(result.actor.objectGeneration, 2n);
      assert.deepEqual(observedStates, ['creating', 'missing', 'remoteCreate', 'ready']);
    }
  }
});

test('Actor Create returns TypeMismatch for a different type in every record state', async () => {
  for (const state of ['creating', 'ready', 'closing']) {
    const coordinator = createCoordinator(() => authoritySnapshot(state, 'spectator'));

    await assert.rejects(
      () => createActor(coordinator),
      (error) => error.kind === ZLinkFrameworkErrorKind.TypeMismatch
    );
  }
});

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
