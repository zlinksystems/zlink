'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkSpotKind
} = require('../../packages/framework/dist');

const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');

const ACTOR_ID = 'alice';
const ACTOR_TYPE = 'player';

function authoritySnapshot(state, stableType = ACTOR_TYPE) {
  const owner = { ownerId: 'owner', leaseGeneration: 3n };
  return {
    kind: 'snapshot',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    storeVersion: { value: `version-${state}` },
    pendingCreation:
      state === 'creating'
        ? {
            reservationId: 'reservation-1',
            requestContentReference: 'record-v1',
            requestSha256: Buffer.alloc(32),
            requestEncodedSize: 0n
          }
        : undefined,
    payload: encodeActorAuthorityIdentity({
      actorType: stableType,
      actor: {
        actorId: ACTOR_ID,
        objectGeneration: 1n,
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

function createCoordinator(readAuthority, overrides = {}) {
  return new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return readAuthority();
      },
      async reserve() {
        return { kind: 'alreadyExists' };
      },
      async abort() {
        return { kind: 'aborted' };
      },
      async completeCreation() {
        return { kind: 'created', ready: authoritySnapshot('ready') };
      },
      async readCreationTerminal() {
        return { kind: 'missing' };
      },
      ...overrides.store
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
    remoteCreate: async () => ({
      terminalResult: 0,
      failureCode: 0,
      tail: {
        kind: 'actorCreate',
        createResult: 'created',
        actor: { actorId: ACTOR_ID, generation: 2n, nodeRid: 'target' }
      }
    })
  });
}

function createActor(coordinator, timeoutMs = 1000) {
  return coordinator.create(ACTOR_ID, ACTOR_TYPE, true, 'play', Buffer.from('{}'), timeoutMs);
}

test('Actor Create returns AlreadyExists immediately for a live Closing record', async (t) => {
  let readCalls = 0;
  let reserveCalls = 0;
  let releaseCalls = 0;
  const scheduledDelays = [];
  const originalSetTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (fn, delay, ...args) => {
    scheduledDelays.push(delay);
    return originalSetTimeout(fn, delay, ...args);
  });
  const coordinator = createCoordinator(
    () => {
      readCalls += 1;
      return authoritySnapshot('closing');
    },
    {
      store: {
        async releaseEndedReservation() {
          releaseCalls += 1;
          return false;
        },
        async reserve() {
          reserveCalls += 1;
          return { kind: 'alreadyExists' };
        }
      }
    }
  );
  await assert.rejects(
    () => createActor(coordinator, 1000),
    (error) => error.kind === ZLinkFrameworkErrorKind.AlreadyExists
  );
  assert.equal(readCalls, 1);
  assert.equal(releaseCalls, 0);
  assert.equal(reserveCalls, 0);
  assert.deepEqual(scheduledDelays, [1000]);
});

test('Actor Create waits for Creating to become Ready or Missing', async () => {
  for (const nextState of ['ready', 'missing']) {
    const observedStates = [];
    let releaseCalls = 0;
    let reserveCalls = 0;
    const reserved = { kind: 'reserved', creating: authoritySnapshot('creating') };
    const coordinator = createCoordinator(
      () => {
        if (observedStates.length === 0) {
          observedStates.push('creating');
          return authoritySnapshot('creating');
        }
        observedStates.push(nextState);
        return nextState === 'ready' ? authoritySnapshot('ready') : { kind: 'missing' };
      },
      {
        store: {
          async releaseEndedReservation() {
            releaseCalls += 1;
            return false;
          },
          async reserve() {
            reserveCalls += 1;
            return reserved;
          }
        }
      }
    );

    if (nextState === 'ready') {
      await assert.rejects(
        () => createActor(coordinator),
        (error) => error.kind === ZLinkFrameworkErrorKind.AlreadyExists
      );
      assert.deepEqual(observedStates, ['creating', 'ready']);
      assert.equal(releaseCalls, 1);
      assert.equal(reserveCalls, 0);
    } else {
      const result = await createActor(coordinator);
      assert.equal(result.status, 'created');
      assert.deepEqual(observedStates, ['creating', 'missing']);
      assert.equal(releaseCalls, 1);
      assert.equal(reserveCalls, 1);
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
      requestContentReference: 'record-v1',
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
      requestContentReference: 'record-v1',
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
      async readCreationRequest() {
        return requestPayload;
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
