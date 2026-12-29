'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { ZLinkFrameworkErrorKind, ZLinkSpotKind } = require('../../packages/framework/dist');
const {
  ZLinkBackendResultError,
  SubmitResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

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
    shutdownSignal: overrides.shutdownSignal,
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
    remoteCreate:
      overrides.remoteCreate ??
      (async () => ({
        terminalResult: 0,
        failureCode: 0,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: { actorId: ACTOR_ID, generation: 2n, nodeRid: 'target' }
        }
      }))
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

test('Actor reservation outcome remains consistent', async () => {
  const aborts = [];
  const coordinator = createCoordinator(() => ({ kind: 'missing' }), {
    store: {
      async reserve() {
        return { kind: 'reserved', creating: authoritySnapshot('creating') };
      },
      async abort(request) {
        aborts.push(request);
        return { kind: 'aborted' };
      }
    },
    remoteCreate: async () => {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected, undefined, {
        phase: 'submit'
      });
    }
  });

  await assert.rejects(() => createActor(coordinator));
  assert.equal(aborts.length, 1);
});

test('Actor placement selection follows execution admission', async () => {
  const resumed = deferred();
  const waitEntered = deferred();
  let paused = false;
  let waitStarted = false;
  let targets = 0;
  let reserves = 0;
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return { kind: 'missing' };
      },
      async reserve() {
        reserves += 1;
        return { kind: 'reserved', creating: authoritySnapshot('creating') };
      },
      async readCreationTerminal() {
        return { kind: 'missing' };
      },
      async abort() {
        return { kind: 'aborted' };
      }
    },
    admission: {
      captureExecutionTerm: () => 1,
      checkExecutionTerm: () => (paused ? 'paused' : 'allowed'),
      waitForExecutionTerm: async () => {
        waitStarted = true;
        waitEntered.resolve();
        await resumed.promise;
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => {
      targets += 1;
      return {
        meshName: 'play',
        nodeRid: `target-${targets}`,
        nodeGeneration: 4n,
        entrySpotId: 'entry',
        owner: { ownerId: 'owner', leaseGeneration: 3n },
        isLocal: false,
        sourceNodeRid: 'source',
        sourceNodeGeneration: 1n
      };
    },
    remoteCreate: async (_meshName, targetNodeRid) => {
      if (targetNodeRid === 'target-1') {
        paused = true;
        return {
          terminalResult: RequestResult.InternalError,
          failureCode: ServiceWireFrameworkErrorCode.routeNotConnected
        };
      }
      return {
        terminalResult: 0,
        failureCode: 0,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: { actorId: ACTOR_ID, generation: 2n, nodeRid: targetNodeRid }
        }
      };
    }
  });

  const creation = createActor(coordinator);
  const progress = await Promise.race([
    waitEntered.promise.then(() => 'waiting'),
    creation.then(() => 'completed')
  ]);
  assert.equal(progress, 'waiting');
  assert.equal(waitStarted, true);
  assert.equal(targets, 1);
  assert.equal(reserves, 1);
  paused = false;
  resumed.resolve();
  const result = await creation;
  assert.equal(result.status, 'created');
  assert.equal(targets, 2);
  assert.equal(reserves, 2);
});

test('Actor creation keeps the accepted authority', async () => {
  const releaseReply = deferred();
  const commitEntered = deferred();
  const controller = new AbortController();
  const snapshot = authoritySnapshot('creating');
  const requestPayload = Buffer.from('{}');
  Object.assign(snapshot.pendingCreation, {
    requestSha256: createHash('sha256').update(requestPayload).digest(),
    requestEncodedSize: BigInt(requestPayload.length)
  });
  const calls = { abort: 0, commit: 0, commitSignal: 'unset', published: 0, reads: 0 };
  const coordinator = createCoordinator(() => snapshot, {
    store: {
      async readCreationRequest() {
        return requestPayload;
      },
      async readAuthority() {
        if (calls.commit > 0 && calls.reads++ === 0) throw new Error('first authority read failed');
        return snapshot;
      },
      async completeCreation(_request, signal) {
        calls.commit += 1;
        calls.commitSignal = signal;
        commitEntered.resolve();
        snapshot.allocation.state = 'active';
        await releaseReply.promise;
        if (signal?.aborted) throw signal.reason;
        throw new Error('commit response was lost');
      },
      async abort() {
        calls.abort += 1;
        return { kind: 'aborted' };
      }
    }
  });
  const record = {
    actorId: ACTOR_ID,
    stableType: ACTOR_TYPE,
    correlation: 7n,
    operation: { high: 1n, low: 8n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    reservation: {
      reservationId: 'reservation-1',
      expectedStoreVersion: snapshot.storeVersion.value,
      objectGeneration: snapshot.objectGeneration,
      authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n,
      targetOwnerId: snapshot.ownerId,
      targetOwnerLeaseGeneration: snapshot.ownerLeaseGeneration,
      pendingCapacityDelta: 1
    }
  };
  const target = coordinator.handleRemoteCreate(
    record,
    async () => ({
      result: 'created',
      actor: { actorId: ACTOR_ID, objectGeneration: 2n, nodeRid: 'target' },
      onPublished() {
        calls.published += 1;
      },
      entrySpotId: 'entry',
      entrySpotGeneration: 4n
    }),
    controller.signal
  );
  await commitEntered.promise;
  assert.equal(calls.commitSignal, undefined);
  controller.abort(new Error('request deadline'));
  releaseReply.resolve();

  const result = await target;
  assert.equal(result.terminalResult, 0);
  assert.equal(calls.commit, 1);
  assert.equal(calls.abort, 0);
  assert.equal(calls.published, 1);
  assert.equal(calls.reads, 2);
  assert.equal(snapshot.allocation.state, 'active');
});

for (const late of [false, true]) {
  test(`Actor Ready settlement stops Store calls on the host shutdown signal (late write=${late})`, async () => {
    const shutdown = new AbortController();
    let active = shutdown.signal;
    let rejectWrite;
    const blocked = new Promise((_, reject) => {
      rejectWrite = reject;
    });
    const readStarted = deferred();
    let terminalReads = 0;
    let terminalSignal;
    let abortCalls = 0;
    let abortSignal;
    const requestPayload = Buffer.from('{}');
    const authority = authoritySnapshot('creating');
    Object.assign(authority.pendingCreation, {
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
    });
    const coordinator = createCoordinator(() => authority, {
      shutdownSignal: () => active,
      store: {
        async readCreationRequest() {
          return requestPayload;
        },
        async completeCreation() {
          if (late) {
            readStarted.resolve();
            return blocked;
          }
          throw new Error('Ready reply lost');
        },
        async readCreationTerminal(_operation, signal) {
          terminalSignal = signal;
          terminalReads += 1;
          readStarted.resolve();
          if (terminalReads === 1) throw new Error('Location Store is disposed');
          return { kind: 'missing' };
        },
        async abort(_request, signal) {
          abortCalls += 1;
          abortSignal = signal;
          return { kind: 'aborted' };
        }
      }
    });
    const record = {
      actorId: ACTOR_ID,
      stableType: ACTOR_TYPE,
      correlation: 7n,
      operation: { high: 1n, low: 81n },
      sourceNodeRid: 'source',
      sourceNodeGeneration: 1n,
      deadlineUnixMs: BigInt(Date.now() + 10_000),
      reservation: {
        reservationId: 'reservation-1',
        expectedStoreVersion: authority.storeVersion.value,
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        targetNodeRid: 'target',
        targetNodeGeneration: 4n,
        targetOwnerId: 'owner',
        targetOwnerLeaseGeneration: 3n,
        pendingCapacityDelta: 1
      }
    };
    const pending = coordinator.handleRemoteCreate(
      record,
      async () => ({
        result: 'created',
        actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
        entrySpotId: 'entry',
        entrySpotGeneration: 4n
      }),
      new AbortController().signal
    );
    await readStarted.promise;
    shutdown.abort(new Error('host stopped'));
    active = undefined;
    if (late) {
      rejectWrite(new Error('Ready reply lost'));
    }
    await assert.rejects(pending, /host stopped/u);
    assert.equal(terminalReads, late ? 0 : 1);
    assert.equal(terminalSignal, late ? undefined : shutdown.signal);
    assert.equal(abortCalls, 0);
    assert.equal(abortSignal, undefined);
  });
}

test('Actor creation aborts an uncommitted Ready write so the same ID can be recreated', async () => {
  const requestPayload = Buffer.from('{}');
  let authority = authoritySnapshot('creating');
  Object.assign(authority.pendingCreation, {
    requestSha256: createHash('sha256').update(requestPayload).digest(),
    requestEncodedSize: BigInt(requestPayload.length)
  });
  let commits = 0;
  let aborts = 0;
  let materializations = 0;
  let discarded = 0;
  const coordinator = createCoordinator(() => authority, {
    store: {
      async readCreationRequest() {
        return requestPayload;
      },
      async completeCreation() {
        commits += 1;
        if (commits === 1) throw new Error('uncommitted write reply was lost');
        authority = authoritySnapshot('ready');
        return { kind: 'created', ready: authority };
      },
      async abort() {
        aborts += 1;
        authority = { kind: 'missing' };
        return { kind: 'aborted' };
      }
    }
  });
  const record = (reservationId, low) => ({
    actorId: ACTOR_ID,
    stableType: ACTOR_TYPE,
    correlation: 7n,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    reservation: {
      reservationId,
      expectedStoreVersion: 'version-creating',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n,
      targetOwnerId: 'owner',
      targetOwnerLeaseGeneration: 3n,
      pendingCapacityDelta: 1
    }
  });
  const materialize = async () => {
    materializations += 1;
    return {
      result: 'created',
      actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
      async onDiscarded() {
        discarded += 1;
      },
      entrySpotId: 'entry',
      entrySpotGeneration: 4n
    };
  };

  await assert.rejects(
    () =>
      coordinator.handleRemoteCreate(
        record('reservation-1', 8n),
        materialize,
        new AbortController().signal
      ),
    /uncommitted write reply was lost/
  );
  assert.equal(authority.kind, 'missing');
  assert.ok(aborts >= 1);
  assert.equal(discarded, 1);

  authority = authoritySnapshot('creating');
  Object.assign(authority.pendingCreation, {
    reservationId: 'reservation-2',
    requestSha256: createHash('sha256').update(requestPayload).digest(),
    requestEncodedSize: BigInt(requestPayload.length)
  });
  const recreated = await coordinator.handleRemoteCreate(
    record('reservation-2', 9n),
    materialize,
    new AbortController().signal
  );
  assert.equal(recreated.terminalResult, 0);
  assert.equal(materializations, 2);
  assert.equal(discarded, 1);
});

test('Actor non-committed completion discards the local Actor and permits recreation', async () => {
  const requestPayload = Buffer.from('{}');
  let authority = authoritySnapshot('creating');
  Object.assign(authority.pendingCreation, {
    requestSha256: createHash('sha256').update(requestPayload).digest(),
    requestEncodedSize: BigInt(requestPayload.length)
  });
  let completes = 0;
  let discarded = 0;
  const coordinator = createCoordinator(() => authority, {
    store: {
      async readCreationRequest() {
        return requestPayload;
      },
      async completeCreation() {
        completes += 1;
        if (completes === 1) return { kind: 'aborted' };
        authority = authoritySnapshot('ready');
        return { kind: 'created', ready: authority };
      },
      async abort() {
        authority = { kind: 'missing' };
        return { kind: 'aborted' };
      }
    }
  });
  const record = (reservationId, low) => ({
    actorId: ACTOR_ID,
    stableType: ACTOR_TYPE,
    correlation: 7n,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    reservation: {
      reservationId,
      expectedStoreVersion: 'version-creating',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n,
      targetOwnerId: 'owner',
      targetOwnerLeaseGeneration: 3n,
      pendingCapacityDelta: 1
    }
  });
  const materialize = async () => ({
    result: 'created',
    actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
    async onDiscarded() {
      discarded += 1;
    },
    entrySpotId: 'entry',
    entrySpotGeneration: 4n
  });
  await assert.rejects(
    coordinator.handleRemoteCreate(
      record('reservation-1', 82n),
      materialize,
      new AbortController().signal
    ),
    /creation completion lost its reservation/u
  );
  assert.equal(discarded, 1);
  assert.equal(authority.kind, 'missing');

  authority = authoritySnapshot('creating');
  Object.assign(authority.pendingCreation, {
    reservationId: 'reservation-2',
    requestSha256: createHash('sha256').update(requestPayload).digest(),
    requestEncodedSize: BigInt(requestPayload.length)
  });
  const recreated = await coordinator.handleRemoteCreate(
    record('reservation-2', 83n),
    materialize,
    new AbortController().signal
  );
  assert.equal(recreated.terminalResult, 0);
  assert.equal(discarded, 1);
});

for (const failDiscard of [false, true]) {
  test(`Actor deadline after materialize releases the reservation and permits recreation (discard failure=${failDiscard})`, async () => {
    const requestPayload = Buffer.from('{}');
    let authority = authoritySnapshot('creating');
    Object.assign(authority.pendingCreation, {
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
    });
    let discarded = 0;
    let completes = 0;
    const coordinator = createCoordinator(() => authority, {
      store: {
        async readCreationRequest() {
          return requestPayload;
        },
        async completeCreation() {
          completes += 1;
          authority = authoritySnapshot('ready');
          return { kind: 'created', ready: authority };
        },
        async abort() {
          authority = { kind: 'missing' };
          return { kind: 'aborted' };
        }
      }
    });
    const record = (reservationId, low, deadlineUnixMs) => ({
      actorId: ACTOR_ID,
      stableType: ACTOR_TYPE,
      correlation: 7n,
      operation: { high: 1n, low },
      sourceNodeRid: 'source',
      sourceNodeGeneration: 1n,
      deadlineUnixMs,
      reservation: {
        reservationId,
        expectedStoreVersion: 'version-creating',
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        targetNodeRid: 'target',
        targetNodeGeneration: 4n,
        targetOwnerId: 'owner',
        targetOwnerLeaseGeneration: 3n,
        pendingCapacityDelta: 1
      }
    });
    const materialize = async () => ({
      result: 'created',
      actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
      async onDiscarded() {
        discarded += 1;
        if (failDiscard) throw new Error('discard failed');
      },
      entrySpotId: 'entry',
      entrySpotGeneration: 4n
    });
    await assert.rejects(
      coordinator.handleRemoteCreate(
        record('reservation-1', 84n, BigInt(Date.now() - 1)),
        materialize,
        new AbortController().signal
      ),
      { kind: ZLinkFrameworkErrorKind.DeadlineExceeded }
    );
    assert.equal(discarded, 1);
    assert.equal(completes, 0);
    assert.equal(authority.kind, 'missing');

    authority = authoritySnapshot('creating');
    Object.assign(authority.pendingCreation, {
      reservationId: 'reservation-2',
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
    });
    const recreated = await coordinator.handleRemoteCreate(
      record('reservation-2', 85n, BigInt(Date.now() + 10_000)),
      materialize,
      new AbortController().signal
    );
    assert.equal(recreated.terminalResult, 0);
    assert.equal(discarded, 1);
  });
}

test('Actor materialize resolving after cancellation discards the late local Actor', async () => {
  const requestPayload = Buffer.from('{}');
  const authority = authoritySnapshot('creating');
  Object.assign(authority.pendingCreation, {
    requestSha256: createHash('sha256').update(requestPayload).digest(),
    requestEncodedSize: BigInt(requestPayload.length)
  });
  const materialized = deferred();
  const controller = new AbortController();
  let discarded = 0;
  const coordinator = createCoordinator(() => authority, {
    store: {
      async readCreationRequest() {
        return requestPayload;
      },
      async abort() {
        return { kind: 'aborted' };
      }
    }
  });
  const record = {
    actorId: ACTOR_ID,
    stableType: ACTOR_TYPE,
    correlation: 7n,
    operation: { high: 1n, low: 86n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    reservation: {
      reservationId: 'reservation-1',
      expectedStoreVersion: 'version-creating',
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      targetNodeRid: 'target',
      targetNodeGeneration: 4n,
      targetOwnerId: 'owner',
      targetOwnerLeaseGeneration: 3n,
      pendingCapacityDelta: 1
    }
  };
  const pending = coordinator.handleRemoteCreate(
    record,
    () => materialized.promise,
    controller.signal
  );
  await turn();
  controller.abort(new Error('creation cancelled'));
  await assert.rejects(pending, /creation cancelled/u);
  materialized.resolve({
    result: 'created',
    actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
    async onDiscarded() {
      discarded += 1;
    },
    entrySpotId: 'entry',
    entrySpotGeneration: 4n
  });
  await turn();
  assert.equal(discarded, 1);
});

test('Actor creation keeps accepted authority after caller completion', async () => {
  const timeoutMs = 40;
  const COMPLETION_TOLERANCE_MS = 1000; // Allows CI scheduling delay while still bounding the 40 ms deadline.
  const startedAt = performance.now();
  const requestPayload = Buffer.from('{}');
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
      requestSha256: createHash('sha256').update(requestPayload).digest(),
      requestEncodedSize: BigInt(requestPayload.length)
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
  authority = authoritySnapshot('ready');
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
  const existing = await coordinator.create(
    ACTOR_ID,
    ACTOR_TYPE,
    false,
    'play',
    Buffer.from('{}'),
    1000
  );
  assert.equal(existing.status, 'existing');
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
