'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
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

function targetCreateRecord(low, deadlineUnixMs = BigInt(Date.now() + 10_000)) {
  return {
    kind: 'actorCreate',
    actorId: ACTOR_ID,
    stableType: ACTOR_TYPE,
    correlation: 7n,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    deadlineUnixMs,
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    payloadDescriptor: {
      packetName: 'ZLinkFrameworkCreationRequest',
      contentType: 'application/octet-stream'
    }
  };
}

function createTargetCoordinator(storeOverrides, hostOverrides = {}) {
  return new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return { kind: 'missing', storeNow: new Date() };
      },
      async readCreationTerminal() {
        return { kind: 'missing', storeNow: new Date() };
      },
      async reserve(request) {
        const creating = authoritySnapshot('creating');
        creating.pendingCreation = { reservationId: request.reservationId };
        return { kind: 'reserved', reservationId: request.reservationId, creating };
      },
      async abort() {
        return { kind: 'aborted' };
      },
      async completeCreation() {
        return { kind: 'created', ready: authoritySnapshot('ready') };
      },
      ...storeOverrides
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unexpected remote create'),
    targetHost: () => ({
      meshName: 'play',
      nodeRid: 'target',
      nodeGeneration: 4n,
      entrySpotId: 'entry',
      owner: () => ({ ownerId: 'owner', leaseGeneration: 3n }),
      state: () => ZLinkFrameworkRuntimeState.Serving,
      canHostActor: () => true,
      ...hostOverrides
    })
  });
}

test('Actor placement selection follows execution admission', async () => {
  const resumed = deferred();
  const waitEntered = deferred();
  let paused = false;
  let waitStarted = false;
  let targets = 0;
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: {
      async readAuthority() {
        return { kind: 'missing' };
      },
      async reserve() {
        assert.fail('only the target may reserve an Actor');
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
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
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
  paused = false;
  resumed.resolve();
  const result = await creation;
  assert.equal(result.status, 'created');
  assert.equal(targets, 2);
});

test('Actor creation keeps the accepted authority', async () => {
  const releaseReply = deferred();
  const commitEntered = deferred();
  const controller = new AbortController();
  let snapshot;
  let storedTerminal;
  const calls = { abort: 0, commit: 0, published: 0, reads: 0 };
  const coordinator = createTargetCoordinator({
    async reserve(request) {
      snapshot = authoritySnapshot('creating');
      snapshot.pendingCreation = { reservationId: request.reservationId };
      return { kind: 'reserved', reservationId: request.reservationId, creating: snapshot };
    },
    async readAuthority() {
      if (calls.commit > 0 && calls.reads++ === 0) throw new Error('first authority read failed');
      return snapshot;
    },
    async readCreationTerminal() {
      return storedTerminal === undefined
        ? { kind: 'missing', storeNow: new Date() }
        : { kind: 'found', terminalEnvelope: storedTerminal, storeNow: new Date() };
    },
    async completeCreation(request) {
      calls.commit += 1;
      commitEntered.resolve();
      snapshot.allocation.state = 'active';
      storedTerminal = request.completion.terminal.terminalEnvelope;
      await releaseReply.promise;
      throw new Error('commit response was lost');
    },
    async abort() {
      calls.abort += 1;
      return { kind: 'aborted' };
    }
  });
  const target = coordinator.handleRemoteCreate(
    targetCreateRecord(8n),
    Buffer.from('{}'),
    async () => ({
      result: 'created',
      actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
      onPublished() {
        calls.published += 1;
      },
      entrySpotId: 'entry',
      entrySpotGeneration: 4n
    }),
    controller.signal,
    'play'
  );
  await commitEntered.promise;
  controller.abort(new Error('request deadline'));
  releaseReply.resolve();

  const result = await target;
  assert.equal(result.terminalResult, RequestResult.Ok);
  assert.equal(calls.commit, 1);
  assert.equal(calls.abort, 0);
  assert.equal(calls.published, 1);
  assert.equal(calls.reads, 2);
  assert.equal(snapshot.allocation.state, 'active');
});

for (const late of [false, true]) {
  test(`Actor Ready settlement stops Store calls on the host shutdown signal (late write=${late})`, async () => {
    const shutdown = new AbortController();
    const caller = new AbortController();
    let rejectWrite;
    const blocked = new Promise((_, reject) => {
      rejectWrite = reject;
    });
    const readStarted = deferred();
    let terminalReads = 0;
    let abortCalls = 0;
    let authority;
    const coordinator = createTargetCoordinator(
      {
        async reserve(request) {
          authority = authoritySnapshot('creating');
          authority.pendingCreation = { reservationId: request.reservationId };
          return { kind: 'reserved', reservationId: request.reservationId, creating: authority };
        },
        async readAuthority() {
          return authority;
        },
        async completeCreation() {
          if (late) {
            readStarted.resolve();
            return blocked;
          }
          throw new Error('Ready reply lost');
        },
        async readCreationTerminal() {
          terminalReads += 1;
          readStarted.resolve();
          if (terminalReads === 1) throw new Error('Location Store is disposed');
          return { kind: 'missing', storeNow: new Date() };
        },
        async abort() {
          abortCalls += 1;
          return { kind: 'aborted' };
        }
      },
      { shutdownSignal: shutdown.signal }
    );
    const pending = coordinator.handleRemoteCreate(
      targetCreateRecord(81n),
      Buffer.from('{}'),
      async () => ({
        result: 'created',
        actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
        entrySpotId: 'entry',
        entrySpotGeneration: 4n
      }),
      caller.signal,
      'play'
    );
    await readStarted.promise;
    caller.abort(new Error('caller ended'));
    shutdown.abort(new Error('host stopped'));
    if (late) {
      rejectWrite(new Error('Ready reply lost'));
    }
    await assert.rejects(pending, { kind: ZLinkFrameworkErrorKind.Unavailable });
    assert.equal(terminalReads, late ? 0 : 1);
    assert.equal(abortCalls, 0);
  });
}

test('Actor non-committed completion discards the local Actor and permits recreation', async () => {
  let authority = { kind: 'missing', storeNow: new Date() };
  let completes = 0;
  let discarded = 0;
  const coordinator = createTargetCoordinator({
    async reserve(request) {
      authority = authoritySnapshot('creating');
      authority.pendingCreation = { reservationId: request.reservationId };
      return { kind: 'reserved', reservationId: request.reservationId, creating: authority };
    },
    async readAuthority() {
      return authority;
    },
    async completeCreation() {
      completes += 1;
      if (completes === 1) {
        authority = { kind: 'missing', storeNow: new Date() };
        return { kind: 'aborted' };
      }
      authority = authoritySnapshot('ready');
      return { kind: 'created', ready: authority };
    },
    async abort() {
      authority = { kind: 'missing', storeNow: new Date() };
      return { kind: 'aborted' };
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
      targetCreateRecord(82n),
      Buffer.from('{}'),
      materialize,
      new AbortController().signal,
      'play'
    ),
    /reservation ended before settlement/u
  );
  assert.equal(discarded, 1);
  assert.equal(authority.kind, 'missing');

  const recreated = await coordinator.handleRemoteCreate(
    targetCreateRecord(83n),
    Buffer.from('{}'),
    materialize,
    new AbortController().signal,
    'play'
  );
  assert.equal(recreated.terminalResult, RequestResult.Ok);
  assert.equal(discarded, 1);
});

for (const failDiscard of [false, true]) {
  test(`Actor deadline after materialize releases the reservation and permits recreation (discard failure=${failDiscard})`, async () => {
    let authority = { kind: 'missing', storeNow: new Date() };
    let discarded = 0;
    let completes = 0;
    const events = [];
    const coordinator = createTargetCoordinator({
      async reserve(request) {
        authority = authoritySnapshot('creating');
        authority.pendingCreation = { reservationId: request.reservationId };
        return { kind: 'reserved', reservationId: request.reservationId, creating: authority };
      },
      async readAuthority() {
        return authority;
      },
      async completeCreation() {
        completes += 1;
        authority = authoritySnapshot('ready');
        return { kind: 'created', ready: authority };
      },
      async abort() {
        events.push('abort');
        authority = { kind: 'missing', storeNow: new Date() };
        return { kind: 'aborted' };
      }
    });
    const materialize = (delayMs) => async () => {
      if (delayMs > 0) await new Promise((resolve) => setTimeout(resolve, delayMs));
      return {
        result: 'created',
        actor: { actorId: ACTOR_ID, objectGeneration: 1n, nodeRid: 'target' },
        async onDiscarded() {
          events.push('discard');
          discarded += 1;
          if (failDiscard) throw new Error('discard failed');
        },
        entrySpotId: 'entry',
        entrySpotGeneration: 4n
      };
    };
    await assert.rejects(
      coordinator.handleRemoteCreate(
        targetCreateRecord(84n, BigInt(Date.now() + 20)),
        Buffer.from('{}'),
        materialize(40),
        new AbortController().signal,
        'play'
      ),
      { kind: ZLinkFrameworkErrorKind.DeadlineExceeded }
    );
    assert.equal(discarded, 1);
    assert.equal(completes, 0);
    assert.equal(authority.kind, 'missing');
    assert.deepEqual(events, ['discard', 'abort']);

    const recreated = await coordinator.handleRemoteCreate(
      targetCreateRecord(85n, BigInt(Date.now() + 10_000)),
      Buffer.from('{}'),
      materialize(0),
      new AbortController().signal,
      'play'
    );
    assert.equal(recreated.terminalResult, RequestResult.Ok);
    assert.equal(discarded, 1);
  });
}

test('Actor materialize resolving after cancellation discards the late local Actor', async () => {
  const materialized = deferred();
  const controller = new AbortController();
  let discarded = 0;
  const coordinator = createTargetCoordinator({
    async abort() {
      return { kind: 'aborted' };
    }
  });
  const pending = coordinator.handleRemoteCreate(
    targetCreateRecord(86n),
    Buffer.from('{}'),
    () => materialized.promise,
    controller.signal,
    'play'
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

test('Actor create caller returns at its deadline while remote create reply is delayed', async () => {
  const timeoutMs = 40;
  const COMPLETION_TOLERANCE_MS = 1000;
  const startedAt = performance.now();
  const requestPayload = Buffer.from('{}');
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
