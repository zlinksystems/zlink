'use strict';

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const {
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCreateState
} = require('../../packages/framework/dist');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  encodeServiceUserSpotAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');

function createDeferred() {
  let resolve;
  const promise = new Promise((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

function makeDetachedRunner() {
  return new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal);
}

function authority(spotId, state, reservationId, objectGeneration = 1n) {
  const ownerId = 'owner';
  const ownerLeaseGeneration = 3n;
  const requestPayload = Buffer.from('{}');
  return {
    kind: 'snapshot',
    objectGeneration,
    authorityOwnerGeneration: objectGeneration,
    ownerId,
    ownerLeaseGeneration,
    storeVersion: { value: 'v-' + state + '-' + String(objectGeneration) },
    pendingCreation:
      state === 'reserved'
        ? {
            reservationId,
            requestContentReference: 'record-v1',
            requestSha256: createHash('sha256').update(requestPayload).digest(),
            requestEncodedSize: BigInt(requestPayload.length)
          }
        : undefined,
    payload: encodeServiceUserSpotAuthorityPayload({
      state: 'ready',
      stableType: 'room',
      spotId,
      ownerId,
      ownerLeaseGeneration,
      ownerMeshName: 'play',
      ownerNodeRid: 'target',
      ownerNodeGeneration: 4n
    }),
    allocation: {
      state,
      objectKind: 'user_spot',
      stableType: 'room',
      descriptor: { meshName: 'play', rid: 'target' },
      descriptorLifecycleGeneration: 4n,
      capacity: {
        actors: 0,
        spots: 1,
        spotType: { objectKind: 'user_spot', stableType: 'room', count: 1 }
      }
    }
  };
}

function remoteRecord(spotId, low) {
  return {
    kind: 'userSpotCreate',
    meshName: 'play',
    correlation: low,
    operation: { high: 1n, low },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 1n,
    spotId,
    stableType: 'room',
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    targetNodeRid: 'target',
    targetNodeGeneration: 4n
  };
}

const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist');
const {
  ZLinkUnconfirmedReservationTracker
} = require('../../packages/framework/dist/runtime/locations/target-creation-settlement');

for (const lostReply of [false, true]) {
  test(
    lostReply
      ? 'User Spot continued after lost Reserve reply survives renewal until deadline and allows immediate recreate'
      : 'User Spot cancel during onCreate returns immediately and allows immediate recreate without Failed terminal',
    async () => {
      const spotId = 'cancel-recreate-spot';
      const firstEntered = createDeferred();
      const firstRelease = createDeferred();
      const firstDisposed = createDeferred();
      let releaseCount = 0;
      let createCalls = 0;
      let closeCalls = 0;

      class BlockingCreateSpot {
        async onCreate() {
          createCalls += 1;
          const callIndex = createCalls;
          if (callIndex === 1) {
            firstEntered.resolve();
            await firstRelease.promise;
          }
          return { accepted: true };
        }
        async onClose() {
          closeCalls += 1;
        }
      }

      const spotManager = new framework.DefaultZLinkSpotManager({
        detachedTaskRunner: makeDetachedRunner(),
        spotFactories: [BlockingCreateSpot],
        locationLifecycle: {
          trackExecution() {},
          bindSpotExecution() {},
          forgetExecution() {},
          async releaseSpot() {
            releaseCount += 1;
          }
        },
        createNativeSpot: () => ({
          lifecycleGeneration: BigInt(createCalls + 1),
          dispose() {
            firstDisposed.resolve();
          },
          onMessage() {
            return () => {};
          }
        })
      });

      let currentGeneration = 0n;
      let currentAuthority = { kind: 'missing' };
      let abortCount = 0;
      let failedCompletions = 0;

      const tracker = new ZLinkUnconfirmedReservationTracker();
      const owner = { ownerId: 'owner', leaseGeneration: 3n };
      let serving = true;
      const store = {
        async reserve(request) {
          assert.equal(currentAuthority.kind, 'missing');
          request.onReserving();
          currentGeneration += 1n;
          const reservationId = request.reservationId;
          currentAuthority = authority(spotId, 'reserved', reservationId, currentGeneration);
          if (lostReply && currentGeneration === 1n)
            throw new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.Unavailable,
              'lost Reserve reply'
            );
          return { kind: 'reserved', reservationId, creating: currentAuthority };
        },
        async readAuthority() {
          return currentAuthority;
        },
        async completeCreation(args) {
          if (args.completion.kind === 'failed') {
            failedCompletions += 1;
            currentAuthority = { kind: 'missing' };
            return { kind: 'failed' };
          }
          currentAuthority = authority(spotId, 'active', '', currentGeneration);
          return {
            kind: 'created',
            ready: currentAuthority,
            terminal: { terminalEnvelope: args.completion.terminal.terminalEnvelope }
          };
        },
        async readCreationTerminal() {
          return { kind: 'missing' };
        },
        async abort() {
          abortCount += 1;
          currentAuthority = { kind: 'missing' };
          return { kind: 'aborted' };
        }
      };
      const coordinator = new ZLinkUserSpotCreationCoordinator({
        reservationTracker: tracker,
        targetHost: () => ({
          meshName: 'play',
          nodeRid: 'target',
          nodeGeneration: 4n,
          owner: () => owner,
          state: () =>
            serving ? ZLinkFrameworkRuntimeState.Serving : ZLinkFrameworkRuntimeState.Error,
          canHostSpot: () => true
        }),
        store,
        leaseTracker: {
          async isOwnerTokenLive() {
            return true;
          }
        },
        target: async () => assert.fail('remote create does not select target')
      });

      const renew = () => tracker.settleOnRenewal(store, () => owner);
      const runCreate = (low, signal) => {
        const creation = spotManager.beginUserSpotCreation('play', spotId);
        return coordinator.handleRemoteCreate(
          remoteRecord(spotId, low),
          Buffer.from('{}'),
          async (_payload, auth, createSignal) =>
            creation.materialize(
              BlockingCreateSpot,
              {},
              {
                stableType: 'room',
                objectGeneration: auth.objectGeneration,
                authorityOwnerGeneration: auth.authorityOwnerGeneration
              },
              createSignal
            ),
          async (cleanupSignal) => {
            await creation.discard(cleanupSignal);
          },
          signal
        );
      };

      const controller1 = new AbortController();
      const attempt1 = runCreate(1n, controller1.signal);
      await firstEntered.promise;
      if (lostReply) {
        await renew();
        assert.equal(abortCount, 0);
        assert.equal(currentAuthority.allocation.state, 'reserved');
        // A stopped target cannot settle the reservation directly at the deadline.
        serving = false;
        controller1.abort(new DOMException('deadline elapsed', 'TimeoutError'));
        await assert.rejects(attempt1, /unconfirmed|unavailable|deadline|outcome/i);
        assert.equal(abortCount, 0);
        serving = true;
        await renew();
        assert.equal(tracker.size, 0);
      } else {
        controller1.abort(new Error('caller-1-cancelled'));
        await assert.rejects(attempt1, /caller-1-cancelled/);
      }

      assert.equal(abortCount, 1);
      assert.equal(failedCompletions, 0);

      // Immediately recreate the same spotId while attempt 1's callback is still blocked.
      const attempt2 = await runCreate(2n, new AbortController().signal);
      assert.equal(attempt2.result.state, ZLinkSpotCreateState.Created);
      assert.equal(failedCompletions, 0);
      assert.notEqual(await spotManager.find('play', spotId), null);

      // Let attempt 1's blocked callback finish; it must not tear down attempt 2's active Spot.
      firstRelease.resolve();
      await firstDisposed.promise;
      assert.notEqual(await spotManager.find('play', spotId), null);
      assert.equal(closeCalls, 0);
      assert.equal(releaseCount, 0);
    }
  );
}

test('Owner lease loss during async provider instantiation hides Spot, skips callbacks, and allows later creation', async () => {
  const spotId = 'lease-lost-spot';
  const providerEntered = createDeferred();
  const providerRelease = createDeferred();
  const events = [];
  let providerCalls = 0;

  class AsyncInitSpot {
    async onCreate() {
      events.push('onCreate:' + String(providerCalls));
      return { accepted: true };
    }
    async onInitialize() {
      events.push('onInitialize:' + String(providerCalls));
    }
  }

  let leaseLost = false;
  let currentTerm = 1;
  const leaseListeners = new Set();

  const spotManager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: makeDetachedRunner(),
    spotFactories: [AsyncInitSpot],
    nodeRid: 'node-1',
    nodeGenerationProvider: () => 1n,
    createNativeSpot: () => ({
      lifecycleGeneration: BigInt(providerCalls + 1),
      dispose() {},
      onMessage() {
        return () => {};
      }
    }),
    providerResolver: {
      async create(type) {
        providerCalls += 1;
        if (providerCalls === 1) {
          providerEntered.resolve();
          await providerRelease.promise;
        }
        return new type();
      }
    },
    admission: {
      requireSpotCreate() {},
      requireRequest() {},
      captureExecutionTerm() {
        return currentTerm;
      },
      checkExecutionTerm(term) {
        return leaseLost || term !== currentTerm ? 'lost' : 'allowed';
      },
      async waitForExecutionTerm(term) {
        if (leaseLost || term !== currentTerm) {
          throw new Error('execution term lost');
        }
      },
      executionDecision() {
        return leaseLost ? 'lost' : 'allowed';
      },
      executionFailure() {
        return new Error('execution term lost');
      }
    },
    locationLifecycle: {
      onOwnerLeaseEnded(listener) {
        leaseListeners.add(listener);
        return () => leaseListeners.delete(listener);
      },
      trackExecution() {},
      bindSpotExecution() {},
      forgetExecution() {},
      async claimSpot() {
        return framework.ZLinkLocationWriteStatus.Stored;
      },
      async registerSpot() {},
      async releaseSpot() {}
    }
  });

  const pending = spotManager.getOrCreate('play', AsyncInitSpot, spotId, {});
  await providerEntered.promise;

  // Owner lease ends while provider instantiation is awaiting.
  leaseLost = true;
  for (const listener of [...leaseListeners]) {
    listener();
  }

  // Provider finishes instantiating after lease loss.
  providerRelease.resolve();
  await assert.rejects(pending);
  assert.equal(leaseListeners.size, 0);

  assert.equal(await spotManager.find('play', spotId), null);
  assert.deepEqual(await spotManager.list('play'), []);
  assert.deepEqual(events, []);

  // After lease recovery, a new creation for the same spotId succeeds cleanly as Created.
  leaseLost = false;
  currentTerm = 2;
  const recovered = await spotManager.getOrCreate('play', AsyncInitSpot, spotId, {});
  assert.equal(recovered.state, ZLinkSpotCreateState.Created);
  assert.notEqual(await spotManager.find('play', spotId), null);
  assert.deepEqual(events, ['onCreate:2', 'onInitialize:2']);
});

test('User Spot creation discard cleans up without authority error and coordinator propagates discard errors', async () => {
  const spotId = 'discard-cleanup-spot';
  let disposedNative = 0;

  class DiscardableSpot {
    async onCreate() {
      return { accepted: true };
    }
  }

  const spotManager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: makeDetachedRunner(),
    spotFactories: [DiscardableSpot],
    createNativeSpot: () => ({
      lifecycleGeneration: 1n,
      dispose() {
        disposedNative += 1;
      },
      onMessage() {
        return () => {};
      }
    })
  });

  // 1. Real creation handle discard cleans up a User Spot when Ready commit loses reservation.
  const creation = spotManager.beginUserSpotCreation('play', spotId);
  let authorityRow = authority(spotId, 'reserved', 'res-1', 1n);
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    targetHost: () => ({
      meshName: 'play',
      nodeRid: 'target',
      nodeGeneration: 4n,
      owner: () => ({ ownerId: 'owner', leaseGeneration: 3n }),
      state: () => ZLinkFrameworkRuntimeState.Serving,
      canHostSpot: () => true
    }),
    store: {
      async reserve() {
        return { kind: 'reserved', reservationId: 'res-1', creating: authorityRow };
      },
      async readAuthority() {
        return authorityRow;
      },
      async completeCreation() {
        authorityRow = { kind: 'missing' };
        return { kind: 'stale' };
      },
      async readCreationTerminal() {
        return { kind: 'missing' };
      },
      async abort() {
        authorityRow = { kind: 'missing' };
        return { kind: 'aborted' };
      }
    },
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async () => assert.fail('remote create does not select target')
  });

  await assert.rejects(
    coordinator.handleRemoteCreate(
      remoteRecord(spotId, 1n),
      Buffer.from('{}'),
      async (_payload, auth, createSignal) =>
        creation.materialize(
          DiscardableSpot,
          {},
          {
            stableType: 'room',
            objectGeneration: auth.objectGeneration,
            authorityOwnerGeneration: auth.authorityOwnerGeneration
          },
          createSignal
        ),
      async (cleanupSignal) => {
        await creation.discard(cleanupSignal);
      },
      new AbortController().signal
    ),
    /reservation ended before settlement/u
  );
  assert.equal(await spotManager.find('play', spotId), null);
  assert.deepEqual(await spotManager.list('play'), []);
  assert.equal(disposedNative, 1);

  // Settlement failure takes precedence over discard failure.
  authorityRow = authority(spotId, 'reserved', 'res-2', 2n);
  const discardBoom = new Error('discard cleanup boom');
  await assert.rejects(
    coordinator.handleRemoteCreate(
      remoteRecord(spotId, 2n),
      Buffer.from('{}'),
      async () => ({
        spotId,
        state: ZLinkSpotCreateState.Created,
        publication: {
          async publish() {},
          async abort() {}
        }
      }),
      async () => {
        throw discardBoom;
      },
      new AbortController().signal
    ),
    /reservation ended before settlement/u
  );

  // A failed disposal must still let the Store settle a live reservation.
  authorityRow = authority(spotId, 'reserved', 'res-3', 3n);
  await assert.rejects(
    coordinator.handleRemoteCreate(
      remoteRecord(spotId, 3n),
      Buffer.from('{}'),
      async () => {
        throw new Error('onCreate failed');
      },
      async () => {
        throw discardBoom;
      },
      new AbortController().signal
    ),
    (error) => error === discardBoom
  );
  assert.equal(authorityRow.kind, 'missing');
});

for (const mode of ['reject', 'replay', 'cancel']) {
  test(
    'User Spot preserves ' + mode + ' when cleanup fails or stalls',
    { timeout: 2000 },
    async () => {
      const spotId = 'cleanup-' + mode;
      let authorityRow = authority(spotId, 'reserved', 'res-1', 1n);
      let stored;
      const errors = [];
      const coordinator = new ZLinkUserSpotCreationCoordinator({
        cleanupTimeoutMs: 40,
        reportCleanupError: (error) => errors.push(error),
        targetHost: () => ({
          meshName: 'play',
          nodeRid: 'target',
          nodeGeneration: 4n,
          owner: () => ({ ownerId: 'owner', leaseGeneration: 3n }),
          state: () => ZLinkFrameworkRuntimeState.Serving,
          canHostSpot: () => true
        }),
        store: {
          async reserve() {
            return { kind: 'reserved', reservationId: 'res-1', creating: authorityRow };
          },
          async readAuthority() {
            return authorityRow;
          },
          async completeCreation({ completion }) {
            stored = completion.terminal.terminalEnvelope;
            if (mode === 'reject') return { kind: 'rejected' };
            authorityRow = { kind: 'missing' };
            return { kind: 'stale' };
          },
          async readCreationTerminal() {
            return stored
              ? { kind: 'found', terminalEnvelope: stored, storeNow: new Date() }
              : { kind: 'missing' };
          },
          async abort() {
            authorityRow = { kind: 'missing' };
            return { kind: 'aborted' };
          }
        },
        leaseTracker: {
          async isOwnerTokenLive() {
            return true;
          }
        },
        target: async () => assert.fail('remote create does not select target')
      });

      class DiscardableSpot {
        async onCreate() {
          return { accepted: true };
        }
      }
      const controller = new AbortController();
      const failure = new Error('cleanup failed');
      const gate = createDeferred();
      const manager = new framework.DefaultZLinkSpotManager({
        detachedTaskRunner: makeDetachedRunner(),
        spotFactories: [DiscardableSpot],
        createNativeSpot: () => ({
          lifecycleGeneration: 1n,
          async dispose() {
            await gate.promise;
          },
          onMessage() {
            return () => {};
          }
        })
      });
      const handle = manager.beginUserSpotCreation('play', spotId);
      const run = (id, materialize, signal) =>
        coordinator.handleRemoteCreate(
          remoteRecord(spotId, id),
          Buffer.from('{}'),
          materialize,
          async (sig) => handle.discard(sig),
          signal
        );
      const rejected = { spotId, state: ZLinkSpotCreateState.Rejected };
      if (mode !== 'cancel') {
        const response = await run(
          1n,
          async () => ({
            ...rejected,
            publication: {
              publish() {
                assert.fail();
              },
              async abort() {
                throw failure;
              }
            }
          }),
          controller.signal
        );
        assert.equal(response.result.state, ZLinkSpotCreateState.Rejected);
        assert.deepEqual(errors, [failure]);
        return;
      }
      try {
        const pending = run(
          1n,
          async (_, auth, signal) => {
            const result = await handle.materialize(
              DiscardableSpot,
              {},
              {
                stableType: 'room',
                objectGeneration: auth.objectGeneration,
                authorityOwnerGeneration: auth.authorityOwnerGeneration
              },
              signal
            );
            // Cancel at the coordinator's post-materialization checkpoint, before Ready.
            signal.throwIfAborted = () => {
              controller.abort(new Error('cancel before Ready'));
              AbortSignal.prototype.throwIfAborted.call(signal);
            };
            return result;
          },
          controller.signal
        );
        await assert.rejects(pending, /cancel before Ready/);
        assert.equal(authorityRow.kind, 'missing');
        assert.equal(stored, undefined);
        assert.equal(errors.length, 1);
        const next = manager.beginUserSpotCreation('play', spotId);
        const replacement = await next.materialize(
          DiscardableSpot,
          {},
          { stableType: 'room', objectGeneration: 2n, authorityOwnerGeneration: 2n }
        );
        assert.equal(replacement.state, ZLinkSpotCreateState.Created);
        gate.resolve();
        await next.discard();
      } finally {
        gate.resolve();
      }
    }
  );
}
