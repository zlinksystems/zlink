'use strict';

require('reflect-metadata');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nestjs = require('../../packages/nestjs/dist');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const {
  ZLinkUnconfirmedReservationTracker,
  runTargetCreationAdmission,
  settleTargetCreationWithKey
} = require('../../packages/framework/dist/runtime/locations/target-creation-settlement');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeCreationOperationTerminal
} = require('../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const {
  CREATION_REQUEST_PACKET_NAME
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkFrameworkInternalErrorKind,
  internalFrameworkErrorKind
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason,
  ZLinkSpotCreateState
} = framework;

const MAX_TERMINAL_BYTES = 1024 * 1024;
const MESH = 'play';
const OWNER_ID = 'owner-a';
const TARGET_RID = 'target-node';
const TARGET_GEN = 5n;
const SOURCE_RID = 'source-node';
const SOURCE_GEN = 3n;
const ENTRY_SPOT_ID = 'entry-target';

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function makeOp(low, high = 1n) {
  return { high, low };
}

function makeActorRecord(actorId, stableType, operation, overrides = {}) {
  return {
    kind: 'actorCreate',
    correlation: 1n,
    operation,
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: SOURCE_GEN,
    actorId,
    stableType,
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    targetNodeRid: TARGET_RID,
    targetNodeGeneration: TARGET_GEN,
    payloadDescriptor: {
      packetName: CREATION_REQUEST_PACKET_NAME,
      contentType: 'application/octet-stream'
    },
    ...overrides
  };
}

function makeSpotRecord(spotId, stableType, operation, overrides = {}) {
  return {
    kind: 'userSpotCreate',
    meshName: MESH,
    correlation: 1n,
    operation,
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: SOURCE_GEN,
    spotId,
    stableType,
    deadlineUnixMs: BigInt(Date.now() + 10_000),
    targetNodeRid: TARGET_RID,
    targetNodeGeneration: TARGET_GEN,
    payloadDescriptor: {
      packetName: CREATION_REQUEST_PACKET_NAME,
      contentType: 'application/octet-stream'
    },
    ...overrides
  };
}

async function createRepoFixture(opts = {}) {
  const provider = new ZLinkInMemoryProviderLocationStore();
  let terminalPuts = 0;
  const origWrite = provider.write.bind(provider);
  const countingProvider = Object.create(provider);
  countingProvider.write = async (batch, signal) => {
    for (const mutation of batch.mutations) {
      if (mutation.kind === 'put' && mutation.key.value.startsWith('creation-terminal\0')) {
        terminalPuts++;
      }
    }
    return origWrite(batch, signal);
  };
  const repo = new ZLinkLocationStoreRepository(
    countingProvider,
    () => new Date(),
    undefined,
    () => performance.now(),
    5_000
  );
  await repo.ensureStoreFormat?.();
  const claim = await repo.claimOwnerLease(OWNER_ID, 60_000);
  assert.equal(claim.kind, 'claimed');
  const owner = claim.token;
  await repo.updateMeshNode(
    {
      meshName: MESH,
      rid: TARGET_RID,
      lifecycleGeneration: TARGET_GEN,
      descriptorRevision: 1n,
      endpoint: 'inproc://target-node',
      entrySpotId: ENTRY_SPOT_ID,
      channelWeights: {},
      applicationVersion: 1n,
      objectCapabilities: [
        {
          objectKind: 'actor',
          stableType: 'Player',
          policy: 'recreate',
          hasSnapshotAdapter: false,
          limit: 0,
          entryAccepted: true
        },
        {
          objectKind: 'user_spot',
          stableType: 'Room',
          policy: 'recreate',
          hasSnapshotAdapter: false,
          limit: 0,
          entryAccepted: false
        }
      ],
      objectRole: 'server',
      placementWeight: 100,
      populationCapacity: {
        actors: { active: 0, reserved: 0, limit: opts.actorLimit ?? 4 },
        spots: { active: 0, reserved: 0, limit: opts.spotLimit ?? 4 },
        spotTypes: [
          {
            objectKind: 'user_spot',
            stableType: 'Room',
            active: 0,
            reserved: 0,
            limit: opts.spotLimit ?? 4
          }
        ]
      },
      activationConcurrency: { active: 0, limit: 4 },
      state: ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: 'default',
      ownerId: owner.ownerId,
      leaseGeneration: owner.leaseGeneration,
      updatedAt: new Date()
    },
    internal.ZLinkLocationWriteIntent.NewClaim
  );
  return {
    provider,
    repo,
    owner,
    get terminalPuts() {
      return terminalPuts;
    },
    resetTerminalPuts() {
      terminalPuts = 0;
    },
    async readCapacity() {
      const page = await repo.listMeshNodes(MESH);
      assert.equal(page.items.length, 1);
      return page.items[0].populationCapacity;
    }
  };
}

function makeTargetHost(ownerRef, stateRef, shutdownController) {
  const listeners = new Set();
  return {
    meshName: MESH,
    nodeRid: TARGET_RID,
    nodeGeneration: TARGET_GEN,
    entrySpotId: ENTRY_SPOT_ID,
    owner: () => ownerRef.value,
    state: () => stateRef.value,
    shutdownSignal: shutdownController?.signal,
    canHostActor: (t) => t === 'Player',
    canHostSpot: (t) => t === 'Room',
    subscribeLeaseEnded(cb) {
      listeners.add(cb);
      return () => listeners.delete(cb);
    },
    notifyEnded() {
      for (const cb of [...listeners]) cb();
    }
  };
}

async function waitForMeshReady(runtime, meshName, timeoutMs = 10_000) {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    if (runtime.routeMeshes?.isReady?.(meshName)) return;
    const status = runtime.status;
    if (status.state === ZLinkFrameworkRuntimeState.Serving) return;
    await delay(20);
  }
}

function assertPendingZero(capacity, kind) {
  if (kind === 'actor') {
    assert.equal(capacity.actors.reserved, 0, 'pending actor capacity must be 0');
    assert.equal(capacity.actors.active, 0, 'active actor capacity must be 0');
  } else {
    assert.equal(capacity.spots.reserved, 0, 'pending spot capacity must be 0');
    assert.equal(capacity.spots.active, 0, 'active spot capacity must be 0');
    const room = capacity.spotTypes.find((entry) => entry.stableType === 'Room');
    assert.equal(room?.reserved ?? 0, 0, 'pending spot type capacity must be 0');
    assert.equal(room?.active ?? 0, 0, 'active spot type capacity must be 0');
  }
}

async function readSingleTerminal(repo, operation) {
  const terminal = await repo.readCreationTerminal(operation);
  assert.equal(terminal.kind, 'found');
  return decodeCreationOperationTerminal(terminal.terminalEnvelope);
}

for (const decision of ['accept', 'reject']) {
  for (const mode of ['local', 'remote']) {
    for (const failureCase of ['oversized', 'envelope-boundary', 'reply-encode-type-error']) {
      test(`Actor creation ${decision} (${mode}, ${failureCase}) records Failed once and allows subsequent creation`, async () => {
        const fixture = await createRepoFixture();
        const ownerRef = { value: fixture.owner };
        const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
        const host = makeTargetHost(ownerRef, stateRef);
        const tracker = new ZLinkUnconfirmedReservationTracker();
        const actorId = `actor-${decision}-${mode}-${failureCase}`;
        let discarded = 0;
        let lastOperation;

        const oversizedReply = Buffer.alloc(MAX_TERMINAL_BYTES + 1, 0x41);
        const boundaryReply = Buffer.alloc(MAX_TERMINAL_BYTES - 8, 0x42);

        const coordinator = new ZLinkActorPlacementCoordinator({
          store: fixture.repo,
          leaseTracker: {
            async isOwnerTokenLive() {
              return true;
            }
          },
          targetHost: () => host,
          reservationTracker: tracker,
          target: async () => ({
            meshName: MESH,
            nodeRid: TARGET_RID,
            nodeGeneration: TARGET_GEN,
            entrySpotId: ENTRY_SPOT_ID,
            owner: fixture.owner,
            isLocal: mode === 'local',
            sourceNodeRid: mode === 'local' ? TARGET_RID : SOURCE_RID,
            sourceNodeGeneration: mode === 'local' ? TARGET_GEN : SOURCE_GEN
          }),
          remoteCreate: async (_mesh, _rid, request, payload) => {
            lastOperation = {
              sourceNodeRid: request.sourceNodeRid,
              sourceNodeGeneration: request.sourceNodeGeneration,
              operationId: request.operation
            };
            return coordinator.handleRemoteCreate(
              { kind: 'actorCreate', correlation: 1n, ...request },
              payload.payload,
              async (_req, authority) => {
                if (failureCase === 'reply-encode-type-error') {
                  return {
                    result: decision === 'accept' ? 'created' : 'rejected',
                    actor: {
                      actorId,
                      objectGeneration: authority.objectGeneration,
                      meshName: MESH,
                      nodeRid: TARGET_RID
                    },
                    entrySpotId: ENTRY_SPOT_ID,
                    entrySpotGeneration: TARGET_GEN,
                    // Passing a non-Buffer triggers encoding failure in the envelope codec.
                    reply: { notBytes: true },
                    discard: async () => {
                      discarded++;
                    }
                  };
                }
                const reply = failureCase === 'oversized' ? oversizedReply : boundaryReply;
                if (decision === 'accept') {
                  return {
                    result: 'created',
                    actor: {
                      actorId,
                      objectGeneration: authority.objectGeneration,
                      meshName: MESH,
                      nodeRid: TARGET_RID
                    },
                    entrySpotId: ENTRY_SPOT_ID,
                    entrySpotGeneration: TARGET_GEN,
                    reply,
                    discard: async () => {
                      discarded++;
                    }
                  };
                }
                return {
                  result: 'rejected',
                  reply,
                  discard: async () => {
                    discarded++;
                  }
                };
              },
              new AbortController().signal,
              MESH
            );
          }
        });

        if (mode === 'local') {
          const op = makeOp(101n);
          lastOperation = {
            sourceNodeRid: SOURCE_RID,
            sourceNodeGeneration: SOURCE_GEN,
            operationId: op
          };
          await assert.rejects(
            () =>
              coordinator.handleRemoteCreate(
                makeActorRecord(actorId, 'Player', op),
                Buffer.from('req'),
                async (_req, authority) => {
                  if (failureCase === 'reply-encode-type-error') {
                    return {
                      result: decision === 'accept' ? 'created' : 'rejected',
                      actor: {
                        actorId,
                        objectGeneration: authority.objectGeneration,
                        meshName: MESH,
                        nodeRid: TARGET_RID
                      },
                      entrySpotId: ENTRY_SPOT_ID,
                      entrySpotGeneration: TARGET_GEN,
                      reply: { notBytes: true },
                      discard: async () => {
                        discarded++;
                      }
                    };
                  }
                  const reply = failureCase === 'oversized' ? oversizedReply : boundaryReply;
                  if (decision === 'accept') {
                    return {
                      result: 'created',
                      actor: {
                        actorId,
                        objectGeneration: authority.objectGeneration,
                        meshName: MESH,
                        nodeRid: TARGET_RID
                      },
                      entrySpotId: ENTRY_SPOT_ID,
                      entrySpotGeneration: TARGET_GEN,
                      reply,
                      discard: async () => {
                        discarded++;
                      }
                    };
                  }
                  return {
                    result: 'rejected',
                    reply,
                    discard: async () => {
                      discarded++;
                    }
                  };
                },
                new AbortController().signal,
                MESH
              ),
            (err) =>
              err instanceof ZLinkFrameworkException &&
              err.kind === ZLinkFrameworkErrorKind.InternalFailure &&
              internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.ActorCreateFailed
          );
        } else {
          await assert.rejects(
            () => coordinator.create(actorId, 'Player', false, MESH, Buffer.from('req'), 5_000),
            (err) =>
              err instanceof ZLinkFrameworkException &&
              err.kind === ZLinkFrameworkErrorKind.InternalFailure &&
              internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.ActorCreateFailed
          );
        }

        assert.equal(fixture.terminalPuts, 1);
        const decoded = await readSingleTerminal(fixture.repo, lastOperation);
        assert.equal(decoded.terminalResult, RequestResult.InternalError);
        assert.equal(decoded.failureCode, ServiceWireFrameworkErrorCode.actorCreateFailed);
        assert.equal(decoded.creation, undefined);
        assert.equal(
          (await fixture.repo.readAuthority(encodeAuthorityKey('actor', actorId))).kind,
          'missing'
        );
        assertPendingZero(await fixture.readCapacity(), 'actor');
        assert.equal(tracker.size, 0);
        assert.equal(discarded, 1);

        // Next creation with the same ID succeeds.
        const retryOp = makeOp(102n);
        const created = await coordinator.handleRemoteCreate(
          makeActorRecord(actorId, 'Player', retryOp),
          Buffer.from('req'),
          async (_req, authority) => ({
            result: 'created',
            actor: {
              actorId,
              objectGeneration: authority.objectGeneration,
              meshName: MESH,
              nodeRid: TARGET_RID
            },
            entrySpotId: ENTRY_SPOT_ID,
            entrySpotGeneration: TARGET_GEN
          }),
          new AbortController().signal,
          MESH
        );
        assert.equal(created.tail.createResult, 'created');
      });
    }
  }
}

for (const decision of ['accept', 'reject']) {
  for (const mode of ['local', 'remote']) {
    for (const failureCase of [
      'oversized',
      'envelope-boundary',
      'reply-encode-error',
      'reply-encode-type-error'
    ]) {
      test(`User Spot creation ${decision} (${mode}, ${failureCase}) records Failed once and allows subsequent creation`, async () => {
        const fixture = await createRepoFixture();
        const ownerRef = { value: fixture.owner };
        const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
        const host = makeTargetHost(ownerRef, stateRef);
        const tracker = new ZLinkUnconfirmedReservationTracker();
        const spotId = `spot-${decision}-${mode}-${failureCase}`;
        const state =
          decision === 'accept' ? ZLinkSpotCreateState.Created : ZLinkSpotCreateState.Rejected;
        let discarded = 0;
        let publicationAborted = 0;
        let lastOperation;

        const replyPayload =
          failureCase === 'oversized'
            ? Buffer.alloc(MAX_TERMINAL_BYTES + 1, 0x51)
            : failureCase === 'envelope-boundary'
              ? Buffer.alloc(MAX_TERMINAL_BYTES - 8, 0x52)
              : Buffer.from('small');

        const encodeRemoteReply =
          failureCase === 'reply-encode-error'
            ? () => {
                throw new Error('serializer failure');
              }
            : failureCase === 'reply-encode-type-error'
              ? () => {
                  throw new TypeError('unsupported reply value');
                }
              : (value) => Buffer.from(value);

        const makeLocalMaterialize = () => async () => ({
          state,
          reply: replyPayload,
          publication: {
            publish: async () => {},
            abort: async () => {
              publicationAborted++;
            }
          }
        });

        const baseOptions = {
          store: fixture.repo,
          leaseTracker: {
            async isOwnerTokenLive() {
              return true;
            }
          },
          targetHost: () => host,
          reservationTracker: tracker,
          sourceNode: () => ({
            nodeRid: mode === 'local' ? TARGET_RID : SOURCE_RID,
            nodeGeneration: mode === 'local' ? TARGET_GEN : SOURCE_GEN
          }),
          encodeRemoteReply,
          decodeRemoteReply: (bytes) => Buffer.from(bytes),
          target: async () => ({
            meshName: MESH,
            nodeRid: TARGET_RID,
            nodeGeneration: TARGET_GEN,
            descriptorRevision: 1n,
            owner: fixture.owner,
            isLocal: mode === 'local'
          })
        };

        const origComplete = fixture.repo.completeCreation.bind(fixture.repo);
        const origReadRepo = fixture.repo;
        const spyingRepo = Object.create(origReadRepo);
        spyingRepo.completeCreation = async (req, sig) => {
          lastOperation = req.completion.terminal.operation;
          return origComplete(req, sig);
        };

        const coordinator = new ZLinkUserSpotCreationCoordinator({
          ...baseOptions,
          store: spyingRepo,
          remoteCreate: async (meshName, _rid, req, payload) => {
            lastOperation = {
              sourceNodeRid: req.sourceNodeRid,
              sourceNodeGeneration: req.sourceNodeGeneration,
              operationId: req.operation
            };
            const coordinated = await coordinator.handleRemoteCreate(
              { kind: 'userSpotCreate', meshName, correlation: 1n, ...req },
              payload.payload,
              makeLocalMaterialize(),
              async () => {
                discarded++;
              },
              new AbortController().signal
            );
            return {
              terminalResult: RequestResult.Ok,
              failureCode: ServiceWireFrameworkErrorCode.none,
              tail: {
                kind: 'userSpotCreate',
                createResult:
                  coordinated.result.state === ZLinkSpotCreateState.Created
                    ? 'created'
                    : 'rejected',
                spotId: String(coordinated.spot.spotId),
                objectGeneration: coordinated.spot.objectGeneration
              }
            };
          }
        });

        await assert.rejects(
          () =>
            coordinator.getOrCreate(
              {
                meshName: MESH,
                spotId,
                stableType: 'Room',
                requestPayload: Buffer.from('req'),
                timeoutMs: 5_000
              },
              makeLocalMaterialize(),
              async () => {
                discarded++;
              }
            ),
          (err) =>
            err instanceof ZLinkFrameworkException &&
            err.kind === ZLinkFrameworkErrorKind.InternalFailure &&
            internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.SpotCreateFailed
        );

        assert.equal(fixture.terminalPuts, 1);
        const decoded = await readSingleTerminal(fixture.repo, lastOperation);
        assert.equal(decoded.terminalResult, RequestResult.InternalError);
        assert.equal(decoded.failureCode, ServiceWireFrameworkErrorCode.spotCreateFailed);
        assert.equal(decoded.creation, undefined);
        assert.equal(
          (await fixture.repo.readAuthority(encodeAuthorityKey('user_spot', spotId))).kind,
          'missing'
        );
        assertPendingZero(await fixture.readCapacity(), 'user_spot');
        assert.equal(tracker.size, 0);
        assert.equal(publicationAborted, 1);
        assert.equal(discarded, 1);

        // Next creation with the same ID succeeds.
        const retryCoord = new ZLinkUserSpotCreationCoordinator({
          ...baseOptions,
          encodeRemoteReply: (value) => Buffer.from(value),
          remoteCreate: async (meshName, _rid, req, payload) => {
            const coordinated = await retryCoord.handleRemoteCreate(
              { kind: 'userSpotCreate', meshName, correlation: 1n, ...req },
              payload.payload,
              async () => ({ state: ZLinkSpotCreateState.Created }),
              async () => {},
              new AbortController().signal
            );
            return {
              terminalResult: RequestResult.Ok,
              failureCode: ServiceWireFrameworkErrorCode.none,
              tail: {
                kind: 'userSpotCreate',
                createResult: 'created',
                spotId: String(coordinated.spot.spotId),
                objectGeneration: coordinated.spot.objectGeneration
              }
            };
          }
        });
        const next = await retryCoord.getOrCreate(
          {
            meshName: MESH,
            spotId,
            stableType: 'Room',
            requestPayload: Buffer.from('req'),
            timeoutMs: 5_000
          },
          async () => ({ state: ZLinkSpotCreateState.Created }),
          async () => {}
        );
        assert.equal(next.result.state, ZLinkSpotCreateState.Created);
      });
    }
  }
}

test('settleTargetCreationWithKey does not retry deterministic RangeError or TypeError writes', async () => {
  for (const makeError of [
    () => new RangeError('value exceeds limit'),
    () => new TypeError('invalid payload')
  ]) {
    const fixture = await createRepoFixture();
    const authorityKey = encodeAuthorityKey('actor', 'det-err-actor');
    const reserved = await fixture.repo.reserve({
      key: { kind: 'actor', globalId: 'det-err-actor' },
      intent: { stableType: 'Player' },
      target: {
        meshName: MESH,
        nodeRid: TARGET_RID,
        nodeLifecycleGeneration: TARGET_GEN,
        owner: fixture.owner
      },
      creatingPayload: Buffer.from('{}'),
      capacity: { actors: 1, spots: 0 }
    });
    assert.equal(reserved.kind, 'reserved');
    let submitCalls = 0;
    const expected = makeError();
    await assert.rejects(
      () =>
        settleTargetCreationWithKey({
          store: fixture.repo,
          authorityKey,
          initialAuthority: reserved.creating,
          reservationId: reserved.reservationId,
          operation: {
            sourceNodeRid: SOURCE_RID,
            sourceNodeGeneration: SOURCE_GEN,
            operationId: makeOp(201n)
          },
          ownsLive: () => true,
          submit: async () => {
            submitCalls++;
            throw expected;
          },
          isApplied: () => true
        }),
      (err) => err === expected
    );
    assert.equal(submitCalls, 1);
  }
});

test('Creation settlement during Shutdown and Relocation', { timeout: 10_000 }, async (t) => {
  for (const scenario of ['shutdown', 'relocate']) {
    const fixture = await createRepoFixture();
    const ownerRef = { value: fixture.owner };
    const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
    const shutdownController = new AbortController();
    const host = makeTargetHost(ownerRef, stateRef, shutdownController);
    const gate = new ZLinkRuntimeAdmissionGate();
    const tracker = new ZLinkUnconfirmedReservationTracker();

    t.after(() => {
      ownerRef.value = undefined;
      host.notifyEnded();
    });

    const firstAttempt = deferred();
    const allowSuccess = deferred();
    let completeCalls = 0;
    const origComplete = fixture.repo.completeCreation.bind(fixture.repo);
    const flakyStore = Object.create(fixture.repo);
    flakyStore.completeCreation = async (req, sig) => {
      completeCalls++;
      if (completeCalls === 1) {
        firstAttempt.resolve();
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'transient store outage'
        );
      }
      if (scenario === 'relocate') {
        await allowSuccess.promise;
        return origComplete(req, sig);
      }
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'store still unreachable'
      );
    };

    const caller = new AbortController();
    const coord = new ZLinkUserSpotCreationCoordinator({
      store: flakyStore,
      leaseTracker: {
        async isOwnerTokenLive() {
          return true;
        }
      },
      admission: gate,
      targetHost: () => host,
      reservationTracker: tracker,
      target: async () => undefined
    });
    const pending = coord.handleRemoteCreate(
      makeSpotRecord(
        `spot-detached-${scenario}`,
        'Room',
        makeOp(scenario === 'shutdown' ? 301n : 302n)
      ),
      Buffer.from('req'),
      async () => ({ state: ZLinkSpotCreateState.Created }),
      async () => {},
      caller.signal
    );

    await firstAttempt.promise;
    // Caller operation ends while result settlement is still in progress.
    caller.abort(new DOMException('Caller deadline passed', 'AbortError'));
    gate.closeMembershipAdmission(
      scenario === 'shutdown'
        ? ZLinkFrameworkInternalErrorKind.RuntimeShutdown
        : ZLinkFrameworkInternalErrorKind.SpotMoving
    );
    let drained = false;
    const drain = gate.awaitMembershipDrain().then(() => {
      drained = true;
    });

    if (scenario === 'shutdown') {
      shutdownController.abort(new Error('Shutdown requested.'));
      const outcome = await Promise.race([
        pending.then(
          () => 'resolved',
          (err) => err?.name ?? 'error'
        ),
        delay(2_000, 'timeout')
      ]);
      assert.equal(outcome, 'TargetOutcomeUnconfirmedError');
      await drain;
      assert.equal(drained, true);
    } else {
      await delay(50);
      assert.equal(drained, false);
      allowSuccess.resolve();
      const result = await pending;
      assert.equal(result.result.state, ZLinkSpotCreateState.Created);
      await drain;
      assert.equal(drained, true);
    }
  }
});

test('User Spot reply encoding failure returns SpotMoving when the reservation ended before settlement', async () => {
  const fixture = await createRepoFixture();
  const ownerRef = { value: fixture.owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const host = makeTargetHost(ownerRef, stateRef);
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const spotId = 'spot-encode-reservation-ended';
  const origComplete = fixture.repo.completeCreation.bind(fixture.repo);
  const endingStore = Object.create(fixture.repo);
  endingStore.completeCreation = async (req, sig) => {
    const authKey = encodeAuthorityKey('user_spot', spotId);
    const current = await fixture.repo.readAuthority(authKey, sig);
    if (current.kind === 'snapshot') {
      await fixture.repo.abort({
        key: req.key,
        reservationId: req.reservationId,
        expectedStoreVersion: current.storeVersion.value,
        target: req.target
      });
    }
    return origComplete(req, sig);
  };
  let discarded = 0;
  let publicationAborted = 0;
  const coord = new ZLinkUserSpotCreationCoordinator({
    store: endingStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: tracker,
    encodeRemoteReply: () => {
      throw new Error('serializer failure');
    },
    target: async () => undefined
  });

  await assert.rejects(
    () =>
      coord.handleRemoteCreate(
        makeSpotRecord(spotId, 'Room', makeOp(303n)),
        Buffer.from('req'),
        async () => ({
          state: ZLinkSpotCreateState.Created,
          reply: Buffer.from('payload'),
          publication: {
            publish: async () => {},
            abort: async () => {
              publicationAborted++;
            }
          }
        }),
        async () => {
          discarded++;
        },
        new AbortController().signal
      ),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.Unavailable &&
      internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.SpotMoving
  );
  assert.equal(publicationAborted, 1);
  assert.equal(discarded, 1);
});

// ---- Real host tests (NestJS + ZLinkInMemoryProviderLocationStore) ----

class TestActor {
  constructor(context) {
    this.context = context;
  }
}
class TestActorFactory {
  async create(context) {
    return new TestActor(context);
  }
}

function createCountingProvider() {
  const inner = new ZLinkInMemoryProviderLocationStore();
  let terminalPuts = 0;
  const wrapped = {
    read: (key, signal) => inner.read(key, signal),
    scan: (request, signal) => inner.scan(request, signal),
    dispose: () => inner.dispose?.(),
    async write(request, signal) {
      for (const mutation of request.mutations) {
        if (mutation.kind === 'put' && mutation.key.value.startsWith('creation-terminal\0')) {
          terminalPuts++;
        }
      }
      return inner.write(request, signal);
    }
  };
  return {
    store: wrapped,
    inner,
    get terminalPuts() {
      return terminalPuts;
    }
  };
}

function isReadyAuthorityWrite(request) {
  return request.mutations.some((mutation) => {
    if (mutation.kind !== 'put' || !mutation.key.value.startsWith('authority\0')) return false;
    try {
      const parsed = JSON.parse(Buffer.from(mutation.bytes).toString('utf8'));
      return parsed.allocation?.state === 'active' && parsed.pendingCreation == null;
    } catch {
      return false;
    }
  });
}

async function createRealHost({ store, configure }) {
  const builder = nestjs.zlinkFramework();
  builder.addLocationStore(store);
  builder.configureLocations().pollingIntervalMs(20);
  const mesh = builder
    .addRouteMesh(MESH)
    .listen('tcp://127.0.0.1:0')
    .setRoutingIdPrefix('node-host');
  const providers = [];
  configure(builder, mesh, providers);

  class AppModule {}
  Module({ imports: [nestjs.ZLinkModule.forRoot(builder.build())], providers })(AppModule);
  const context = await NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
  const runtime = context.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  await waitForMeshReady(runtime, MESH);
  return { context, runtime };
}

for (const decision of ['accept', 'reject']) {
  test(
    `real host Actor creation ${decision} with unencodable reply records Failed once and allows retry`,
    { timeout: 20_000 },
    async () => {
      let failReply = true;
      let createCalls = 0;
      let destroyed = 0;
      class ReplyEntrySpot {
        async onCreateActor() {
          createCalls++;
          if (failReply) {
            const circular = {};
            circular.self = circular;
            return { accepted: decision === 'accept', reply: circular };
          }
          return { accepted: true };
        }
        async onActorJoin() {
          return { accepted: true };
        }
        async onJoinedActor() {}
        async onLeaveActor() {}
      }
      Injectable({ scope: Scope.TRANSIENT })(ReplyEntrySpot);
      Injectable({ scope: Scope.TRANSIENT })(TestActorFactory);

      const tracked = createCountingProvider();
      const { context, runtime } = await createRealHost({
        store: tracked.store,
        configure: (_builder, mesh, providers) => {
          mesh
            .objects()
            .server()
            .addEntrySpot(ReplyEntrySpot, 'TestActor')
            .addActorFactory('TestActor', TestActorFactory, (factory) =>
              factory.disableRelocation()
            );
          providers.push(ReplyEntrySpot, TestActorFactory);
        }
      });
      const origDestroy = runtime.actorManager.discardCreatedActor.bind(runtime.actorManager);
      runtime.actorManager.discardCreatedActor = async (...args) => {
        destroyed++;
        return origDestroy(...args);
      };

      try {
        const actors = context.get(nestjs.ZLINK_ACTOR_MANAGER);
        await assert.rejects(
          () => actors.getOrCreate('actor-real-bad-reply', 'TestActor').inMesh(MESH).submit(),
          (err) =>
            err instanceof ZLinkFrameworkException &&
            err.kind === ZLinkFrameworkErrorKind.InternalFailure
        );
        assert.equal(createCalls, 1);
        assert.equal(tracked.terminalPuts, 1);
        if (decision === 'accept') {
          assert.equal(destroyed, 1);
        }
        assert.equal(
          runtime.actorManager.getState('actor-real-bad-reply')?.hasActorOrCreation ?? false,
          false
        );

        failReply = false;
        const next = await actors
          .getOrCreate('actor-real-bad-reply', 'TestActor')
          .inMesh(MESH)
          .submit();
        assert.equal(next.status, 'created');
      } finally {
        await runtime.shutdown({ deadlineMs: 5_000 }).catch(() => undefined);
        await context.close().catch(() => undefined);
      }
    }
  );
}

test('only a live membership claim admits a detached creation after admission closes', async () => {
  const gate = new ZLinkRuntimeAdmissionGate();
  const release = deferred();
  let target;
  let late;
  await gate.runMembershipOperation('caller', async () => {
    gate.closeMembershipAdmission();
    late = release.promise.then(() => runTargetCreationAdmission(gate, 'late', async () => {}));
    await runTargetCreationAdmission(gate, 'nested', async () => {});
    assert.equal(gate.hasActiveMembershipOperations, true);
    assert.equal(gate.isInMembershipOperation, true);
    target = runTargetCreationAdmission(gate, 'accepted', async () => {
      await release.promise;
      assert.equal(gate.isInMembershipOperation, true);
    });
  });
  assert.equal(gate.hasActiveMembershipOperations, true);
  release.resolve();
  await assert.rejects(late, { kind: ZLinkFrameworkErrorKind.Unavailable });
  await target;
  assert.equal(gate.hasActiveMembershipOperations, false);
});

for (const kind of ['actor', 'spot']) {
  for (const scenario of ['before-write', 'live', 'cancelled', 'deadline', 'stop']) {
    test(
      `real host Shutdown waits for held Ready write during ${kind} creation (${scenario})`,
      { timeout: 20_000 },
      async (t) => {
        const readyEntered = deferred();
        const readyRelease = deferred();
        class OpenEntrySpot {
          async onCreateActor() {
            return { accepted: true };
          }
          async onActorJoin() {
            return { accepted: true };
          }
          async onJoinedActor() {}
          async onLeaveActor() {}
        }
        class OpenSpot {
          async onCreate() {
            return { accepted: true };
          }
        }
        Injectable({ scope: Scope.TRANSIENT })(OpenEntrySpot);
        Injectable({ scope: Scope.TRANSIENT })(OpenSpot);
        Injectable({ scope: Scope.TRANSIENT })(TestActorFactory);

        const provider = new ZLinkInMemoryProviderLocationStore();
        const beforeWrite = scenario === 'before-write';
        if (beforeWrite) {
          const write = provider.write.bind(provider);
          t.mock.method(provider, 'write', async (request, signal) => {
            if (isReadyAuthorityWrite(request)) {
              readyEntered.resolve();
              await readyRelease.promise;
            }
            return write(request, signal);
          });
        }
        const { context, runtime } = await createRealHost({
          store: provider,
          configure: (_builder, mesh, providers) => {
            const objects = mesh.objects().server();
            if (kind === 'actor') {
              objects
                .addEntrySpot(OpenEntrySpot, 'TestActor')
                .addActorFactory('TestActor', TestActorFactory, (f) => f.disableRelocation());
              providers.push(OpenEntrySpot, TestActorFactory);
            } else {
              objects.addSpotFactory('OpenSpot', OpenSpot, (f) => f.disableRelocation());
              providers.push(OpenSpot);
            }
          }
        });

        if (!beforeWrite) {
          // Hold a successful answer outside the provider so its own close is independent.
          const store = runtime.locationOwner.currentStores.locationStore;
          const complete = store.completeCreation.bind(store);
          t.mock.method(store, 'completeCreation', async (...args) => {
            const result = await complete(...args);
            readyEntered.resolve();
            await readyRelease.promise;
            return result;
          });
        }

        // A remote caller can leave independently of the target. Keep the target request
        // live even at the host deadline to check that the host can end settlement by itself.
        const actor = kind === 'actor';
        const coordinator = actor ? runtime.actorPlacement : runtime.userSpotCoordinator;
        const original = coordinator.handleRemoteCreate.bind(coordinator);
        const targetSignalIndex = actor ? 3 : 4;
        const caller = new AbortController();
        const publication = actor
          ? t.mock.method(runtime.actorManager, 'adoptCreatedAuthority')
          : t.mock.method(runtime.spotManager, 'publishUserSpot');
        let target;
        t.mock.method(coordinator, 'handleRemoteCreate', (...args) => {
          args[targetSignalIndex] = caller.signal;
          target = original(...args);
          target.catch(() => {});
          return target;
        });
        try {
          const call = actor
            ? context
                .get(nestjs.ZLINK_ACTOR_MANAGER)
                .getOrCreate('actor-ready-shutdown', 'TestActor')
            : context.get(nestjs.ZLINK_SPOT_MANAGER).getOrCreate('spot-ready-shutdown', 'OpenSpot');
          const creation = call.inMesh(MESH).submit(caller.signal);
          const outcome = Promise.allSettled([creation]);
          await readyEntered.promise;
          if (scenario === 'cancelled') {
            caller.abort();
            assert.equal((await outcome)[0].status, 'rejected');
          }

          const deadlineMs = 5_000;
          if (scenario === 'deadline') t.mock.timers.enable({ apis: ['setTimeout'] });
          const drainEntered = deferred();
          if (beforeWrite) {
            const drain = runtime.admission.awaitZero.bind(runtime.admission);
            t.mock.method(runtime.admission, 'awaitZero', (...args) => {
              const pending = drain(...args);
              drainEntered.resolve();
              return pending;
            });
          }
          const shutdown = scenario === 'stop' ? runtime.stop() : runtime.shutdown({ deadlineMs });
          if (scenario === 'deadline' || scenario === 'stop') {
            if (scenario === 'deadline') {
              t.mock.timers.tick(deadlineMs);
              t.mock.timers.reset();
            }
            const stopped = await shutdown;
            if (scenario === 'deadline') {
              assert.equal(stopped.outcome, ZLinkFrameworkTerminationOutcome.ForceStopped);
            }
            assert.equal(runtime.admission.hasActiveMembershipOperations, false);
            await assert.rejects(target);
            readyRelease.resolve();
            await new Promise((resolve) => setImmediate(resolve));
            assert.equal(publication.mock.callCount(), 0);
            return;
          }

          const shutdownDone = t.mock.fn();
          shutdown.then(shutdownDone, shutdownDone);
          if (beforeWrite) await Promise.race([drainEntered.promise, shutdown]);
          await new Promise((resolve) => setImmediate(resolve));
          assert.equal(shutdownDone.mock.callCount(), 0, 'shutdown must wait for Ready');
          assert.equal(runtime.admission.hasActiveMembershipOperations, true);
          assert.equal(publication.mock.callCount(), 0);
          readyRelease.resolve();
          const published = await target;
          if (actor) assert.equal(published.tail.createResult, 'created');
          else assert.equal(published.result.state, ZLinkSpotCreateState.Created);
          if (beforeWrite || scenario === 'live') {
            const created = await creation;
            if (actor) assert.equal(created.status, 'created');
            else assert.equal(created.state, ZLinkSpotCreateState.Created);
          }
          const terminated = await shutdown;
          assert.equal(publication.mock.callCount(), 1);
          assert.equal(terminated.outcome, ZLinkFrameworkTerminationOutcome.Stopped);
          assert.equal(terminated.reason, ZLinkFrameworkTerminationReason.None);
        } finally {
          readyRelease.resolve();
          await context.close();
        }
      }
    );
  }

  for (const decision of ['accept', 'reject']) {
    test(
      `real host Shutdown waits for held ${kind} creation callback (${decision})`,
      { timeout: 20_000 },
      async () => {
        const callbackEntered = deferred();
        const callbackRelease = deferred();
        const tracked = createCountingProvider();

        class HeldEntrySpot {
          async onCreateActor() {
            callbackEntered.resolve();
            await callbackRelease.promise;
            return { accepted: decision === 'accept' };
          }
          async onActorJoin() {
            return { accepted: true };
          }
          async onJoinedActor() {}
          async onLeaveActor() {}
        }
        class HeldSpot {
          async onCreate() {
            callbackEntered.resolve();
            await callbackRelease.promise;
            return { accepted: decision === 'accept' };
          }
        }
        Injectable({ scope: Scope.TRANSIENT })(HeldEntrySpot);
        Injectable({ scope: Scope.TRANSIENT })(HeldSpot);
        Injectable({ scope: Scope.TRANSIENT })(TestActorFactory);

        const { context, runtime } = await createRealHost({
          store: tracked.store,
          configure: (_builder, mesh, providers) => {
            const objects = mesh.objects().server();
            if (kind === 'actor') {
              objects
                .addEntrySpot(HeldEntrySpot, 'TestActor')
                .addActorFactory('TestActor', TestActorFactory, (f) => f.disableRelocation());
              providers.push(HeldEntrySpot, TestActorFactory);
            } else {
              objects.addSpotFactory('HeldSpot', HeldSpot, (f) => f.disableRelocation());
              providers.push(HeldSpot);
            }
          }
        });

        try {
          const createPromise =
            kind === 'actor'
              ? context
                  .get(nestjs.ZLINK_ACTOR_MANAGER)
                  .getOrCreate(`actor-cb-shutdown-${decision}`, 'TestActor')
                  .inMesh(MESH)
                  .submit()
              : context
                  .get(nestjs.ZLINK_SPOT_MANAGER)
                  .getOrCreate(`spot-cb-shutdown-${decision}`, 'HeldSpot')
                  .inMesh(MESH)
                  .submit();

          await callbackEntered.promise;
          let shutdownDone = false;
          const shutdownPromise = runtime.shutdown({ deadlineMs: 5_000 }).then((result) => {
            shutdownDone = true;
            return result;
          });
          await delay(100);
          assert.equal(shutdownDone, false, 'shutdown must wait for the held creation callback');

          callbackRelease.resolve();
          const result = await createPromise;
          const terminated = await shutdownPromise;
          if (kind === 'actor') {
            assert.equal(result.status, decision === 'accept' ? 'created' : 'rejected');
          } else {
            assert.equal(
              result.state,
              decision === 'accept' ? ZLinkSpotCreateState.Created : ZLinkSpotCreateState.Rejected
            );
          }
          assert.equal(terminated.outcome, ZLinkFrameworkTerminationOutcome.Stopped);
          assert.equal(terminated.reason, ZLinkFrameworkTerminationReason.None);
        } finally {
          callbackRelease.resolve();
          await runtime.shutdown({ deadlineMs: 2_000 }).catch(() => undefined);
          await context.close().catch(() => undefined);
        }
      }
    );
  }
}

test(
  'real host User Spot creation failure before Ready does not invoke onClosing, while closing a Ready Spot invokes it once',
  { timeout: 20_000 },
  async () => {
    let failCreate = true;
    let closingCalls = 0;
    class LifecycleSpot {
      async onCreate() {
        if (failCreate) throw new Error('create rejected by exception');
        return { accepted: true };
      }
      async onClosing() {
        closingCalls++;
      }
    }
    Injectable({ scope: Scope.TRANSIENT })(LifecycleSpot);

    const tracked = createCountingProvider();
    const { context, runtime } = await createRealHost({
      store: tracked.store,
      configure: (_builder, mesh, providers) => {
        mesh
          .objects()
          .server()
          .addSpotFactory('LifecycleSpot', LifecycleSpot, (f) => f.disableRelocation());
        providers.push(LifecycleSpot);
      }
    });

    try {
      const spots = context.get(nestjs.ZLINK_SPOT_MANAGER);
      await assert.rejects(
        () => spots.getOrCreate('spot-closing-check', 'LifecycleSpot').inMesh(MESH).submit(),
        (err) =>
          err instanceof ZLinkFrameworkException &&
          err.kind === ZLinkFrameworkErrorKind.InternalFailure
      );
      assert.equal(closingCalls, 0);

      failCreate = false;
      const created = await spots
        .getOrCreate('spot-closing-check', 'LifecycleSpot')
        .inMesh(MESH)
        .submit();
      assert.equal(created.state, ZLinkSpotCreateState.Created);
      assert.equal(closingCalls, 0);

      await spots.close(created.spot);
      assert.equal(closingCalls, 1);
    } finally {
      await runtime.shutdown({ deadlineMs: 5_000 }).catch(() => undefined);
      await context.close().catch(() => undefined);
    }
  }
);
