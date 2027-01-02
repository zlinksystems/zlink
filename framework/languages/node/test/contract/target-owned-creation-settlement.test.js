'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCreateState
} = require('../../packages/framework/dist');
const { ZLinkLocationWriteIntent } = require('../../packages/framework/dist/internal');
const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  ZLinkInstanceActivationAuthority
} = require('../../packages/framework/dist/runtime/host/instance-activation-authority');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const {
  ZLinkUnconfirmedReservationTracker,
  TargetOutcomeUnconfirmedError,
  isTargetOutcomeUnconfirmedError,
  reserveTargetCreation,
  settleTargetCreationWithKey
} = require('../../packages/framework/dist/runtime/locations/target-creation-settlement');
const {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} = require('../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const {
  encodeServiceUserSpotAuthorityPayload,
  encodeServiceInstanceAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  encodeAuthorityRecord
} = require('../../packages/framework/dist/runtime/locations/authority-record-codec');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  internalFrameworkErrorKindFromWireReply,
  internalFrameworkWireReply
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  CREATION_REQUEST_PACKET_NAME,
  encodeStatefulReply,
  decodeStatefulReply
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  encodeActorCreateHeader,
  encodeUserSpotCreateHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const { ZLinkSpotKind } = require('../../packages/framework/dist/contracts/Spots');

const OWNER_A = { ownerId: 'owner-a', leaseGeneration: 1n };
const TARGET_RID = 'node-a';
const TARGET_GEN = 7n;
const MESH = 'play';
const ENTRY_SPOT_ID = 'entry-a';
const SOURCE_RID = 'source-1';
const SOURCE_GEN = 3n;

function makeOp(low = 1n, high = 1n) {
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
    deadlineUnixMs: BigInt(Date.now() + 5_000),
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
    deadlineUnixMs: BigInt(Date.now() + 5_000),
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
  let nowMs = opts.initialNowMs ?? Date.now();
  const now = () => new Date(nowMs);
  const provider = new ZLinkInMemoryProviderLocationStore(now);
  const repo = new ZLinkLocationStoreRepository(
    provider,
    now,
    undefined,
    () => performance.now(),
    5_000
  );
  await repo.ensureStoreFormat?.();
  const claim = await repo.claimOwnerLease(OWNER_A.ownerId, opts.leaseTtlMs ?? 60_000);
  assert.equal(claim.kind, 'claimed');
  const owner = claim.token;
  await repo.updateMeshNode(
    {
      meshName: MESH,
      rid: TARGET_RID,
      lifecycleGeneration: TARGET_GEN,
      descriptorRevision: 1n,
      endpoint: 'inproc://node-a',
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
        },
        {
          objectKind: 'instance_spot',
          stableType: 'Lobby',
          policy: 'recreate',
          hasSnapshotAdapter: false,
          limit: 0,
          entryAccepted: false
        }
      ],
      objectRole: 'server',
      placementWeight: 100,
      populationCapacity: {
        actors: { active: 0, reserved: 0, limit: opts.actorLimit ?? 10 },
        spots: { active: 0, reserved: 0, limit: opts.spotLimit ?? 10 },
        spotTypes: [
          {
            objectKind: 'user_spot',
            stableType: 'Room',
            active: 0,
            reserved: 0,
            limit: opts.spotLimit ?? 10
          },
          {
            objectKind: 'instance_spot',
            stableType: 'Lobby',
            active: 0,
            reserved: 0,
            limit: opts.spotLimit ?? 10
          }
        ]
      },
      activationConcurrency: { active: 0, limit: 10 },
      state: ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: 'default',
      ownerId: owner.ownerId,
      leaseGeneration: owner.leaseGeneration,
      updatedAt: new Date(nowMs)
    },
    ZLinkLocationWriteIntent.NewClaim
  );
  return {
    provider,
    repo,
    owner,
    advanceTime(ms) {
      nowMs += ms;
    }
  };
}

function makeTargetHost(ownerRef, stateRef, nodeGenRef, options = {}) {
  const listeners = new Set();
  return {
    meshName: MESH,
    nodeRid: TARGET_RID,
    get nodeGeneration() {
      return nodeGenRef.value;
    },
    entrySpotId: ENTRY_SPOT_ID,
    owner: () => ownerRef.value,
    state: () => stateRef.value,
    canHostActor: options.canHostActor ?? ((t) => t === 'Player'),
    canHostSpot: options.canHostSpot ?? ((t) => t === 'Room'),
    subscribeLeaseEnded(cb) {
      listeners.add(cb);
      return () => listeners.delete(cb);
    },
    notifyEnded() {
      for (const cb of [...listeners]) cb();
    }
  };
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('creation-operation-terminal-v2 and reply tail preserve object id and generation on Rejected', () => {
  const encoded = encodeCreationOperationTerminal({
    terminalResult: RequestResult.Ok,
    failureCode: ServiceWireFrameworkErrorCode.none,
    creation: {
      createResult: 'rejected',
      actor: { actorId: 'spot-9', objectGeneration: 42n }
    },
    applicationPayload: {
      packetName: 'ZLinkFrameworkUserSpotReply',
      contentType: 'application/octet-stream',
      payload: Buffer.from('reason')
    }
  });
  const decoded = decodeCreationOperationTerminal(encoded);
  assert.equal(decoded.creation.createResult, 'rejected');
  assert.equal(decoded.creation.actor.actorId, 'spot-9');
  assert.equal(decoded.creation.actor.objectGeneration, 42n);
  assert.deepEqual(decoded.applicationPayload.payload, Buffer.from('reason'));

  const replyHead = encodeStatefulReply(
    11n,
    RequestResult.Ok,
    ServiceWireFrameworkErrorCode.none,
    {
      kind: 'actorCreate',
      createResult: 'rejected',
      actor: { nodeRid: TARGET_RID, actorId: 'actor-9', generation: 17n }
    },
    {
      packetName: 'ZLinkFrameworkActorCreateReply',
      contentType: 'application/octet-stream'
    }
  );
  const replyDecoded = decodeStatefulReply(
    [replyHead, Buffer.from('denied')],
    11n,
    'actorCreate',
    TARGET_RID
  );
  assert.equal(replyDecoded.tail.kind, 'actorCreate');
  assert.equal(replyDecoded.tail.createResult, 'rejected');
  assert.equal(replyDecoded.tail.actor.actorId, 'actor-9');
  assert.equal(replyDecoded.tail.actor.generation, 17n);
});

test('authority record with extra pendingCreation fields fails with DataLost for all object kinds', async () => {
  const { provider, repo, owner } = await createRepoFixture();
  for (const kind of ['actor', 'user_spot', 'instance_spot']) {
    const id = `extra-${kind}`;
    const key = encodeAuthorityKey(kind, id);
    const payload =
      kind === 'actor'
        ? encodeActorAuthorityIdentity({
            actorType: 'Player',
            actor: { actorId: id, objectGeneration: 1n, meshName: MESH, nodeRid: TARGET_RID },
            meshName: MESH,
            ownerNodeGeneration: TARGET_GEN,
            owner,
            state: 'creating',
            spotId: ENTRY_SPOT_ID,
            spotGeneration: TARGET_GEN,
            spotKind: ZLinkSpotKind.Entry
          })
        : kind === 'user_spot'
          ? encodeServiceUserSpotAuthorityPayload({
              state: 'creating',
              stableType: 'Room',
              spotId: id,
              ownerId: owner.ownerId,
              ownerLeaseGeneration: owner.leaseGeneration,
              ownerMeshName: MESH,
              ownerNodeRid: TARGET_RID,
              ownerNodeGeneration: TARGET_GEN
            })
          : encodeServiceInstanceAuthorityPayload({
              state: 'coldActivating',
              stableType: 'Lobby',
              spotId: id,
              ownerId: owner.ownerId,
              ownerLeaseGeneration: owner.leaseGeneration,
              ownerMeshName: MESH,
              ownerNodeRid: TARGET_RID,
              ownerNodeGeneration: TARGET_GEN
            });
    const base = JSON.parse(
      Buffer.from(
        encodeAuthorityRecord({
          snapshot: {
            payload,
            objectGeneration: 1n,
            authorityOwnerGeneration: 1n,
            ownerId: owner.ownerId,
            ownerLeaseGeneration: owner.leaseGeneration,
            allocation: {
              state: 'reserved',
              objectKind: kind,
              stableType: kind === 'actor' ? 'Player' : kind === 'user_spot' ? 'Room' : 'Lobby',
              descriptor: { meshName: MESH, rid: TARGET_RID },
              descriptorLifecycleGeneration: TARGET_GEN,
              capacity:
                kind === 'actor'
                  ? { actors: 1, spots: 0 }
                  : {
                      actors: 0,
                      spots: 1,
                      spotType: {
                        objectKind: kind,
                        stableType: kind === 'user_spot' ? 'Room' : 'Lobby',
                        count: 1
                      }
                    }
            },
            pendingCreation: { reservationId: `res-${kind}` }
          }
        })
      ).toString('utf8')
    );
    base.pendingCreation.extraField = 'unexpected';
    await provider.write({
      conditions: [],
      mutations: [
        {
          kind: 'put',
          key: { value: `authority\0${kind === 'actor' ? 'actor' : 'spot'}\0${id}` },
          bytes: Buffer.from(JSON.stringify(base), 'utf8')
        }
      ]
    });
    await assert.rejects(
      () => repo.readAuthority(key),
      (error) =>
        error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost
    );
  }
});

test('source creation reserves nothing in the Store and excludes only targets replying routeNotConnected', async () => {
  const { repo, owner } = await createRepoFixture();
  const reserveCalls = [];
  const origReserve = repo.reserve.bind(repo);
  repo.reserve = async (...args) => {
    reserveCalls.push(args[0]);
    return origReserve(...args);
  };
  const targets = [
    {
      meshName: MESH,
      nodeRid: 'full-node',
      nodeGeneration: 1n,
      entrySpotId: 'entry-full',
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    },
    {
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }
  ];
  const calls = [];
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    target: async (_mesh, _type, _sig, excluded) =>
      targets.find(
        (t) =>
          !excluded.contains({
            rid: t.nodeRid,
            lifecycleGeneration: t.nodeGeneration,
            descriptorRevision: 1n,
            ownerId: t.owner.ownerId,
            leaseGeneration: t.owner.leaseGeneration
          })
      ),
    remoteCreate: async (_mesh, targetRid, req) => {
      calls.push(targetRid);
      if (targetRid === 'full-node') {
        return internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.RouteNotConnected);
      }
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: { actorId: req.actorId, generation: 5n, nodeRid: targetRid }
        }
      };
    }
  });
  const result = await coordinator.create('a1', 'Player', false, MESH, Buffer.from('req'), 2_000);
  assert.equal(reserveCalls.length, 0);
  assert.deepEqual(calls, ['full-node', TARGET_RID]);
  assert.equal(result.status, 'created');
  assert.equal(result.actor.objectGeneration, 5n);
});

test('source reads stored Rejected and Created terminal once when transport reply is absent without resending', async () => {
  const cases = [
    {
      spotId: 'spot-rej',
      state: ZLinkSpotCreateState.Rejected,
      replyText: 'nope'
    },
    {
      spotId: 'spot-created',
      state: ZLinkSpotCreateState.Created,
      replyText: 'ok'
    }
  ];
  for (const scenario of cases) {
    const { repo, owner } = await createRepoFixture();
    const ownerRef = { value: owner };
    const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
    const nodeGenRef = { value: TARGET_GEN };
    const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
    const tracker = new ZLinkUnconfirmedReservationTracker();
    let terminalReads = 0;
    const origReadTerminal = repo.readCreationTerminal.bind(repo);
    const countingStore = Object.assign(Object.create(repo), repo, {
      async readCreationTerminal(op, signal) {
        terminalReads++;
        return origReadTerminal(op, signal);
      }
    });
    const origRemote = async (meshName, _rid, req, payload) => {
      await spotCoord.handleRemoteCreate(
        {
          kind: 'userSpotCreate',
          meshName,
          correlation: 1n,
          operation: req.operation,
          sourceNodeRid: SOURCE_RID,
          sourceNodeGeneration: SOURCE_GEN,
          spotId: req.spotId,
          stableType: req.stableType,
          deadlineUnixMs: req.deadlineUnixMs,
          targetNodeRid: req.targetNodeRid,
          targetNodeGeneration: req.targetNodeGeneration,
          payloadDescriptor: req.payloadDescriptor
        },
        payload.payload,
        async () => ({ state: scenario.state, reply: Buffer.from(scenario.replyText) }),
        async () => {},
        new AbortController().signal
      );
      throw new Error('transport reply absent');
    };
    const baseSpotOptions = {
      store: countingStore,
      leaseTracker: {
        async isOwnerTokenLive() {
          return true;
        }
      },
      reservationTracker: tracker,
      targetHost: () => host,
      sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
      encodeRemoteReply: (reply) => Buffer.from(reply),
      decodeRemoteReply: (bytes) => Buffer.from(bytes).toString('utf8'),
      target: async () => ({
        meshName: MESH,
        nodeRid: TARGET_RID,
        nodeGeneration: TARGET_GEN,
        descriptorRevision: 1n,
        owner,
        isLocal: false
      })
    };
    const spotCoord = new ZLinkUserSpotCreationCoordinator({
      ...baseSpotOptions,
      remoteCreate: origRemote
    });
    let remoteCalls = 0;
    const wrappedCoord = new ZLinkUserSpotCreationCoordinator({
      ...baseSpotOptions,
      remoteCreate: async (...args) => {
        remoteCalls++;
        return origRemote(...args);
      }
    });
    const res = await wrappedCoord.getOrCreate(
      {
        meshName: MESH,
        spotId: scenario.spotId,
        stableType: 'Room',
        requestPayload: Buffer.from('hi'),
        timeoutMs: 2_000
      },
      async () => {
        assert.fail('local materialize should not run');
      }
    );
    assert.equal(remoteCalls, 1, scenario.spotId);
    assert.equal(terminalReads, 1, scenario.spotId);
    assert.equal(res.result.state, scenario.state, scenario.spotId);
    assert.ok(res.spot.objectGeneration > 0n, scenario.spotId);
    assert.equal(res.result.reply, scenario.replyText, scenario.spotId);
  }
});

test('target conflict on capacity retries terminal settlement without re-running callback', async () => {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const readOrder = [];
  let completeCalls = 0;
  const origComplete = repo.completeCreation.bind(repo);
  const origReadAuthority = repo.readAuthority.bind(repo);
  const origReadTerminal = repo.readCreationTerminal.bind(repo);
  const wrappedStore = Object.assign(Object.create(repo), repo, {
    async readAuthority(key, signal) {
      readOrder.push('authority');
      return origReadAuthority(key, signal);
    },
    async readCreationTerminal(op, signal) {
      readOrder.push('terminal');
      return origReadTerminal(op, signal);
    },
    async completeCreation(req, signal) {
      completeCalls++;
      if (completeCalls === 1) {
        readOrder.length = 0;
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'concurrent capacity update'
        );
      }
      return origComplete(req, signal);
    }
  });
  let callbackCount = 0;
  const coord = new ZLinkActorPlacementCoordinator({
    store: wrappedStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: tracker,
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  const op = makeOp(10n);
  const res = await coord.handleRemoteCreate(
    makeActorRecord('actor-retry', 'Player', op),
    Buffer.from('req'),
    async (_payload, authority) => {
      callbackCount++;
      return {
        result: 'created',
        actor: {
          actorId: 'actor-retry',
          objectGeneration: authority.objectGeneration,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        entrySpotId: ENTRY_SPOT_ID,
        entrySpotGeneration: TARGET_GEN
      };
    },
    new AbortController().signal,
    MESH
  );
  assert.equal(callbackCount, 1);
  assert.equal(completeCalls, 2);
  assert.deepEqual(readOrder.slice(0, 2), ['authority', 'terminal']);
  assert.equal(res.tail.createResult, 'created');
  assert.equal(tracker.size, 0);
});

async function actorAfterLostReserveReply(onComplete) {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const origReserve = repo.reserve.bind(repo);
  const wrappedStore = Object.assign(Object.create(repo), repo, {
    async reserve(...args) {
      await origReserve(...args);
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'lost Reserve reply');
    },
    completeCreation: onComplete ?? repo.completeCreation.bind(repo)
  });
  const coord = new ZLinkActorPlacementCoordinator({
    store: wrappedStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: tracker,
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  return { repo, owner, tracker, coord, stateRef };
}

test('failed Actor creation releases a continued reservation for same-lease renewal', async () => {
  const { repo, owner, tracker, coord, stateRef } = await actorAfterLostReserveReply();
  const key = encodeAuthorityKey('actor', 'actor-unsettled');
  let invoked = false;
  await assert.rejects(
    coord.handleRemoteCreate(
      makeActorRecord('actor-unsettled', 'Player', makeOp(11n)),
      Buffer.from('req'),
      async () => {
        invoked = true;
        stateRef.value = ZLinkFrameworkRuntimeState.Error;
        throw new Error('target stopped serving');
      },
      new AbortController().signal,
      MESH
    )
  );
  assert.equal(invoked, true);
  assert.equal((await repo.readAuthority(key)).allocation.state, 'reserved');
  stateRef.value = ZLinkFrameworkRuntimeState.Serving;
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal((await repo.readAuthority(key)).kind, 'missing');
  assert.equal(tracker.size, 0);
});

test('caller cancellation during settlement cannot release a continued Actor reservation', async () => {
  const caller = new AbortController();
  let attempts = 0;
  let duringRetry;
  const { repo, owner, tracker, coord } = await actorAfterLostReserveReply(async (req, signal) => {
    if (++attempts === 1) {
      caller.abort(new Error('caller deadline expired'));
      await tracker.settleOnRenewal(repo, () => owner);
      duringRetry = await repo.readAuthority(encodeAuthorityKey('actor', 'actor-retry'));
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'retry');
    }
    return repo.completeCreation(req, signal);
  });
  const op = makeOp(10n);
  const res = await coord.handleRemoteCreate(
    makeActorRecord('actor-retry', 'Player', op),
    Buffer.from('req'),
    async (_payload, authority) => {
      return {
        result: 'created',
        actor: {
          actorId: 'actor-retry',
          objectGeneration: authority.objectGeneration,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        entrySpotId: ENTRY_SPOT_ID,
        entrySpotGeneration: TARGET_GEN
      };
    },
    caller.signal,
    MESH
  );
  assert.equal(duringRetry.allocation.state, 'reserved');
  assert.equal(attempts, 2);
  assert.equal(res.tail.createResult, 'created');
  assert.equal(tracker.size, 0);
});

test('terminal write after retention expiry omits creation-terminal and updates authority', async () => {
  const startNow = Date.now();
  const { repo, owner, advanceTime } = await createRepoFixture({
    initialNowMs: startNow,
    leaseTtlMs: 600_000
  });
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const op = makeOp(11n);
  const coord = new ZLinkActorPlacementCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  const res = await coord.handleRemoteCreate(
    makeActorRecord('actor-expired-term', 'Player', op, {
      deadlineUnixMs: BigInt(startNow + 1_000)
    }),
    Buffer.from('req'),
    async (_payload, authority) => {
      // Advance Store clock past deadline + 5 min retention.
      advanceTime(302_000);
      return {
        result: 'created',
        actor: {
          actorId: 'actor-expired-term',
          objectGeneration: authority.objectGeneration,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        entrySpotId: ENTRY_SPOT_ID,
        entrySpotGeneration: TARGET_GEN
      };
    },
    new AbortController().signal,
    MESH
  );
  assert.equal(res.tail.createResult, 'created');
  const terminal = await repo.readCreationTerminal({
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: SOURCE_GEN,
    operationId: op
  });
  assert.equal(terminal.kind, 'missing');
  const auth = await repo.readAuthority(encodeAuthorityKey('actor', 'actor-expired-term'));
  assert.equal(auth.kind, 'snapshot');
  assert.equal(auth.allocation.state, 'active');
});

test('pre-callback failure and callback cancellation abort reservation without writing Failed terminal', async () => {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const actorCoord = new ZLinkActorPlacementCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: tracker,
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });

  // Pre-callback error
  const op1 = makeOp(21n);
  await assert.rejects(() =>
    actorCoord.handleRemoteCreate(
      makeActorRecord('actor-pre', 'Player', op1),
      Buffer.from('req'),
      async () => {
        const err = new Error('decode failure');
        err.zlinkCreationPreparationError = true;
        throw err;
      },
      new AbortController().signal,
      MESH
    )
  );
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('actor', 'actor-pre'))).kind,
    'missing'
  );
  assert.equal(
    (
      await repo.readCreationTerminal({
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN,
        operationId: op1
      })
    ).kind,
    'missing'
  );

  // Cancellation during callback
  const op2 = makeOp(22n);
  const controller = new AbortController();
  await assert.rejects(() =>
    actorCoord.handleRemoteCreate(
      makeActorRecord('actor-cancel', 'Player', op2),
      Buffer.from('req'),
      async () => {
        controller.abort(new Error('cancelled'));
        throw new Error('cancelled');
      },
      controller.signal,
      MESH
    )
  );
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('actor', 'actor-cancel'))).kind,
    'missing'
  );
  assert.equal(
    (
      await repo.readCreationTerminal({
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN,
        operationId: op2
      })
    ).kind,
    'missing'
  );
});

test('renewal leaves live reservation untouched while its Reserve reply is delayed', async () => {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const gate = deferred();
  const origReserve = repo.reserve.bind(repo);
  const wrapped = Object.assign(Object.create(repo), repo, {
    async reserve(req, sig, deadline) {
      const result = await origReserve(req, sig, deadline);
      await gate.promise;
      return result;
    }
  });
  const pending = reserveTargetCreation({
    store: wrapped,
    tracker,
    request: {
      key: { kind: 'actor', globalId: 'actor-live-reserve' },
      intent: { stableType: 'Player' },
      target: {
        meshName: MESH,
        nodeRid: TARGET_RID,
        nodeLifecycleGeneration: TARGET_GEN,
        owner
      },
      creatingPayload: encodeActorAuthorityIdentity({
        actorType: 'Player',
        actor: {
          actorId: 'actor-live-reserve',
          objectGeneration: 1n,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        meshName: MESH,
        ownerNodeGeneration: TARGET_GEN,
        owner,
        state: 'creating',
        spotId: ENTRY_SPOT_ID,
        spotGeneration: TARGET_GEN,
        spotKind: ZLinkSpotKind.Entry
      }),
      capacity: { actors: 1, spots: 0 },
      operation: {
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN,
        operationId: makeOp(30n)
      }
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000),
    expired: () => false,
    ownsLive: () => true
  });
  await new Promise((r) => setImmediate(r));
  await tracker.settleOnRenewal(repo, () => owner);
  const mid = await repo.readAuthority(encodeAuthorityKey('actor', 'actor-live-reserve'));
  assert.equal(mid.kind, 'snapshot');
  assert.equal(mid.allocation.state, 'reserved');
  gate.resolve();
  const reserved = await pending;
  assert.equal(reserved.kind, 'reserved');
});

test('target lease end and lifecycle end each suppress reply immediately when settlement write does not reply', async () => {
  for (const mode of ['leaseEnd', 'lifecycleEnd']) {
    for (const kind of ['actor', 'user_spot']) {
      const { repo, owner } = await createRepoFixture();
      const ownerRef = { value: owner };
      const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
      const nodeGenRef = { value: TARGET_GEN };
      const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
      const writeEntered = deferred();
      const never = deferred();
      const wrapped = Object.assign(Object.create(repo), repo, {
        async completeCreation() {
          writeEntered.resolve();
          return never.promise;
        }
      });
      const op = makeOp(kind === 'actor' ? 40n : 41n);
      const started =
        kind === 'actor'
          ? new ZLinkActorPlacementCoordinator({
              store: wrapped,
              leaseTracker: {
                async isOwnerTokenLive() {
                  return true;
                }
              },
              targetHost: () => host,
              reservationTracker: new ZLinkUnconfirmedReservationTracker(),
              target: async () => undefined,
              remoteCreate: async () => assert.fail('unused')
            }).handleRemoteCreate(
              makeActorRecord(`settle-${kind}-${mode}`, 'Player', op, {
                deadlineUnixMs: BigInt(Date.now() + 60_000)
              }),
              Buffer.from('req'),
              async (_p, auth) => ({
                result: 'created',
                actor: {
                  actorId: `settle-${kind}-${mode}`,
                  objectGeneration: auth.objectGeneration,
                  meshName: MESH,
                  nodeRid: TARGET_RID
                },
                entrySpotId: ENTRY_SPOT_ID,
                entrySpotGeneration: TARGET_GEN
              }),
              new AbortController().signal,
              MESH
            )
          : new ZLinkUserSpotCreationCoordinator({
              store: wrapped,
              leaseTracker: {
                async isOwnerTokenLive() {
                  return true;
                }
              },
              targetHost: () => host,
              reservationTracker: new ZLinkUnconfirmedReservationTracker(),
              target: async () => undefined
            }).handleRemoteCreate(
              makeSpotRecord(`settle-${kind}-${mode}`, 'Room', op, {
                deadlineUnixMs: BigInt(Date.now() + 60_000)
              }),
              Buffer.from('req'),
              async () => ({ state: ZLinkSpotCreateState.Created }),
              async () => {},
              new AbortController().signal
            );
      await writeEntered.promise;
      if (mode === 'leaseEnd') {
        ownerRef.value = { ownerId: owner.ownerId, leaseGeneration: owner.leaseGeneration + 1n };
      } else {
        nodeGenRef.value = TARGET_GEN + 1n;
      }
      host.notifyEnded();
      await assert.rejects(() => started, isTargetOutcomeUnconfirmedError);
    }
  }
});

test('readback finishing after owner lease or lifecycle end returns leaseEnded instead of stored terminal', async () => {
  const { repo, owner } = await createRepoFixture();
  const authorityKey = encodeAuthorityKey('actor', 'actor-late-read');
  const reserved = await repo.reserve({
    key: { kind: 'actor', globalId: 'actor-late-read' },
    intent: { stableType: 'Player' },
    target: { meshName: MESH, nodeRid: TARGET_RID, nodeLifecycleGeneration: TARGET_GEN, owner },
    creatingPayload: encodeActorAuthorityIdentity({
      actorType: 'Player',
      actor: {
        actorId: 'actor-late-read',
        objectGeneration: 1n,
        meshName: MESH,
        nodeRid: TARGET_RID
      },
      meshName: MESH,
      ownerNodeGeneration: TARGET_GEN,
      owner,
      state: 'creating',
      spotId: ENTRY_SPOT_ID,
      spotGeneration: TARGET_GEN,
      spotKind: ZLinkSpotKind.Entry
    }),
    capacity: { actors: 1, spots: 0 },
    operation: {
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN,
      operationId: makeOp(50n)
    }
  });
  let live = true;
  const result = await settleTargetCreationWithKey({
    store: {
      async readAuthority() {
        return { kind: 'missing', storeNow: new Date() };
      },
      async readCreationTerminal() {
        live = false;
        return { kind: 'found', terminalEnvelope: Buffer.from('terminal') };
      }
    },
    authorityKey,
    initialAuthority: reserved.creating,
    reservationId: reserved.reservationId,
    operation: {
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN,
      operationId: makeOp(50n)
    },
    ownsLive: () => live,
    submit: async () => {
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'lost');
    },
    isApplied: () => false
  });
  assert.equal(result.kind, 'leaseEnded');
});

async function continueAfterLostReserveReply() {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  let calls = 0;
  const origReserve = repo.reserve.bind(repo);
  const wrapped = Object.assign(Object.create(repo), repo, {
    async reserve(req, sig, deadline) {
      calls++;
      if (calls === 1) {
        // Simulate write applied after indeterminate error returned.
        await origReserve(req, sig, deadline);
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'timeout');
      }
      return origReserve(req, sig, deadline);
    }
  });
  const op = {
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: SOURCE_GEN,
    operationId: makeOp(60n)
  };
  const reserved = await reserveTargetCreation({
    store: wrapped,
    tracker,
    request: {
      key: { kind: 'actor', globalId: 'actor-late-apply' },
      intent: { stableType: 'Player' },
      target: { meshName: MESH, nodeRid: TARGET_RID, nodeLifecycleGeneration: TARGET_GEN, owner },
      creatingPayload: encodeActorAuthorityIdentity({
        actorType: 'Player',
        actor: {
          actorId: 'actor-late-apply',
          objectGeneration: 1n,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        meshName: MESH,
        ownerNodeGeneration: TARGET_GEN,
        owner,
        state: 'creating',
        spotId: ENTRY_SPOT_ID,
        spotGeneration: TARGET_GEN,
        spotKind: ZLinkSpotKind.Entry
      }),
      capacity: { actors: 1, spots: 0 },
      operation: op
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000),
    expired: () => false,
    ownsLive: () => true
  });
  assert.equal(reserved.kind, 'reserved');
  assert.equal(tracker.size, 1);
  return { repo, owner, tracker, reserved };
}

test('earlier indeterminate Reserve write stays tracked for renewal cleanup after a retry conflict', async () => {
  const { repo, owner, tracker, reserved } = await continueAfterLostReserveReply();
  // Confirmed Ready ends tracking so subsequent renewal leaves authority intact.
  tracker.finishReservation(reserved.reservationId);
  assert.equal(tracker.size, 0);
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('actor', 'actor-late-apply'))).kind,
    'snapshot'
  );
});

test('renewal removes a continued reservation only after creation ends', async () => {
  const { repo, owner, tracker, reserved } = await continueAfterLostReserveReply();
  const key = encodeAuthorityKey('actor', 'actor-late-apply');
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal((await repo.readAuthority(key)).kind, 'snapshot');
  tracker.releaseUnconfirmedReservation(reserved.reservationId);
  let attempts = 0;
  const store = {
    readAuthority: repo.readAuthority.bind(repo),
    async abort(request) {
      assert.equal(request.reservationId, reserved.reservationId);
      if (++attempts === 1) return { kind: 'stale' };
      return repo.abort(request);
    }
  };
  await tracker.settleOnRenewal(store, () => owner);
  assert.equal(tracker.size, 1);
  await tracker.settleOnRenewal(store, () => owner);
  assert.equal(attempts, 2);
  assert.equal(tracker.size, 0);
  assert.notEqual((await repo.readAuthority(key)).kind, 'snapshot');
});

test('renewal forgets a continued reservation whose Ready response was lost', async () => {
  const { repo, owner, tracker, reserved } = await continueAfterLostReserveReply();
  const key = encodeAuthorityKey('actor', 'actor-late-apply');
  const snapshot = await repo.readAuthority(key);
  assert.equal(snapshot.kind, 'snapshot');
  const ready = {
    ...snapshot,
    allocation: { ...snapshot.allocation, state: 'active' },
    pendingCreation: undefined
  };
  tracker.releaseUnconfirmedReservation(reserved.reservationId);
  await tracker.settleOnRenewal(
    {
      readAuthority: async (requested) => {
        assert.equal(requested.value, key.value);
        return ready;
      },
      abort: async () => assert.fail('Ready must survive renewal')
    },
    () => owner
  );
  assert.equal(tracker.size, 0);
});

async function reserveInstanceReady(store, owner, options = {}) {
  const authority = new ZLinkInstanceActivationAuthority({
    store,
    meshName: MESH,
    owner: () => owner,
    ...options
  });
  const target = {
    targetNodeRid: TARGET_RID,
    targetNodeGeneration: TARGET_GEN,
    targetSpotId: 'inst-1',
    stableType: 'Lobby',
    descriptorVersion: '1'
  };
  const reserved = await authority.reserve(target, BigInt(Date.now() + 5_000));
  assert.equal(reserved.kind, 'reserved');
  const commit = () =>
    authority.commit(target, reserved.reservation, {
      kind: 'instance',
      stableType: 'Lobby',
      ref: { spotId: 'inst-1', generation: reserved.reservation.attempt },
      authorityOwnerGeneration: reserved.reservation.authorityOwnerGeneration
    });
  return { authority, target, commit };
}

test('Instance Spot Ready recovery', async () => {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  let writes = 0;
  let failRead = false;
  const store = Object.assign(Object.create(repo), repo, {
    async commit(...args) {
      if (++writes === 1) {
        failRead = true;
        throw new Error('commit unavailable');
      }
      return repo.commit(...args);
    },
    async readAuthority(...args) {
      if (failRead) {
        failRead = false;
        throw new Error('read unavailable');
      }
      return repo.readAuthority(...args);
    }
  });
  const { authority, target, commit } = await reserveInstanceReady(store, owner, { tracker });
  const result = await commit();
  assert.equal(result.kind, 'committed');
  assert.equal((await authority.read(target)).kind, 'ready');
  assert.equal(writes, 2);
  assert.equal(failRead, false);
  assert.equal(tracker.size, 0);
});

test('Instance Ready stops at generation exhaustion', async () => {
  const { repo, owner } = await createRepoFixture();
  let writes = 0;
  const store = Object.assign(Object.create(repo), repo, {
    async commit() {
      assert.equal(++writes, 1);
      return { kind: 'generationExhausted' };
    }
  });
  const { commit } = await reserveInstanceReady(store, owner);
  await assert.rejects(commit(), /generationExhausted/);
  assert.equal(writes, 1);
});

test('Instance Ready recovers a committed generation without repeating the write', async () => {
  const { repo, owner } = await createRepoFixture();
  let writes = 0;
  const store = Object.assign(Object.create(repo), repo, {
    async commit(...args) {
      writes++;
      await repo.commit(...args);
      throw new Error('lost reply');
    }
  });
  const { commit } = await reserveInstanceReady(store, owner);
  assert.equal((await commit()).kind, 'committed');
  assert.equal(writes, 1);
});

for (const end of ['missing', 'replacement']) {
  test(`Instance Ready fences a delayed write after ${end}`, async () => {
    const { repo, owner } = await createRepoFixture();
    let late;
    let writes = 0;
    const store = Object.assign(Object.create(repo), repo, {
      async commit(request) {
        writes++;
        late = () => repo.commit(request);
        const { key, reservationId, expectedStoreVersion, target } = request;
        await repo.abort({ key, reservationId, expectedStoreVersion, target });
        if (end === 'replacement') await reserveInstanceReady(repo, owner);
        throw new Error('reply lost');
      }
    });
    const { commit } = await reserveInstanceReady(store, owner);
    await assert.rejects(commit(), /Ready commit Store operation failed/);
    const key = encodeAuthorityKey('instance_spot', 'inst-1');
    const before = await repo.readAuthority(key);
    assert.equal(before.kind, end === 'missing' ? 'missing' : 'snapshot');
    const result = await late();
    assert.ok(!['committed', 'alreadyCommitted'].includes(result.kind));
    const after = await repo.readAuthority(key);
    assert.equal(after.kind, before.kind);
    assert.equal(after.pendingCreation?.reservationId, before.pendingCreation?.reservationId);
    assert.equal(writes, 1);
  });
}

for (const end of ['shutdown', 'lease']) {
  test(`Instance Ready stops on ${end} while reading back`, async () => {
    const { repo, owner } = await createRepoFixture();
    const shutdown = new AbortController();
    let writes = 0;
    let reads = 0;
    let lose;
    const store = Object.assign(Object.create(repo), repo, {
      async commit() {
        writes++;
        throw new Error('unavailable');
      },
      async readAuthority(...args) {
        if (!writes) return repo.readAuthority(...args);
        reads++;
        if (end === 'shutdown') shutdown.abort();
        else lose();
        throw new Error('unavailable');
      }
    });
    let held = true;
    const { commit } = await reserveInstanceReady(store, owner, {
      owner: () => (held ? owner : undefined),
      shutdownSignal: shutdown.signal,
      subscribeLeaseEnded: (callback) => {
        lose = () => {
          held = false;
          callback();
        };
        return () => {};
      }
    });
    await assert.rejects(commit());
    assert.equal(writes, 1);
    assert.equal(reads, 1);
  });
}

test('Instance Spot renewal waits for local discard after an unconfirmed Ready write', async () => {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const shutdown = new AbortController();
  const store = Object.assign(Object.create(repo), repo, {
    async reserve(...args) {
      await repo.reserve(...args);
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'lost Reserve reply');
    },
    async commit() {
      shutdown.abort();
      throw new Error('commit unavailable');
    },
    async abort() {
      return { kind: 'stale' };
    }
  });
  const authority = new ZLinkInstanceActivationAuthority({
    store,
    tracker,
    shutdownSignal: shutdown.signal,
    meshName: MESH,
    owner: () => owner
  });
  const target = {
    targetNodeRid: TARGET_RID,
    targetNodeGeneration: TARGET_GEN,
    targetSpotId: 'inst-1',
    stableType: 'Lobby',
    descriptorVersion: '1'
  };
  const reserved = await authority.reserve(target, BigInt(Date.now() + 5_000));
  assert.equal(reserved.kind, 'reserved');
  await assert.rejects(
    authority.commit(target, reserved.reservation, {
      kind: 'instance',
      stableType: 'Lobby',
      ref: { spotId: 'inst-1', generation: reserved.reservation.attempt },
      authorityOwnerGeneration: reserved.reservation.authorityOwnerGeneration
    })
  );
  const key = encodeAuthorityKey('instance_spot', 'inst-1');
  await authority.settleReservations();
  assert.equal((await repo.readAuthority(key)).kind, 'snapshot');
  await authority.abort(target, reserved.reservation);
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal((await repo.readAuthority(key)).kind, 'missing');
  assert.equal(tracker.size, 0);
});

test('Instance Spot renewal leaves confirmed Ready untouched and cleans up late reservations', async () => {
  const { repo, owner } = await createRepoFixture();
  const authority = new ZLinkInstanceActivationAuthority({
    store: repo,
    meshName: MESH,
    owner: () => owner
  });
  const target = {
    targetNodeRid: TARGET_RID,
    targetNodeGeneration: TARGET_GEN,
    targetSpotId: 'inst-1',
    stableType: 'Lobby',
    descriptorVersion: '1'
  };
  const reserved = await authority.reserve(target, BigInt(Date.now() + 5_000));
  assert.equal(reserved.kind, 'reserved');
  const committed = await authority.commit(target, reserved.reservation, {
    kind: 'instance',
    stableType: 'Lobby',
    ref: { spotId: 'inst-1', generation: reserved.reservation.attempt },
    authorityOwnerGeneration: reserved.reservation.authorityOwnerGeneration
  });
  assert.equal(committed.kind, 'committed');
  await authority.settleReservations();
  const auth = await repo.readAuthority(encodeAuthorityKey('instance_spot', 'inst-1'));
  assert.equal(auth.kind, 'snapshot');
  assert.equal(auth.allocation.state, 'active');
});

test('ServiceStatefulRuntime sends no reply on TargetOutcomeUnconfirmedError and routeNotConnected on generation mismatch', async () => {
  const replies = [];
  let receive;
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(handler) {
        receive = handler;
      },
      replyService(_ingress, parts) {
        replies.push(parts);
      }
    },
    TARGET_RID,
    TARGET_GEN
  );
  runtime.registerUserSpotOperationHandler({
    async create() {
      throw new TargetOutcomeUnconfirmedError();
    },
    async close() {
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: { kind: 'userSpotClose', closed: true }
      };
    },
    async createActor() {
      throw new TargetOutcomeUnconfirmedError();
    }
  });
  try {
    const mismatchHeader = encodeActorCreateHeader(
      makeActorRecord('a-mismatch', 'Player', makeOp(70n), {
        targetNodeGeneration: TARGET_GEN + 1n
      })
    );
    const mismatchParts = [mismatchHeader, Buffer.from('x')];
    assert.equal(
      await receive({
        wire: decodeRouteMeshIngress(mismatchParts, true).wire,
        parts: mismatchParts,
        requestSequence: 1n,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      }),
      'infrastructure'
    );
    assert.equal(replies.length, 1);
    const decoded = decodeStatefulReply(replies[0], 1n, 'actorCreate', TARGET_RID);
    assert.equal(
      internalFrameworkErrorKindFromWireReply(decoded.terminalResult, decoded.failureCode),
      ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );

    const silentHeader = encodeActorCreateHeader(
      makeActorRecord('a-silent', 'Player', makeOp(71n))
    );
    const silentParts = [silentHeader, Buffer.from('x')];
    assert.equal(
      await receive({
        wire: decodeRouteMeshIngress(silentParts, true).wire,
        parts: silentParts,
        requestSequence: 2n,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      }),
      'infrastructure'
    );
    await new Promise((r) => setImmediate(r));
    assert.equal(replies.length, 1);
  } finally {
    runtime.close();
  }
});

test('target deduplicates concurrent Actor create operations sharing source identity and operationId', async () => {
  const replies = [];
  let receive;
  let invocations = 0;
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(handler) {
        receive = handler;
      },
      replyService(_ingress, parts) {
        replies.push(parts);
      }
    },
    TARGET_RID,
    TARGET_GEN
  );
  const gate = deferred();
  runtime.registerUserSpotOperationHandler({
    async create() {
      assert.fail('unused');
    },
    async close() {
      assert.fail('unused');
    },
    async createActor(record) {
      invocations++;
      await gate.promise;
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: { actorId: record.actorId, generation: 9n, nodeRid: TARGET_RID }
        }
      };
    }
  });
  try {
    const op = makeOp(80n);
    const deadlineUnixMs = BigInt(Date.now() + 5_000);
    const h1 = encodeActorCreateHeader(
      makeActorRecord('a-dedup', 'Player', op, { correlation: 1n, deadlineUnixMs })
    );
    const h2 = encodeActorCreateHeader(
      makeActorRecord('a-dedup', 'Player', op, { correlation: 2n, deadlineUnixMs })
    );
    for (const [seq, head] of [
      [1n, h1],
      [2n, h2]
    ]) {
      const parts = [head, Buffer.from('req')];
      await receive({
        wire: decodeRouteMeshIngress(parts, true).wire,
        parts,
        requestSequence: seq,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      });
    }
    assert.equal(invocations, 1);
    gate.resolve();
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));
    assert.equal(replies.length, 2);
  } finally {
    runtime.close();
  }
});

test('stored terminal from another target is returned without invoking factory', async () => {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const op = makeOp(90n);
  const coord = new ZLinkActorPlacementCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  const first = await coord.handleRemoteCreate(
    makeActorRecord('actor-other-target', 'Player', op),
    Buffer.from('req'),
    async (_p, auth) => ({
      result: 'created',
      actor: {
        actorId: 'actor-other-target',
        objectGeneration: auth.objectGeneration,
        meshName: MESH,
        nodeRid: TARGET_RID
      },
      entrySpotId: ENTRY_SPOT_ID,
      entrySpotGeneration: TARGET_GEN
    }),
    new AbortController().signal,
    MESH
  );
  assert.equal(first.tail.createResult, 'created');
  // Delete the created object; stored terminal still answers the operation.
  const createdAuth = await repo.readAuthority(encodeAuthorityKey('actor', 'actor-other-target'));
  await repo.compareExchangeAuthority(
    encodeAuthorityKey('actor', 'actor-other-target'),
    createdAuth.storeVersion,
    { kind: 'delete' }
  );
  let callbackRan = false;
  const second = await coord.handleRemoteCreate(
    makeActorRecord('actor-other-target', 'Player', op),
    Buffer.from('req'),
    async () => {
      callbackRan = true;
      assert.fail('callback must not run when terminal exists');
    },
    new AbortController().signal,
    MESH
  );
  assert.equal(callbackRan, false);
  assert.equal(second.tail.createResult, 'created');
  assert.equal(second.tail.actor.generation, first.tail.actor.generation);
});

test('target conflict from existing authority returns actorLocationStale so source re-reads authority', async () => {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const coord = new ZLinkActorPlacementCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  await coord.handleRemoteCreate(
    makeActorRecord('actor-existing', 'Player', makeOp(91n)),
    Buffer.from('req'),
    async (_p, auth) => ({
      result: 'created',
      actor: {
        actorId: 'actor-existing',
        objectGeneration: auth.objectGeneration,
        meshName: MESH,
        nodeRid: TARGET_RID
      },
      entrySpotId: ENTRY_SPOT_ID,
      entrySpotGeneration: TARGET_GEN
    }),
    new AbortController().signal,
    MESH
  );
  await assert.rejects(
    () =>
      coord.handleRemoteCreate(
        makeActorRecord('actor-existing', 'Player', makeOp(92n)),
        Buffer.from('req'),
        async () => assert.fail('callback must not run'),
        new AbortController().signal,
        MESH
      ),
    (error) =>
      error instanceof ZLinkFrameworkException &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.ActorLocationStale
  );
});

test('isTargetOutcomeUnconfirmedError recognizes TargetOutcomeUnconfirmedError only', () => {
  assert.equal(isTargetOutcomeUnconfirmedError(new TargetOutcomeUnconfirmedError()), true);
  assert.equal(
    isTargetOutcomeUnconfirmedError(
      createInternalFrameworkException(ZLinkFrameworkInternalErrorKind.RouteNotConnected, 'no')
    ),
    false
  );
});

async function loseReserveBeforeApply() {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  let expired = false;
  let calls = 0;
  const origReserve = repo.reserve.bind(repo);
  const wrapped = Object.assign(Object.create(repo), repo, {
    async reserve(req, sig, deadline) {
      calls++;
      if (calls === 1) {
        // First read sees missing after deadline; late write still lands.
        req.onReserving?.();
        expired = true;
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'lost');
      }
      return origReserve(req, sig, deadline);
    }
  });
  const op1 = {
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: SOURCE_GEN,
    operationId: makeOp(101n)
  };
  let savedReq;
  const origReserveCapture = wrapped.reserve;
  wrapped.reserve = async (req, sig, deadline) => {
    savedReq = { ...req, onReserving: undefined };
    return origReserveCapture(req, sig, deadline);
  };
  await assert.rejects(
    () =>
      reserveTargetCreation({
        store: wrapped,
        tracker,
        request: {
          key: { kind: 'actor', globalId: 'actor-late-deadline' },
          intent: { stableType: 'Player' },
          target: {
            meshName: MESH,
            nodeRid: TARGET_RID,
            nodeLifecycleGeneration: TARGET_GEN,
            owner
          },
          creatingPayload: encodeActorAuthorityIdentity({
            actorType: 'Player',
            actor: {
              actorId: 'actor-late-deadline',
              objectGeneration: 1n,
              meshName: MESH,
              nodeRid: TARGET_RID
            },
            meshName: MESH,
            ownerNodeGeneration: TARGET_GEN,
            owner,
            state: 'creating',
            spotId: ENTRY_SPOT_ID,
            spotGeneration: TARGET_GEN,
            spotKind: ZLinkSpotKind.Entry
          }),
          capacity: { actors: 1, spots: 0 },
          operation: op1
        },
        deadlineUnixMs: BigInt(Date.now() + 5_000),
        expired: () => expired,
        ownsLive: () => true
      }),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  return { repo, owner, tracker, savedReq, origReserve };
}

test('late-applied Reserve after deadline and missing read is removed on renewal so next creation succeeds', async () => {
  const { repo, owner, tracker, savedReq, origReserve } = await loseReserveBeforeApply();
  // Simulate one Missing read followed by the late write arriving in the Store.
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('actor', 'actor-late-deadline'))).kind,
    'missing'
  );
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal(tracker.size, 1);
  const late = await origReserve({ ...savedReq, onReserving: undefined });
  assert.equal(late.kind, 'reserved');
  assert.equal(tracker.size, 1);
  // Renewal removes the late reservation and releases pending capacity.
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal(tracker.size, 0);
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('actor', 'actor-late-deadline'))).kind,
    'missing'
  );
  // Next creation for the same ID succeeds.
  const second = await reserveTargetCreation({
    store: repo,
    tracker,
    request: {
      ...savedReq,
      reservationId: undefined,
      operation: {
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN,
        operationId: makeOp(102n)
      }
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000),
    expired: () => false,
    ownsLive: () => true
  });
  assert.equal(second.kind, 'reserved');
});

test('renewal keeps an unanswered Reserve across another reservation, Missing and late apply', async () => {
  const { repo, owner, tracker, savedReq, origReserve } = await loseReserveBeforeApply();
  const key = encodeAuthorityKey(savedReq.key.kind, savedReq.key.globalId);
  const other = await origReserve({
    ...savedReq,
    reservationId: '00000000-0000-4000-8000-000000000103',
    operation: { ...savedReq.operation, operationId: makeOp(103n) }
  });
  assert.equal(other.kind, 'reserved');
  await tracker.settleOnRenewal(repo, () => owner);
  const current = await repo.readAuthority(key);
  assert.equal(current.pendingCreation.reservationId, other.reservationId);
  assert.equal(tracker.size, 1);

  const removed = await repo.abort({
    key: savedReq.key,
    reservationId: other.reservationId,
    expectedStoreVersion: current.storeVersion.value,
    target: savedReq.target
  });
  assert.notEqual(removed.kind, 'stale');
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal((await repo.readAuthority(key)).kind, 'missing');
  assert.equal(tracker.size, 1);

  const late = await origReserve(savedReq);
  assert.equal(late.kind, 'reserved');
  assert.equal(late.reservationId, savedReq.reservationId);
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal((await repo.readAuthority(key)).kind, 'missing');
  assert.equal(tracker.size, 0);
});

test('User Spot Rejected returns identical SpotRef generation across direct, replay, and Store readback', async () => {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const coord = new ZLinkUserSpotCreationCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    reservationTracker: tracker,
    targetHost: () => host,
    encodeRemoteReply: (reply) => Buffer.from(reply),
    decodeRemoteReply: (bytes) => Buffer.from(bytes).toString('utf8'),
    target: async () => undefined
  });
  const op = makeOp(110n);
  const rec = makeSpotRecord('spot-gen-eq', 'Room', op);
  const direct = await coord.handleRemoteCreate(
    rec,
    Buffer.from('req'),
    async () => ({ state: ZLinkSpotCreateState.Rejected, reply: Buffer.from('denied') }),
    async () => {},
    new AbortController().signal
  );
  assert.equal(direct.result.state, ZLinkSpotCreateState.Rejected);
  assert.ok(direct.spot.objectGeneration > 0n);

  const replayed = await coord.handleRemoteCreate(
    rec,
    Buffer.from('req'),
    async () => assert.fail('callback must not run on replay'),
    async () => {},
    new AbortController().signal
  );
  assert.equal(replayed.spot.objectGeneration, direct.spot.objectGeneration);
  assert.equal(replayed.result.reply, 'denied');

  const stored = await repo.readCreationTerminal({
    sourceNodeRid: SOURCE_RID,
    sourceNodeGeneration: SOURCE_GEN,
    operationId: op
  });
  assert.equal(stored.kind, 'found');
  const decoded = decodeCreationOperationTerminal(stored.terminalEnvelope);
  assert.equal(decoded.creation.createResult, 'rejected');
  assert.equal(decoded.creation.actor.actorId, 'spot-gen-eq');
  assert.equal(decoded.creation.actor.objectGeneration, direct.spot.objectGeneration);
});

test('stored terminal lookup returns original failure when ownerLeaseRenewTimeout expires or Store is unreachable', async () => {
  const { repo, owner } = await createRepoFixture();
  const neverStore = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal(_op, signal) {
      return new Promise((_resolve, reject) => {
        signal?.addEventListener('abort', () => reject(new Error('lookup aborted')), {
          once: true
        });
      });
    }
  });
  const originalFailure = new Error('transport reply lost');
  const coord = new ZLinkActorPlacementCoordinator({
    store: neverStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    ownerLeaseRenewTimeoutMs: 40,
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }),
    remoteCreate: async () => {
      throw originalFailure;
    }
  });
  const startedAt = performance.now();
  await assert.rejects(
    () => coord.create('a-lookup-timeout', 'Player', false, MESH, Buffer.from('req'), 5_000),
    (err) => err === originalFailure
  );
  assert.ok(performance.now() - startedAt < 2_000);

  const unreachableStore = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal() {
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'store unreachable');
    }
  });
  const coord2 = new ZLinkActorPlacementCoordinator({
    store: unreachableStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    ownerLeaseRenewTimeoutMs: 500,
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }),
    remoteCreate: async () => {
      throw originalFailure;
    }
  });
  await assert.rejects(
    () => coord2.create('a-lookup-unreachable', 'Player', false, MESH, Buffer.from('req'), 5_000),
    (err) => err === originalFailure
  );
});

test('stored terminal lookup skips read after caller deadline and finishes immediately with DeadlineExceeded during read', async () => {
  const { repo, owner } = await createRepoFixture();
  let readsAfterDeadline = 0;
  const delayedStore = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal(_op, signal) {
      readsAfterDeadline++;
      return new Promise((_resolve, reject) => {
        signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    }
  });
  const coord = new ZLinkActorPlacementCoordinator({
    store: delayedStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    ownerLeaseRenewTimeoutMs: 10_000,
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }),
    remoteCreate: async () => {
      await new Promise((r) => setTimeout(r, 80));
      throw new Error('reply lost after deadline');
    }
  });
  await assert.rejects(
    () => coord.create('a-deadline-before', 'Player', false, MESH, Buffer.from('req'), 40),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(readsAfterDeadline, 0);

  let readsDuring = 0;
  const pendingStore = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal(_op, signal) {
      readsDuring++;
      return new Promise((_resolve, reject) => {
        signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    }
  });
  const coordDuring = new ZLinkActorPlacementCoordinator({
    store: pendingStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    ownerLeaseRenewTimeoutMs: 10_000,
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }),
    remoteCreate: async () => {
      throw new Error('connection lost');
    }
  });
  const startedAt = performance.now();
  await assert.rejects(
    () => coordDuring.create('a-deadline-during', 'Player', false, MESH, Buffer.from('req'), 80),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  assert.equal(readsDuring, 1);
  assert.ok(performance.now() - startedAt < 2_000);
});

test('stored terminal lookup surfaces DataLost for unreadable terminal record', async () => {
  const { repo, owner } = await createRepoFixture();
  const corruptStore = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal() {
      return { kind: 'found', terminalEnvelope: Buffer.from([0xff, 0x01, 0x02]) };
    }
  });
  const coord = new ZLinkActorPlacementCoordinator({
    store: corruptStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    ownerLeaseRenewTimeoutMs: 500,
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner,
      isLocal: false,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }),
    remoteCreate: async () => {
      throw new Error('reply lost');
    }
  });
  await assert.rejects(
    () => coord.create('a-corrupt-terminal', 'Player', false, MESH, Buffer.from('req'), 5_000),
    (err) => err instanceof ZLinkFrameworkException && err.kind === ZLinkFrameworkErrorKind.DataLost
  );
});

test('stored terminal lookup skips read on caller cancellation and aborts immediately when cancelled', async () => {
  const { repo, owner } = await createRepoFixture();
  const cancelReason = new Error('caller cancelled');
  let reads = 0;
  const pendingStore = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal(_op, signal) {
      reads++;
      return new Promise((_resolve, reject) => {
        signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    }
  });
  const controller1 = new AbortController();
  const baseCancelOptions = {
    store: pendingStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    ownerLeaseRenewTimeoutMs: 10_000,
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      descriptorRevision: 1n,
      owner,
      isLocal: false
    }),
    remoteCreate: async () => {
      controller1.abort(cancelReason);
      throw new Error('reply lost');
    }
  };
  const coord = new ZLinkUserSpotCreationCoordinator(baseCancelOptions);
  await assert.rejects(
    () =>
      coord.getOrCreate(
        {
          meshName: MESH,
          spotId: 'spot-cancel-before',
          stableType: 'Room',
          requestPayload: Buffer.from('req'),
          timeoutMs: 5_000,
          signal: controller1.signal
        },
        async () => assert.fail('unused')
      ),
    (err) => err === cancelReason
  );
  assert.equal(reads, 0);

  const controller2 = new AbortController();
  const readStarted = deferred();
  const pendingStore2 = Object.assign(Object.create(repo), repo, {
    async readCreationTerminal(_op, signal) {
      reads++;
      readStarted.resolve();
      return new Promise((_resolve, reject) => {
        signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    }
  });
  const coord2 = new ZLinkUserSpotCreationCoordinator({
    ...baseCancelOptions,
    store: pendingStore2,
    remoteCreate: async () => {
      throw new Error('reply lost');
    }
  });
  const startedAt = performance.now();
  const pending = coord2.getOrCreate(
    {
      meshName: MESH,
      spotId: 'spot-cancel-during',
      stableType: 'Room',
      requestPayload: Buffer.from('req'),
      timeoutMs: 5_000,
      signal: controller2.signal
    },
    async () => assert.fail('unused')
  );
  await readStarted.promise;
  controller2.abort(cancelReason);
  await assert.rejects(
    () => pending,
    (err) => err === cancelReason
  );
  assert.equal(reads, 1);
  assert.ok(performance.now() - startedAt < 2_000);
});

test('User Spot missing reply encoder aborts publication, discards instance, and deletes reservation', async () => {
  const { repo, owner } = await createRepoFixture();
  const op = makeOp(201n);
  let aborted = 0;
  let published = 0;
  let discarded = 0;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    store: repo,
    targetHost: () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      owner: () => owner,
      state: () => 1,
      canHostSpot: () => true
    })
  });
  await assert.rejects(
    () =>
      coordinator.handleRemoteCreate(
        {
          kind: 'userSpotCreate',
          meshName: MESH,
          correlation: 1n,
          operation: op,
          sourceNodeRid: SOURCE_RID,
          sourceNodeGeneration: SOURCE_GEN,
          spotId: 'spot-no-encoder',
          stableType: 'Room',
          deadlineUnixMs: BigInt(Date.now() + 5_000),
          targetNodeRid: TARGET_RID,
          targetNodeGeneration: TARGET_GEN,
          payloadDescriptor: {
            packetName: 'ZLinkFrameworkCreationRequest',
            contentType: 'application/octet-stream'
          }
        },
        Buffer.from('req'),
        async () => ({
          state: ZLinkSpotCreateState.Created,
          reply: { ok: true },
          publication: {
            async publish() {
              published++;
            },
            async abort() {
              aborted++;
            }
          }
        }),
        async () => {
          discarded++;
        }
      ),
    (err) => err.name === 'ZLinkConfigurationException'
  );
  assert.equal(published, 0);
  assert.equal(aborted, 1);
  assert.equal(discarded, 1);
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('user_spot', 'spot-no-encoder'))).kind,
    'missing'
  );
  assert.equal(
    (
      await repo.readCreationTerminal({
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN,
        operationId: op
      })
    ).kind,
    'missing'
  );
});

test('terminalFound settlement reuses authority read from recoverSettlement without an extra read', async () => {
  const { repo, owner } = await createRepoFixture();
  const op = makeOp(202n);
  const origComplete = repo.completeCreation.bind(repo);
  const origReadAuthority = repo.readAuthority.bind(repo);
  let authorityReadsAfterSubmit = 0;
  let submitted = false;
  const wrapped = Object.assign(Object.create(repo), repo, {
    async readAuthority(key, signal) {
      if (submitted) authorityReadsAfterSubmit++;
      return origReadAuthority(key, signal);
    },
    async completeCreation(req, signal) {
      await origComplete(req, signal);
      submitted = true;
      // Return indeterminate error so recoverSettlement reads authority then terminal.
      throw new Error('response omitted');
    }
  });
  let published = 0;
  const coordinator = new ZLinkActorPlacementCoordinator({
    store: wrapped,
    targetHost: () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      entrySpotId: ENTRY_SPOT_ID,
      owner: () => owner,
      state: () => 1,
      canHostActor: () => true
    })
  });
  const result = await coordinator.handleRemoteCreate(
    {
      kind: 'actorCreate',
      actorId: 'actor-reuse-authority',
      stableType: 'Player',
      correlation: 1n,
      operation: op,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN,
      deadlineUnixMs: BigInt(Date.now() + 5_000),
      targetNodeRid: TARGET_RID,
      targetNodeGeneration: TARGET_GEN,
      payloadDescriptor: {
        packetName: 'ZLinkFrameworkCreationRequest',
        contentType: 'application/octet-stream'
      }
    },
    Buffer.from('req'),
    async (_payload, authority) => ({
      result: 'created',
      actor: {
        actorId: 'actor-reuse-authority',
        objectGeneration: authority.objectGeneration,
        meshName: MESH,
        nodeRid: TARGET_RID
      },
      entrySpotId: ENTRY_SPOT_ID,
      entrySpotGeneration: TARGET_GEN,
      onPublished() {
        published++;
      }
    }),
    new AbortController().signal,
    MESH
  );
  assert.equal(result.tail.createResult, 'created');
  assert.equal(published, 1);
  // Only the single read inside recoverSettlement's readAuthorityThenTerminal.
  assert.equal(authorityReadsAfterSubmit, 1);
});

test('reserveTargetCreation clears prior in-flight write when store retries onReserving internally', async () => {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const reservationId = 'res-internal-retry';
  const origReserve = repo.reserve.bind(repo);
  const store = Object.assign(Object.create(repo), repo, {
    async reserve(request, signal, deadlineUnixMs) {
      request.onReserving?.();
      await origReserve(request, signal, deadlineUnixMs);
      throw new Error('store response lost on second write');
    },
    async readAuthority() {
      throw new Error('store read lost');
    }
  });
  await assert.rejects(() =>
    reserveTargetCreation({
      store,
      tracker,
      request: {
        key: { kind: 'actor', globalId: 'actor-retry-cleanup' },
        intent: { stableType: 'Player' },
        target: {
          meshName: MESH,
          nodeRid: TARGET_RID,
          nodeLifecycleGeneration: TARGET_GEN,
          owner
        },
        creatingPayload: encodeActorAuthorityIdentity({
          actorType: 'Player',
          actor: {
            actorId: 'actor-retry-cleanup',
            objectGeneration: 1n,
            meshName: MESH,
            nodeRid: TARGET_RID
          },
          meshName: MESH,
          ownerNodeGeneration: TARGET_GEN,
          owner,
          state: 'creating',
          spotId: ENTRY_SPOT_ID,
          spotGeneration: TARGET_GEN,
          spotKind: ZLinkSpotKind.Entry
        }),
        capacity: { actors: 1, spots: 0 },
        reservationId,
        operation: {
          sourceNodeRid: SOURCE_RID,
          sourceNodeGeneration: SOURCE_GEN,
          operationId: makeOp(203n)
        }
      },
      deadlineUnixMs: BigInt(Date.now() + 5_000),
      expired: () => false,
      ownsLive: () => true
    })
  );
  assert.equal(tracker.size, 1);
  await tracker.settleOnRenewal(repo, () => owner);
  assert.equal(tracker.size, 0);
  assert.equal(
    (await repo.readAuthority(encodeAuthorityKey('actor', 'actor-retry-cleanup'))).kind,
    'missing'
  );
});

test('reserveTargetCreation throws TargetOutcomeUnconfirmedError when abort is unconfirmed after ownership loss', async () => {
  const { repo, owner } = await createRepoFixture();
  const tracker = new ZLinkUnconfirmedReservationTracker();
  let live = true;
  const origReserve = repo.reserve.bind(repo);
  const store = Object.assign(Object.create(repo), repo, {
    async reserve(request, signal, deadlineUnixMs) {
      const res = await origReserve(request, signal, deadlineUnixMs);
      live = false;
      return res;
    },
    async abort() {
      throw new Error('abort transport failed');
    }
  });
  await assert.rejects(
    () =>
      reserveTargetCreation({
        store,
        tracker,
        request: {
          key: { kind: 'actor', globalId: 'actor-abort-unconfirmed' },
          intent: { stableType: 'Player' },
          target: {
            meshName: MESH,
            nodeRid: TARGET_RID,
            nodeLifecycleGeneration: TARGET_GEN,
            owner
          },
          creatingPayload: encodeActorAuthorityIdentity({
            actorType: 'Player',
            actor: {
              actorId: 'actor-abort-unconfirmed',
              objectGeneration: 1n,
              meshName: MESH,
              nodeRid: TARGET_RID
            },
            meshName: MESH,
            ownerNodeGeneration: TARGET_GEN,
            owner,
            state: 'creating',
            spotId: ENTRY_SPOT_ID,
            spotGeneration: TARGET_GEN,
            spotKind: ZLinkSpotKind.Entry
          }),
          capacity: { actors: 1, spots: 0 },
          reservationId: 'res-abort-unconfirmed',
          operation: {
            sourceNodeRid: SOURCE_RID,
            sourceNodeGeneration: SOURCE_GEN,
            operationId: makeOp(204n)
          }
        },
        deadlineUnixMs: BigInt(Date.now() + 5_000),
        expired: () => false,
        ownsLive: () => live
      }),
    (err) => isTargetOutcomeUnconfirmedError(err)
  );
});

test('ServiceStatefulRuntime re-executes resent Actor and User Spot creation after prior attempt settled', async () => {
  const replies = [];
  let receive;
  let actorInvocations = 0;
  let spotInvocations = 0;
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(h) {
        receive = h;
      },
      replyService(_i, parts) {
        replies.push(parts);
      }
    },
    TARGET_RID,
    TARGET_GEN
  );
  runtime.registerUserSpotOperationHandler({
    async create(record) {
      spotInvocations++;
      if (spotInvocations === 1) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          'retryable spot conflict',
          true
        );
      }
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: {
          kind: 'userSpotCreate',
          createResult: 'created',
          spotId: record.spotId,
          objectGeneration: 5n
        }
      };
    },
    async close() {
      assert.fail('unused');
    },
    async createActor(record) {
      actorInvocations++;
      if (actorInvocations === 1) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorLocationStale,
          'stale',
          true
        );
      }
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: { actorId: record.actorId, generation: 9n, nodeRid: TARGET_RID }
        }
      };
    }
  });
  try {
    const deadlineUnixMs = BigInt(Date.now() + 5_000);
    for (const seq of [1n, 2n]) {
      const head = encodeActorCreateHeader(
        makeActorRecord('a-resend', 'Player', makeOp(800n), { correlation: seq, deadlineUnixMs })
      );
      const parts = [head, Buffer.from('req')];
      await receive({
        wire: decodeRouteMeshIngress(parts, true).wire,
        parts,
        requestSequence: seq,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      });
      await new Promise((r) => setTimeout(r, 20));
    }
    const secondActor = decodeStatefulReply(replies[1], 2n, 'actorCreate', TARGET_RID);
    assert.equal(actorInvocations, 2);
    assert.equal(secondActor.terminalResult, RequestResult.Ok);

    for (const seq of [3n, 4n]) {
      const head = encodeUserSpotCreateHeader(
        makeSpotRecord('s-resend', 'Room', makeOp(801n), { correlation: seq, deadlineUnixMs })
      );
      const parts = [head, Buffer.from('req')];
      await receive({
        wire: decodeRouteMeshIngress(parts, true).wire,
        parts,
        requestSequence: seq,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      });
      await new Promise((r) => setTimeout(r, 20));
    }
    const secondSpot = decodeStatefulReply(replies[3], 4n, 'userSpotCreate', TARGET_RID);
    assert.equal(spotInvocations, 2);
    assert.equal(secondSpot.terminalResult, RequestResult.Ok);
  } finally {
    runtime.close();
  }
});

test('second concurrent Actor caller creates Actor after first caller is rejected', async () => {
  const { repo, owner } = await createRepoFixture();
  const host = makeTargetHost(
    { value: owner },
    { value: ZLinkFrameworkRuntimeState.Serving },
    { value: TARGET_GEN }
  );
  const gate = deferred();
  const firstReserved = deferred();
  let callbacks = 0;
  let receive;
  const waiting = new Map();
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(h) {
        receive = h;
      },
      replyService(ingress, parts) {
        waiting.get(ingress.requestSequence)(parts);
      }
    },
    TARGET_RID,
    TARGET_GEN
  );
  let seq = 0n;
  let sends = 0;
  let coord;
  const materialize = async (_p, auth) => {
    callbacks++;
    if (callbacks === 1) {
      firstReserved.resolve();
      await gate.promise;
      return { result: 'rejected' };
    }
    return {
      result: 'created',
      actor: {
        actorId: 'a-two',
        objectGeneration: auth.objectGeneration,
        meshName: MESH,
        nodeRid: TARGET_RID
      },
      entrySpotId: ENTRY_SPOT_ID,
      entrySpotGeneration: TARGET_GEN
    };
  };
  runtime.registerUserSpotOperationHandler({
    async create() {
      assert.fail('unused');
    },
    async close() {
      assert.fail('unused');
    },
    createActor: (record, payload, signal) =>
      coord.handleRemoteCreate(record, payload.payload, materialize, signal, MESH)
  });
  coord = new ZLinkActorPlacementCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      owner,
      entrySpotId: ENTRY_SPOT_ID,
      sourceNodeRid: SOURCE_RID,
      sourceNodeGeneration: SOURCE_GEN
    }),
    remoteCreate: async (_mesh, _rid, request, payload) => {
      const mine = ++seq;
      sends++;
      if (sends === 2) await firstReserved.promise;
      const head = encodeActorCreateHeader({ kind: 'actorCreate', correlation: mine, ...request });
      const parts = [head, payload.payload];
      const reply = new Promise((resolve) => waiting.set(mine, resolve));
      await receive({
        wire: decodeRouteMeshIngress(parts, true).wire,
        parts,
        requestSequence: mine,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      });
      return decodeStatefulReply(await reply, mine, 'actorCreate', TARGET_RID);
    }
  });
  try {
    const call = () => coord.create('a-two', 'Player', false, MESH, Buffer.from('req'), 3_000);
    const first = call();
    const second = call();
    setTimeout(() => gate.resolve(), 100);
    const results = await Promise.all([first, second]);
    assert.deepEqual(
      results.map((r) => r.status),
      ['rejected', 'created']
    );
  } finally {
    runtime.close();
  }
});

test('second concurrent User Spot caller creates Spot after first caller is rejected', async () => {
  const { repo, owner } = await createRepoFixture();
  const host = makeTargetHost(
    { value: owner },
    { value: ZLinkFrameworkRuntimeState.Serving },
    { value: TARGET_GEN }
  );
  const gate = deferred();
  const firstReserved = deferred();
  let callbacks = 0;
  let receive;
  const waiting = new Map();
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress(h) {
        receive = h;
      },
      replyService(ingress, parts) {
        waiting.get(ingress.requestSequence)(parts);
      }
    },
    TARGET_RID,
    TARGET_GEN
  );
  let seq = 0n;
  let sends = 0;
  let coord;
  runtime.registerUserSpotOperationHandler({
    create: async (record, payload, signal) => {
      const res = await coord.handleRemoteCreate(
        { ...record, meshName: MESH },
        payload.payload,
        async () => {
          callbacks++;
          if (callbacks === 1) {
            firstReserved.resolve();
            await gate.promise;
            return { state: ZLinkSpotCreateState.Rejected };
          }
          return { state: ZLinkSpotCreateState.Created };
        },
        async () => undefined,
        signal
      );
      return {
        terminalResult: RequestResult.Ok,
        failureCode: ServiceWireFrameworkErrorCode.none,
        tail: {
          kind: 'userSpotCreate',
          createResult:
            res.result.state === ZLinkSpotCreateState.Created
              ? 'created'
              : res.result.state === ZLinkSpotCreateState.Existing
                ? 'existing'
                : 'rejected',
          spotId: String(res.spot.spotId),
          objectGeneration: res.spot.objectGeneration
        }
      };
    },
    async close() {
      assert.fail('unused');
    }
  });
  coord = new ZLinkUserSpotCreationCoordinator({
    store: repo,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      owner,
      isLocal: false
    }),
    remoteCreate: async (_mesh, _rid, request, payload) => {
      const mine = ++seq;
      sends++;
      if (sends === 2) await firstReserved.promise;
      const head = encodeUserSpotCreateHeader({
        kind: 'userSpotCreate',
        correlation: mine,
        ...request
      });
      const parts = [head, payload.payload];
      const reply = new Promise((resolve) => waiting.set(mine, resolve));
      await receive({
        wire: decodeRouteMeshIngress(parts, true).wire,
        parts,
        requestSequence: mine,
        sourceRoutingId: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN
      });
      return decodeStatefulReply(await reply, mine, 'userSpotCreate', TARGET_RID);
    }
  });
  try {
    const call = () =>
      coord.getOrCreate(
        {
          spotId: 's-two',
          stableType: 'Room',
          requestPayload: Buffer.from('req'),
          timeoutMs: 3_000
        },
        async () => assert.fail('remote path'),
        async () => undefined
      );
    const first = call();
    const second = call();
    setTimeout(() => gate.resolve(), 100);
    const results = await Promise.all([first, second]);
    assert.deepEqual(
      results.map((r) => r.result.state),
      [ZLinkSpotCreateState.Rejected, ZLinkSpotCreateState.Created]
    );
  } finally {
    runtime.close();
  }
});

test('local User Spot creation respects caller deadline and handles unconfirmed target outcome via stored terminal', async () => {
  const { repo, owner } = await createRepoFixture();
  const host = makeTargetHost(
    { value: owner },
    { value: ZLinkFrameworkRuntimeState.Serving },
    { value: TARGET_GEN }
  );
  const never = deferred();
  const hungStore = new Proxy(repo, {
    get(target, name) {
      if (name === 'completeCreation') return () => never.promise;
      const v = target[name];
      return typeof v === 'function' ? v.bind(target) : v;
    }
  });
  const hungCoord = new ZLinkUserSpotCreationCoordinator({
    store: hungStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host,
    sourceNode: () => ({ nodeRid: TARGET_RID, nodeGeneration: TARGET_GEN }),
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      owner,
      isLocal: true
    })
  });
  const outcome = await Promise.race([
    hungCoord
      .getOrCreate(
        {
          spotId: 'room-local-deadline',
          stableType: 'Room',
          requestPayload: Buffer.from('r'),
          timeoutMs: 250
        },
        async () => ({ state: ZLinkSpotCreateState.Created }),
        async () => undefined
      )
      .then(
        () => 'UNEXPECTED_OK',
        (err) => err
      ),
    new Promise((r) => setTimeout(() => r('STILL_WAITING'), 3_000))
  ]);
  assert.notEqual(outcome, 'STILL_WAITING');
  assert.ok(outcome instanceof ZLinkFrameworkException);
  assert.equal(outcome.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
  host.notifyEnded();

  // Case 2: unconfirmed local outcome reads stored terminal once and maps missing terminal to plain Unavailable (never TargetOutcomeUnconfirmedError).
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const host2 = makeTargetHost(ownerRef, stateRef, { value: TARGET_GEN });
  let terminalReadsCase2 = 0;
  const origReadTerminal = repo.readCreationTerminal.bind(repo);
  const unconfirmedStore = new Proxy(repo, {
    get(target, name) {
      if (name === 'completeCreation') {
        return async () => {
          ownerRef.value = undefined;
          host2.notifyEnded();
          throw new Error('store write unconfirmed');
        };
      }
      if (name === 'readCreationTerminal') {
        return async (op, sig) => {
          terminalReadsCase2++;
          return origReadTerminal(op, sig);
        };
      }
      const v = target[name];
      return typeof v === 'function' ? v.bind(target) : v;
    }
  });
  const unconfirmedCoord = new ZLinkUserSpotCreationCoordinator({
    store: unconfirmedStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host2,
    sourceNode: () => ({ nodeRid: TARGET_RID, nodeGeneration: TARGET_GEN }),
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      owner,
      isLocal: true
    })
  });
  await assert.rejects(
    () =>
      unconfirmedCoord.getOrCreate(
        {
          spotId: 'room-local-unconfirmed',
          stableType: 'Room',
          requestPayload: Buffer.from('r'),
          timeoutMs: 2_000
        },
        async () => ({ state: ZLinkSpotCreateState.Created }),
        async () => undefined
      ),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.Unavailable &&
      !isTargetOutcomeUnconfirmedError(err)
  );
  assert.equal(terminalReadsCase2, 1);

  // Case 3: unconfirmed local outcome replays committed stored terminal via readCreationTerminal.
  const ownerRef3 = { value: owner };
  const host3 = makeTargetHost(
    ownerRef3,
    { value: ZLinkFrameworkRuntimeState.Serving },
    { value: TARGET_GEN }
  );
  let terminalReadsCase3 = 0;
  const origComplete = repo.completeCreation.bind(repo);
  const committedThenLostStore = new Proxy(repo, {
    get(target, name) {
      if (name === 'completeCreation') {
        return async (req, sig) => {
          await origComplete(req, sig);
          ownerRef3.value = undefined;
          host3.notifyEnded();
          throw new Error('store reply lost after commit');
        };
      }
      if (name === 'readCreationTerminal') {
        return async (op, sig) => {
          terminalReadsCase3++;
          return origReadTerminal(op, sig);
        };
      }
      const v = target[name];
      return typeof v === 'function' ? v.bind(target) : v;
    }
  });
  const replayedCoord = new ZLinkUserSpotCreationCoordinator({
    store: committedThenLostStore,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    targetHost: () => host3,
    sourceNode: () => ({ nodeRid: TARGET_RID, nodeGeneration: TARGET_GEN }),
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => ({
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      owner,
      isLocal: true
    })
  });
  const replayed = await replayedCoord.getOrCreate(
    {
      spotId: 'room-local-unconfirmed-committed',
      stableType: 'Room',
      requestPayload: Buffer.from('r'),
      timeoutMs: 2_000
    },
    async () => ({ state: ZLinkSpotCreateState.Created }),
    async () => undefined
  );
  assert.equal(replayed.result.state, ZLinkSpotCreateState.Created);
  assert.equal(terminalReadsCase3, 1);
});

test('reserveTargetCreation backs off retries so event loop timers run when Store fails immediately', async () => {
  const { repo, owner } = await createRepoFixture();
  let attempts = 0;
  const store = new Proxy(repo, {
    get(target, name) {
      if (name === 'reserve') {
        return async (request) => {
          attempts++;
          request.onReserving?.();
          throw new Error('write reply lost');
        };
      }
      const v = target[name];
      return typeof v === 'function' ? v.bind(target) : v;
    }
  });
  const deadline = Date.now() + 500;
  let ticks = 0;
  const timer = setInterval(() => ticks++, 10);
  const error = await reserveTargetCreation({
    store,
    tracker: new ZLinkUnconfirmedReservationTracker(),
    request: {
      key: { kind: 'actor', globalId: 'a-loop-backoff' },
      intent: { stableType: 'Player' },
      target: {
        meshName: MESH,
        nodeRid: TARGET_RID,
        nodeLifecycleGeneration: TARGET_GEN,
        owner
      },
      creatingPayload: encodeActorAuthorityIdentity({
        actorType: 'Player',
        actor: {
          actorId: 'a-loop-backoff',
          objectGeneration: 1n,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        meshName: MESH,
        ownerNodeGeneration: TARGET_GEN,
        owner,
        state: 'creating',
        spotId: ENTRY_SPOT_ID,
        spotGeneration: TARGET_GEN,
        spotKind: ZLinkSpotKind.Entry
      }),
      capacity: { actors: 1, spots: 0 },
      operation: {
        sourceNodeRid: SOURCE_RID,
        sourceNodeGeneration: SOURCE_GEN,
        operationId: makeOp(950n)
      }
    },
    deadlineUnixMs: BigInt(deadline),
    expired: () => Date.now() >= deadline,
    ownsLive: () => true
  }).then(
    () => undefined,
    (e) => e
  );
  clearInterval(timer);
  assert.ok(error instanceof ZLinkFrameworkException);
  assert.equal(error.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
  assert.ok(ticks >= 15, `expected timers to run during backoff, got ${ticks}`);
  assert.ok(
    attempts <= 10,
    `expected exponential backoff attempts <= 10 in 500ms, got ${attempts}`
  );
});

test('target admission check runs before reserve for Actor and User Spot creation', async () => {
  const { repo, owner } = await createRepoFixture();
  const ownerRef = { value: owner };
  const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
  const nodeGenRef = { value: TARGET_GEN };
  const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
  let reserveCalls = 0;
  const origReserve = repo.reserve.bind(repo);
  const store = Object.assign(Object.create(repo), repo, {
    async reserve(request, signal) {
      reserveCalls++;
      return origReserve(request, signal);
    }
  });

  // Closed for relocation: both reject with Unavailable/RouteNotConnected before reserve.
  const closedGate = new ZLinkRuntimeAdmissionGate();
  closedGate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  const closedActor = new ZLinkActorPlacementCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    admission: closedGate,
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined,
    remoteCreate: async () => assert.fail('unused')
  });
  const closedSpot = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    admission: closedGate,
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined
  });

  await assert.rejects(
    () =>
      closedActor.handleRemoteCreate(
        makeActorRecord('actor-closed', 'Player', makeOp(960n)),
        Buffer.from('req'),
        async () => assert.fail('materialize should not run'),
        new AbortController().signal,
        MESH
      ),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.Unavailable &&
      internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.RouteNotConnected
  );
  await assert.rejects(
    () =>
      closedSpot.handleRemoteCreate(
        makeSpotRecord('spot-closed', 'Room', makeOp(961n)),
        Buffer.from('req'),
        async () => assert.fail('materialize should not run'),
        async () => {},
        new AbortController().signal
      ),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.Unavailable &&
      internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.RouteNotConnected
  );
  assert.equal(reserveCalls, 0);

  // Closed for shutdown: both keep ShuttingDown/RuntimeShutdown before reserve.
  const shutdownGate = new ZLinkRuntimeAdmissionGate();
  shutdownGate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.RuntimeShutdown);
  const shutdownActor = new ZLinkActorPlacementCoordinator({
    ...closedActor.options,
    admission: shutdownGate
  });
  const shutdownSpot = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    admission: shutdownGate,
    targetHost: () => host,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined
  });
  await assert.rejects(
    () =>
      shutdownActor.handleRemoteCreate(
        makeActorRecord('actor-shutdown', 'Player', makeOp(962n)),
        Buffer.from('req'),
        async () => assert.fail('materialize should not run'),
        new AbortController().signal,
        MESH
      ),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.ShuttingDown &&
      internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.RuntimeShutdown
  );
  await assert.rejects(
    () =>
      shutdownSpot.handleRemoteCreate(
        makeSpotRecord('spot-shutdown', 'Room', makeOp(963n)),
        Buffer.from('req'),
        async () => assert.fail('materialize should not run'),
        async () => {},
        new AbortController().signal
      ),
    (err) =>
      err instanceof ZLinkFrameworkException &&
      err.kind === ZLinkFrameworkErrorKind.ShuttingDown &&
      internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.RuntimeShutdown
  );
  assert.equal(reserveCalls, 0);
});

test('accepted remote Actor and User Spot creations hold membership drain until settled', async () => {
  for (const kind of ['actor', 'spot']) {
    const { repo, owner } = await createRepoFixture();
    const ownerRef = { value: owner };
    const stateRef = { value: ZLinkFrameworkRuntimeState.Serving };
    const nodeGenRef = { value: TARGET_GEN };
    const host = makeTargetHost(ownerRef, stateRef, nodeGenRef);
    const gate = new ZLinkRuntimeAdmissionGate();
    let reserveCalls = 0;
    const origReserve = repo.reserve.bind(repo);
    const store = Object.assign(Object.create(repo), repo, {
      async reserve(request, signal) {
        reserveCalls++;
        return origReserve(request, signal);
      }
    });

    let resolveEntered;
    const entered = new Promise((resolve) => {
      resolveEntered = resolve;
    });
    let releaseCallback;
    const callbackGate = new Promise((resolve) => {
      releaseCallback = resolve;
    });

    let first;
    let secondCall;
    if (kind === 'actor') {
      const coord = new ZLinkActorPlacementCoordinator({
        store,
        leaseTracker: {
          async isOwnerTokenLive() {
            return true;
          }
        },
        admission: gate,
        targetHost: () => host,
        reservationTracker: new ZLinkUnconfirmedReservationTracker(),
        target: async () => undefined,
        remoteCreate: async () => assert.fail('unused')
      });
      first = coord.handleRemoteCreate(
        makeActorRecord('actor-inflight', 'Player', makeOp(970n)),
        Buffer.from('req'),
        async (_payload, authority) => {
          resolveEntered();
          await callbackGate;
          return {
            result: 'created',
            actor: {
              actorId: 'actor-inflight',
              objectGeneration: authority.objectGeneration,
              meshName: MESH,
              nodeRid: TARGET_RID
            },
            entrySpotId: ENTRY_SPOT_ID,
            entrySpotGeneration: TARGET_GEN
          };
        },
        new AbortController().signal,
        MESH
      );
      secondCall = () =>
        coord.handleRemoteCreate(
          makeActorRecord('actor-after-close', 'Player', makeOp(971n)),
          Buffer.from('req'),
          async () => assert.fail('materialize should not run'),
          new AbortController().signal,
          MESH
        );
    } else {
      const coord = new ZLinkUserSpotCreationCoordinator({
        store,
        leaseTracker: {
          async isOwnerTokenLive() {
            return true;
          }
        },
        admission: gate,
        targetHost: () => host,
        reservationTracker: new ZLinkUnconfirmedReservationTracker(),
        target: async () => undefined
      });
      first = coord.handleRemoteCreate(
        makeSpotRecord('spot-inflight', 'Room', makeOp(972n)),
        Buffer.from('req'),
        async () => {
          resolveEntered();
          await callbackGate;
          return { state: ZLinkSpotCreateState.Created };
        },
        async () => {},
        new AbortController().signal
      );
      secondCall = () =>
        coord.handleRemoteCreate(
          makeSpotRecord('spot-after-close', 'Room', makeOp(973n)),
          Buffer.from('req'),
          async () => assert.fail('materialize should not run'),
          async () => {},
          new AbortController().signal
        );
    }

    await entered;
    gate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
    let drained = false;
    const drain = gate.awaitMembershipDrain().then(() => {
      drained = true;
    });

    await assert.rejects(
      secondCall,
      (err) =>
        err instanceof ZLinkFrameworkException &&
        err.kind === ZLinkFrameworkErrorKind.Unavailable &&
        internalFrameworkErrorKind(err) === ZLinkFrameworkInternalErrorKind.RouteNotConnected
    );
    assert.equal(reserveCalls, 1, kind);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(drained, false, kind);

    releaseCallback();
    await first;
    await drain;
    assert.equal(drained, true, kind);
  }
});

test('User Spot creation falls back to another candidate without reserving when target admission rejects with RouteNotConnected', async () => {
  const { repo, owner: ownerA } = await createRepoFixture();
  const claimB = await repo.claimOwnerLease('owner-b', 60_000);
  assert.equal(claimB.kind, 'claimed');
  const ownerB = claimB.token;
  const targetBRid = 'node-b';
  const targetBGen = 9n;
  await repo.updateMeshNode(
    {
      meshName: MESH,
      rid: targetBRid,
      lifecycleGeneration: targetBGen,
      descriptorRevision: 1n,
      endpoint: 'inproc://node-b',
      entrySpotId: 'entry-b',
      channelWeights: {},
      applicationVersion: 1n,
      objectCapabilities: [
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
        actors: { active: 0, reserved: 0, limit: 10 },
        spots: { active: 0, reserved: 0, limit: 10 },
        spotTypes: [
          {
            objectKind: 'user_spot',
            stableType: 'Room',
            active: 0,
            reserved: 0,
            limit: 10
          }
        ]
      },
      activationConcurrency: { active: 0, limit: 10 },
      state: ZLinkFrameworkRuntimeState.Serving,
      securityIdentity: 'default',
      ownerId: ownerB.ownerId,
      leaseGeneration: ownerB.leaseGeneration,
      updatedAt: new Date()
    },
    ZLinkLocationWriteIntent.NewClaim
  );

  const reservedByTarget = [];
  const origReserve = repo.reserve.bind(repo);
  const store = Object.assign(Object.create(repo), repo, {
    async reserve(request, signal) {
      reservedByTarget.push(String(request.target.nodeRid));
      return origReserve(request, signal);
    }
  });

  const closedGate = new ZLinkRuntimeAdmissionGate();
  closedGate.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
  const openGate = new ZLinkRuntimeAdmissionGate();

  const hostA = makeTargetHost(
    { value: ownerA },
    { value: ZLinkFrameworkRuntimeState.Serving },
    { value: TARGET_GEN }
  );
  const hostB = {
    ...makeTargetHost(
      { value: ownerB },
      { value: ZLinkFrameworkRuntimeState.Serving },
      { value: targetBGen }
    ),
    nodeRid: targetBRid,
    nodeGeneration: targetBGen,
    entrySpotId: 'entry-b'
  };

  const targetACoord = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    admission: closedGate,
    targetHost: () => hostA,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined
  });
  const targetBCoord = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    admission: openGate,
    targetHost: () => hostB,
    reservationTracker: new ZLinkUnconfirmedReservationTracker(),
    target: async () => undefined
  });

  const candidates = [
    {
      meshName: MESH,
      nodeRid: TARGET_RID,
      nodeGeneration: TARGET_GEN,
      descriptorRevision: 1n,
      owner: ownerA,
      isLocal: false
    },
    {
      meshName: MESH,
      nodeRid: targetBRid,
      nodeGeneration: targetBGen,
      descriptorRevision: 1n,
      owner: ownerB,
      isLocal: false
    }
  ];
  const selectedTargets = [];
  let targetAMaterialized = 0;
  let targetBMaterialized = 0;

  const sourceCoord = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: {
      async isOwnerTokenLive() {
        return true;
      }
    },
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async (_req, _signal, excluded) => {
      const next = candidates.find(
        (candidate) =>
          !excluded?.contains({
            rid: candidate.nodeRid,
            lifecycleGeneration: candidate.nodeGeneration,
            descriptorRevision: candidate.descriptorRevision,
            ownerId: candidate.owner.ownerId,
            leaseGeneration: candidate.owner.leaseGeneration
          })
      );
      if (next !== undefined) selectedTargets.push(String(next.nodeRid));
      return next;
    },
    remoteCreate: async (meshName, targetRid, req, payload) => {
      const record = { kind: 'userSpotCreate', meshName, correlation: 1n, ...req };
      try {
        const coordinated =
          targetRid === TARGET_RID
            ? await targetACoord.handleRemoteCreate(
                record,
                payload.payload,
                async () => {
                  targetAMaterialized++;
                  return { state: ZLinkSpotCreateState.Created };
                },
                async () => {},
                new AbortController().signal
              )
            : await targetBCoord.handleRemoteCreate(
                record,
                payload.payload,
                async () => {
                  targetBMaterialized++;
                  return { state: ZLinkSpotCreateState.Created };
                },
                async () => {},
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
                : coordinated.result.state === ZLinkSpotCreateState.Existing
                  ? 'existing'
                  : 'rejected',
            spotId: String(coordinated.spot.spotId),
            objectGeneration: coordinated.spot.objectGeneration
          }
        };
      } catch (error) {
        if (error instanceof ZLinkFrameworkException) {
          return internalFrameworkWireReply(internalFrameworkErrorKind(error));
        }
        throw error;
      }
    }
  });

  const created = await sourceCoord.getOrCreate(
    {
      meshName: MESH,
      spotId: 'spot-fallback-ok',
      stableType: 'Room',
      requestPayload: Buffer.from('req'),
      timeoutMs: 5_000
    },
    async () => assert.fail('source must not materialize locally')
  );

  assert.deepEqual(selectedTargets, [TARGET_RID, targetBRid]);
  assert.deepEqual(reservedByTarget, [targetBRid]);
  assert.equal(targetAMaterialized, 0);
  assert.equal(targetBMaterialized, 1);
  assert.equal(created.result.state, ZLinkSpotCreateState.Created);
  assert.equal(String(created.spot.nodeRid), targetBRid);
});

test('actor target creation cancelled while materialize is held aborts immediately and discards once when released', async () => {
  const { repo: store, owner } = await createRepoFixture();
  const events = [];
  let resolveDiscardSeen;
  const discardSeen = new Promise((resolve) => {
    resolveDiscardSeen = resolve;
  });
  const origAbort = store.abort.bind(store);
  store.abort = async (req) => {
    events.push('store.abort');
    return origAbort(req);
  };
  const coord = new ZLinkActorPlacementCoordinator({
    store,
    leaseTracker: { async isOwnerTokenLive() { return true; } },
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('unused');
    },
    targetHost: () =>
      makeTargetHost(
        { value: owner },
        { value: ZLinkFrameworkRuntimeState.Serving },
        { value: TARGET_GEN }
      )
  });

  let releaseMaterialize;
  let markMaterializeStarted;
  const materializeStarted = new Promise((resolve) => {
    markMaterializeStarted = resolve;
  });
  const controller = new AbortController();
  const record = makeActorRecord('actor-cancel-held', 'Player', makeOp(81n, 1n), {
    meshName: MESH
  });
  const pending = coord.handleRemoteCreate(
    record,
    Buffer.from('req'),
    async () => {
      markMaterializeStarted();
      await new Promise((resolve) => {
        releaseMaterialize = resolve;
      });
      return {
        result: 'created',
        actor: {
          actorId: 'actor-cancel-held',
          objectGeneration: 1n,
          meshName: MESH,
          nodeRid: TARGET_RID
        },
        discard: async () => {
          events.push('local.discard');
          resolveDiscardSeen();
        }
      };
    },
    controller.signal,
    MESH
  );

  await materializeStarted;
  controller.abort(new Error('caller cancelled'));
  await assert.rejects(pending, /caller cancelled/);
  assert.deepEqual(events, ['store.abort'], 'store.abort must run immediately while materialize is still held');

  releaseMaterialize();
  await discardSeen;
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(events, ['store.abort', 'local.discard']);
});

test('actor target creation cancelled in the same turn materialize resolves still discards before store.abort', async () => {
  const { repo: store, owner } = await createRepoFixture();
  const events = [];
  const origAbort = store.abort.bind(store);
  store.abort = async (req) => {
    events.push('store.abort');
    return origAbort(req);
  };
  const coord = new ZLinkActorPlacementCoordinator({
    store,
    leaseTracker: { async isOwnerTokenLive() { return true; } },
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('unused');
    },
    targetHost: () =>
      makeTargetHost(
        { value: owner },
        { value: ZLinkFrameworkRuntimeState.Serving },
        { value: TARGET_GEN }
      )
  });

  let markMaterializeStarted;
  const materializeStarted = new Promise((resolve) => {
    markMaterializeStarted = resolve;
  });
  const controller = new AbortController();
  const record = makeActorRecord('actor-cancel-same-turn', 'Player', makeOp(82n, 1n), {
    meshName: MESH
  });
  const pending = coord.handleRemoteCreate(
    record,
    Buffer.from('req'),
    (_payload, _creating, sig) =>
      new Promise((resolve) => {
        // Register abort listener BEFORE awaitWithAbort attaches its listener so materialize
        // resolves in the same abort turn before catch runs.
        sig.addEventListener(
          'abort',
          () => {
            resolve({
              result: 'created',
              actor: {
                actorId: 'actor-cancel-same-turn',
                objectGeneration: 1n,
                meshName: MESH,
                nodeRid: TARGET_RID
              },
              discard: async () => {
                events.push('local.discard');
              }
            });
          },
          { once: true }
        );
        markMaterializeStarted();
      }),
    controller.signal,
    MESH
  );

  await materializeStarted;
  controller.abort(new Error('same-turn cancel'));
  await assert.rejects(pending, /same-turn cancel/);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(events, ['local.discard', 'store.abort']);
});

test('user spot target creation cancelled while materialize is held aborts immediately and cleans up once when released', async () => {
  const { repo: store, owner } = await createRepoFixture();
  const events = [];
  let resolveDiscardSeen;
  const discardSeen = new Promise((resolve) => {
    resolveDiscardSeen = resolve;
  });
  const origAbort = store.abort.bind(store);
  store.abort = async (req) => {
    events.push('store.abort');
    return origAbort(req);
  };
  const coord = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: { async isOwnerTokenLive() { return true; } },
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('unused');
    },
    targetHost: () =>
      makeTargetHost(
        { value: owner },
        { value: ZLinkFrameworkRuntimeState.Serving },
        { value: TARGET_GEN }
      )
  });

  let releaseMaterialize;
  let markMaterializeStarted;
  const materializeStarted = new Promise((resolve) => {
    markMaterializeStarted = resolve;
  });
  const controller = new AbortController();
  const record = makeSpotRecord('spot-cancel-held', 'Room', makeOp(83n, 1n));
  const pending = coord.handleRemoteCreate(
    record,
    Buffer.from('req'),
    async () => {
      markMaterializeStarted();
      await new Promise((resolve) => {
        releaseMaterialize = resolve;
      });
      return {
        state: ZLinkSpotCreateState.Created,
        publication: {
          commit: async () => {},
          abort: async () => {
            events.push('publication.abort');
          }
        }
      };
    },
    async () => {
      events.push('local.discard');
      resolveDiscardSeen();
    },
    controller.signal
  );

  await materializeStarted;
  controller.abort(new Error('spot caller cancelled'));
  await assert.rejects(pending, /spot caller cancelled/);
  assert.deepEqual(events, ['store.abort'], 'store.abort must run immediately while materialize is still held');

  releaseMaterialize();
  await discardSeen;
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(events, ['store.abort', 'publication.abort', 'local.discard']);
});

test('user spot target creation cancelled in the same turn materialize resolves still aborts publication and discards before store.abort', async () => {
  const { repo: store, owner } = await createRepoFixture();
  const events = [];
  const origAbort = store.abort.bind(store);
  store.abort = async (req) => {
    events.push('store.abort');
    return origAbort(req);
  };
  const coord = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: { async isOwnerTokenLive() { return true; } },
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('unused');
    },
    targetHost: () =>
      makeTargetHost(
        { value: owner },
        { value: ZLinkFrameworkRuntimeState.Serving },
        { value: TARGET_GEN }
      )
  });

  let markMaterializeStarted;
  const materializeStarted = new Promise((resolve) => {
    markMaterializeStarted = resolve;
  });
  const controller = new AbortController();
  const record = makeSpotRecord('spot-cancel-same-turn', 'Room', makeOp(84n, 1n));
  const pending = coord.handleRemoteCreate(
    record,
    Buffer.from('req'),
    (_payload, _creating, sig) =>
      new Promise((resolve) => {
        sig.addEventListener(
          'abort',
          () => {
            resolve({
              state: ZLinkSpotCreateState.Created,
              publication: {
                commit: async () => {},
                abort: async () => {
                  events.push('publication.abort');
                }
              }
            });
          },
          { once: true }
        );
        markMaterializeStarted();
      }),
    async () => {
      events.push('local.discard');
    },
    controller.signal
  );

  await materializeStarted;
  controller.abort(new Error('spot same-turn cancel'));
  await assert.rejects(pending, /spot same-turn cancel/);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(events, ['publication.abort', 'local.discard', 'store.abort']);
});

test('user spot target creation cancelled and materialize rejects still aborts store and calls discard once', async () => {
  const { repo: store, owner } = await createRepoFixture();
  const events = [];
  let resolveDiscardSeen;
  const discardSeen = new Promise((resolve) => {
    resolveDiscardSeen = resolve;
  });
  const origAbort = store.abort.bind(store);
  store.abort = async (req) => {
    events.push('store.abort');
    return origAbort(req);
  };
  const coord = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: { async isOwnerTokenLive() { return true; } },
    sourceNode: () => ({ nodeRid: SOURCE_RID, nodeGeneration: SOURCE_GEN }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('unused');
    },
    targetHost: () =>
      makeTargetHost(
        { value: owner },
        { value: ZLinkFrameworkRuntimeState.Serving },
        { value: TARGET_GEN }
      )
  });

  let rejectMaterialize;
  let markMaterializeStarted;
  const materializeStarted = new Promise((resolve) => {
    markMaterializeStarted = resolve;
  });
  const controller = new AbortController();
  const record = makeSpotRecord('spot-cancel-reject', 'Room', makeOp(85n, 1n));
  const pending = coord.handleRemoteCreate(
    record,
    Buffer.from('req'),
    () =>
      new Promise((_resolve, reject) => {
        rejectMaterialize = reject;
        markMaterializeStarted();
      }),
    async () => {
      events.push('local.discard');
      resolveDiscardSeen();
    },
    controller.signal
  );

  await materializeStarted;
  controller.abort(new Error('spot cancelled before reject'));
  await assert.rejects(pending, /spot cancelled before reject/);
  assert.deepEqual(events, ['store.abort']);

  rejectMaterialize(new Error('callback aborted'));
  await discardSeen;
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(events, ['store.abort', 'local.discard']);
});

test('an unconfirmed Instance reservation stops at the next owner lease generation', async () => {
  const tracker = new ZLinkUnconfirmedReservationTracker();
  const pending = tracker.track(
    { kind: 'instance_spot', globalId: 'late-room' },
    'late-reservation',
    { meshName: MESH, nodeRid: TARGET_RID, nodeLifecycleGeneration: TARGET_GEN, owner: OWNER_A }
  );
  const write = pending.writeSubmitted();
  pending.finishProcessing();
  let reads = 0;
  const store = {
    async readAuthority() {
      reads++;
      return { kind: 'missing' };
    },
    async abort() {
      assert.fail('no matching reservation was observed');
    }
  };
  await tracker.settleOnRenewal(store, () => OWNER_A);
  assert.equal(reads, 0);
  write.unanswered();
  for (const expected of [1, 2]) {
    await tracker.settleOnRenewal(store, () => OWNER_A);
    assert.equal(reads, expected);
    assert.equal(tracker.size, 1);
  }
  const next = { ...OWNER_A, leaseGeneration: OWNER_A.leaseGeneration + 1n };
  await tracker.settleOnRenewal(store, () => next);
  assert.equal(reads, 2);
  assert.equal(tracker.size, 0);
});
