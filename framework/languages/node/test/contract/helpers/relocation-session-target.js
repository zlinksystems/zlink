const { readRelocationStream } = require('./relocation-stream');
const assert = require('node:assert/strict');
const {
  ZLinkHostServiceRelocationRuntime,
  ZLinkStreamBindingRuntime
} = require('../../../packages/framework/dist/internal');
const {
  encodeServiceRelocationEnvelope
} = require('../../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const {
  ZLinkNativeFallbackBoundSession
} = require('../../../packages/framework/dist/runtime/streams/native-fallback-bound-session');
const {
  ZLinkSubmitStatus
} = require('../../../packages/framework/dist/runtime/messaging/submission-result');

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function fixture(participant) {
  let ready = false;
  const requested = deferred();
  const connected = deferred();
  const restored = deferred();
  const events = [];
  const binding = {
    participantId: 1n,
    sessionOwnerNodeRid: Buffer.from('session-owner'),
    sessionOwnerNodeGeneration: 7n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 8n,
    sessionRid: Buffer.from('session'),
    bindingGeneration: 9n,
    membershipEpoch: 1n
  };
  const envelope = {
    aggregateId: '11111111-1111-4111-8111-111111111111',
    aggregateGeneration: 1n,
    participants: [
      participant ?? {
        key: 'actor:a',
        objectKind: 'actor',
        stableType: 'actor',
        objectGeneration: 5n,
        authorityOwnerGeneration: 11n,
        applicationState: Buffer.alloc(0),
        boundSessionState: Buffer.alloc(0),
        sessionBinding: binding,
        queuedMessages: [],
        timers: []
      }
    ],
    memberships: []
  };
  const prepare = {
    kind: 'prepare',
    relocation: { high: 0x1111111111114111n, low: 0x8111111111111111n },
    targetAttemptGeneration: 1n,
    coordinator: {
      ownerId: 'source-owner',
      leaseGeneration: 3n,
      nodeRid: 'source',
      nodeGeneration: 2n,
      expectedAuthorityStoreVersion: 'v1'
    },
    target: {
      ownerId: 'target-owner',
      ownerLeaseGeneration: 4n,
      nodeRid: 'target',
      nodeGeneration: 6n
    },
    object: {
      kind: 'actor',
      actorId: 'a',
      objectGeneration: 5n,
      expectedAuthorityOwnerGeneration: participant?.authorityOwnerGeneration ?? 11n
    },
    initiatorRole: 'source',
    sourceNodeRid: 'source',
    sourceNodeGeneration: 2n,
    applicationVersion: 1n,
    deadlineUnixMs: BigInt(Date.now() + 10000)
  };
  const node = {
    status: () => ({ routingId: 'target', lifecycleGeneration: 6n }),
    isPeerRouteReady: () => ready,
    async waitForPeerRoute(peer, generation, deadline, signal) {
      assert.equal(String(peer), 'session-owner');
      assert.equal(generation, 7n);
      assert.equal(deadline, prepare.deadlineUnixMs);
      await connected.promise;
      signal?.throwIfAborted();
    }
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    meshNode: () => node,
    currentOwner: () => ({ ownerId: 'target-owner', leaseGeneration: 4n }),
    spotManager: () => undefined,
    requestPeerReconcile: async (mesh, peer) => {
      events.push('reconcile');
      requested.resolve();
    }
  });
  runtime.targetAssemblies.set('attempt', {
    assembly: {
      fail() {},
      payload: async () =>
        readRelocationStream(encodeServiceRelocationEnvelope(envelope, 1n), 1n, 'actor')
    }
  });
  runtime.resolveTargetParticipantInventory = async (_mesh, _request, decoded) => ({
    envelope: {
      ...decoded,
      participants: decoded.participants.map((p) => ({
        ...p,
        key: 'zla1:a:1:a',
        objectKind: 'actor',
        objectGeneration: 5n,
        authorityOwnerGeneration: participant?.authorityOwnerGeneration ?? 11n
      }))
    },
    entries: [],
    digest: '0'.repeat(64)
  });
  let restoredEnvelope;
  runtime.materializeTargetEnvelope = async (_mesh, value) => {
    restoredEnvelope = value;
    return {
      owner: {
        async restoreSavedWork() {
          restored.resolve();
        },
        async abort() {
          events.push('abort');
        }
      },
      staging: {},
      target: {}
    };
  };
  runtime.reserveTargetForPrepare = async () => ({ prepared: {} });
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: new ZLinkStreamBindingRuntime(),
    actorId: 'a',
    reportError() {},
    flowCreationEnabled: () => false,
    targetProvider: () => ({
      actorRef: undefined,
      remoteTarget: { routerChannelId: 'mesh', targetNodeRid: 'session-owner', spotId: 'entry' }
    }),
    nativeActorNodeProvider: () => undefined,
    localActorProvider: () => false,
    remoteActorPacketTargetProvider: () => undefined,
    routedTransport: {
      async submitInfrastructure() {
        return {
          status: ready ? ZLinkSubmitStatus.Submitted : ZLinkSubmitStatus.RouteNotConnected
        };
      }
    }
  });
  return {
    get envelope() {
      return restoredEnvelope;
    },
    runtime,
    node,
    prepare,
    requested,
    restored,
    events,
    session,
    connect() {
      ready = true;
      connected.resolve();
    },
    prepareTarget() {
      return runtime.handlePrepareControl('mesh', 'attempt', prepare, 'source');
    }
  };
}

module.exports = { fixture };
