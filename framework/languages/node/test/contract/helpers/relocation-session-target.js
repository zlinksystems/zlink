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

function fixture(participant, reverse = false) {
  const {
    ServiceStatefulRuntime
  } = require('../../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const {
    ZLinkActorRuntimeState
  } = require('../../../packages/framework/dist/runtime/actors/actor-runtime-state');
  const {
    ZLinkActorRuntimeOptionsFactory
  } = require('../../../packages/framework/dist/runtime/host/actor-runtime-options-factory');
  const {
    encodeAuthorityKey
  } = require('../../../packages/framework/dist/runtime/locations/authority-key-codec');
  const source = reverse ? 'target' : 'source';
  const destination = reverse ? 'source' : 'target';
  const sourceGeneration = reverse ? 3n : 2n;
  const destinationGeneration = reverse ? 2n : 3n;
  const actorKey = encodeAuthorityKey('actor', 'a').value;
  const spotKey = encodeAuthorityKey('user_spot', destination).value;
  const stateful = new ServiceStatefulRuntime(
    {
      observePeerRoute: () => ({ generation: 4n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved: () => () => {},
      setServiceIngress() {}
    },
    destination,
    destinationGeneration
  );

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
    aggregateId: reverse
      ? '00000000-0000-0008-0000-000000000009'
      : '00000000-0000-0007-0000-000000000009',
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
    memberships: [
      { actorKey, spotKey, spotObjectGeneration: destinationGeneration, membershipEpoch: 1n }
    ]
  };
  const prepare = {
    kind: 'prepare',
    relocation: { high: reverse ? 8n : 7n, low: 9n },
    targetAttemptGeneration: 1n,
    coordinator: {
      ownerId: 'actor-owner',
      leaseGeneration: reverse ? 14n : 13n,
      nodeRid: source,
      nodeGeneration: sourceGeneration,
      expectedAuthorityStoreVersion: 'v1'
    },
    target: {
      ownerId: 'actor-owner',
      ownerLeaseGeneration: reverse ? 15n : 14n,
      nodeRid: destination,
      nodeGeneration: destinationGeneration
    },
    object: {
      kind: 'actor',
      actorId: 'a',
      objectGeneration: 5n,
      expectedAuthorityOwnerGeneration: participant?.authorityOwnerGeneration ?? 11n
    },
    initiatorRole: 'source',
    sourceNodeRid: source,
    sourceNodeGeneration: sourceGeneration,
    applicationVersion: 1n,
    deadlineUnixMs: BigInt(Date.now() + 10000)
  };
  const node = {
    status: () => ({ routingId: destination, lifecycleGeneration: destinationGeneration }),
    restoreActorSessionBinding: stateful.restoreActorSessionBinding.bind(stateful),
    actorSessionBinding: stateful.actorSessionBinding.bind(stateful),
    isPeerRouteReady: () => ready,
    async waitForPeerRoute(peer, generation, deadline, signal) {
      assert.equal(String(peer), 'session-owner');
      assert.equal(generation, (participant?.sessionBinding ?? binding).sessionOwnerNodeGeneration);
      assert.equal(deadline, prepare.deadlineUnixMs);
      await connected.promise;
      signal?.throwIfAborted();
    }
  };
  const { projectBoundSession } = new ZLinkActorRuntimeOptionsFactory({
    registration: {},
    primaryMeshNodeOrUndefined: () => node,
    meshNode: () => node,
    boundSessionRoute: (rid) => ({ routerChannelId: 'mesh', targetNodeRid: rid }),
    createLocationSpotRouteResolver: () => undefined,
    locationLifecycle: () => undefined,
    shutdownSignal: () => undefined
  }).createActorManagerOptions();
  const state = new ZLinkActorRuntimeState('a', undefined, undefined, projectBoundSession);
  const actor = { context: { actorId: 'a' } };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    registration: {
      spotNodes: new Map([
        ['mesh', { actorFactoryRegistrations: { Player: { relocation: { kind: 'recreate' } } } }]
      ])
    },
    localDescriptor: () => ({ applicationVersion: 1n, entrySpotId: destination }),
    actorManager: () => ({
      getState: () => state,
      async prepareRelocationActor(
        id,
        type,
        generation,
        ownerGeneration,
        _spot,
        spotGeneration,
        epoch
      ) {
        const native = stateful.restoreActorAuthority(
          id,
          type,
          generation,
          ownerGeneration,
          destination,
          spotGeneration,
          epoch
        );
        state.getOrStartCreation(type, false, async () => ({ actor }));
        state.bindActor(actor, actor.context);
        state.setNativeActorRef(native.ref);
        return actor;
      },
      abortRelocationActor() {
        events.push('abort');
      }
    }),
    meshNode: () => node,
    currentOwner: () => ({
      ownerId: prepare.target.ownerId,
      leaseGeneration: prepare.target.ownerLeaseGeneration
    }),
    spotManager: () => ({
      formalRemoteActorAdmissions:
        new (require('../../../packages/framework/dist/runtime/spots/formal-remote-actor-admission-registry').ZLinkFormalRemoteActorAdmissionRegistry)(),
      resolveRelocationActivation: () => undefined
    }),
    requestPeerReconcile: async (mesh, peer) => {
      restored.resolve();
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
      memberships: envelope.memberships,
      participants: decoded.participants.map((p) => ({
        ...p,
        key: actorKey,
        stableType: 'Player',
        objectKind: 'actor',
        objectGeneration: 5n,
        authorityOwnerGeneration: participant?.authorityOwnerGeneration ?? 11n
      }))
    },
    entries: [],
    digest: '0'.repeat(64)
  });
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
    state,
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
      return runtime.handlePrepareControl('mesh', 'attempt', prepare, source);
    }
  };
}

module.exports = { fixture };
