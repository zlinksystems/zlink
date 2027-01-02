const { relocationInventoryStore } = require('./fixtures/relocation-authority-store');
const {
  actorAuthorityPayload,
  userSpotAuthorityPayload
} = require('./helpers/location-aggregate-fixture');
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const follow = require('../../packages/framework/dist/runtime/actors/actor-message-follow-context');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const stream = require('../../packages/framework/dist/runtime/streams/protocol');

for (const operation of ['join', 'user_spot']) {
  test(`${operation} commits the Ready Spot and follows a late send to the committed Actor fence`, async () => {
    const target = {
      routerChannelId: 'mesh',
      targetNodeRid: 'target',
      spotId: 'matchmaking',
      spotKind: framework.ZLinkSpotKind.User,
      targetSpotGeneration: 7n,
      targetNodeGeneration: 11n,
      targetOwnerId: 'owner-target',
      authorityOwnerGeneration: 13n,
      ownerLeaseGeneration: 17n,
      authorityStoreVersion: 'spot-ready-version'
    };
    const source = {
      meshName: 'mesh',
      objectGeneration: 19n,
      ownerId: 'owner-source',
      ownerLeaseGeneration: 2n,
      nodeRid: 'source',
      nodeGeneration: 3n,
      authorityOwnerGeneration: 23n
    };
    const committed = {
      objectGeneration: 19n,
      authorityOwnerGeneration: 29n,
      ownerId: 'owner-target',
      ownerLeaseGeneration: 17n,
      allocation: {
        objectKind: 'actor',
        state: 'active',
        stableType: 'Player',
        descriptor: { meshName: 'mesh', rid: 'target' },
        descriptorLifecycleGeneration: 11n
      }
    };
    const submissions = [];
    const commitRoutes = [];
    const node = {
      status: () => ({ routingId: 'source', lifecycleGeneration: 3n }),
      freezeSpotRelocationIngress: async () => [],
      sealSpotMessageFollowIngress: () => ({}),
      abortSpotMessageFollowIngress: () => true,
      commitSpotMessageFollowIngress: async () => true,
      async sendToActor(actor, parts, options) {
        submissions.push({ actor, parts, ...options });
        return SubmitResult.Ok;
      }
    };
    const relay = new ZLinkActorPacketRelay({
      meshRouters: {},
      spotNodeRuntime: () => ({ meshNode: () => node })
    });
    const handoff = new framework.ZLinkActorHandoffCoordinator({
      relayMessageFollow: (...args) => relay.relayMessageFollow(...args),
      requestSource: () => source,
      validateReplySource: () => true
    });
    const actor = { context: { actorId: 'alice' } };
    const state = {
      actorId: 'alice',
      actorType: 'Player',
      actor,
      meshName: 'mesh',
      nativeActorRef: { actorId: 'alice', nodeRid: 'source', generation: 19n }
    };
    const spotAuthority = {
      ...committed,
      objectGeneration: 7n,
      authorityOwnerGeneration: 13n,
      storeVersion: { value: target.authorityStoreVersion },
      allocation: {
        ...committed.allocation,
        objectKind: 'user_spot',
        stableType: 'Matchmaking'
      }
    };
    const authorityRows = new Map();
    const sourceAuthorityTarget = {
      meshName: source.meshName,
      nodeRid: source.nodeRid,
      nodeLifecycleGeneration: source.nodeGeneration,
      owner: { ownerId: source.ownerId, leaseGeneration: source.ownerLeaseGeneration }
    };
    const runtime = new ZLinkHostServiceRelocationRuntime({
      currentOwner: () => ({
        ownerId: source.ownerId,
        leaseGeneration: source.ownerLeaseGeneration
      }),
      registration: {
        spotNodes: new Map([
          [
            'mesh',
            {
              actorFactoryRegistrations: { Player: { relocation: { kind: 'recreate' } } },
              spotFactoryRegistrations: { Matchmaking: { relocation: { kind: 'recreate' } } }
            }
          ]
        ])
      },
      meshNode: () => node,
      spotManager: () => ({
        pendingSpotCloseDecision() {},
        isSpotClosing: () => false,
        async completeRelocationSource() {}
      }),
      actorManager: () => ({ detachRelocationSource() {}, async completeRelocationSource() {} }),
      liveDescriptors: async () => [
        { rid: 'target', lifecycleGeneration: 11n, applicationVersion: 1n }
      ],
      locationStore: () => ({
        ...relocationInventoryStore(),
        async readAuthority(key) {
          if (authorityRows.has(key.value)) return authorityRows.get(key.value);
          const row =
            key.value === encodeAuthorityKey('actor', 'alice').value ? committed : spotAuthority;
          const snapshot = {
            ...row,
            storeVersion: { value: `source:${key.value}` },
            kind: 'snapshot',
            payload:
              row === committed
                ? actorAuthorityPayload('alice', sourceAuthorityTarget, 'ready', 'Player')
                : userSpotAuthorityPayload(
                    target.spotId,
                    sourceAuthorityTarget,
                    'ready',
                    'Matchmaking'
                  ),
            authorityOwnerGeneration: source.authorityOwnerGeneration,
            ownerId: source.ownerId,
            ownerLeaseGeneration: source.ownerLeaseGeneration,
            allocation: {
              ...row.allocation,
              descriptor: { meshName: 'mesh', rid: 'source' },
              descriptorLifecycleGeneration: source.nodeGeneration
            }
          };
          authorityRows.set(key.value, snapshot);
          return snapshot;
        },
        async compareExchangeAuthority(key, expected, mutation) {
          const current = await this.readAuthority(key);
          assert.equal(expected.value, current.storeVersion.value);
          const next = {
            ...current,
            payload: mutation.payload,
            relocation:
              mutation.relocation === undefined
                ? current.relocation
                : (mutation.relocation ?? undefined),
            storeVersion: { value: `${expected.value}:cas` }
          };
          authorityRows.set(key.value, next);
          return { ...next, kind: 'stored' };
        }
      }),
      actorTransfer: {
        async prepareMaintenanceSession() {
          handoff.begin('alice', 19n, 'source');
          return {
            handoffBacklog: handoff.snapshot('alice'),
            async commit(route, actorRef, owner) {
              commitRoutes.push(route);
              handoff.complete('alice', route, actorRef, [], owner);
            }
          };
        }
      }
    });
    // The wire peer confirms the target-only commit. The complete source Join,
    // capture, commit, Follow and route transport use their production paths.
    runtime.waitForRelocationBudgetHeadroom = async () => {};
    runtime.runCoordinator = async (_mesh, _descriptor, _authority, captured) => {
      await captured.commitSource(
        new Map([
          [encodeAuthorityKey('actor', 'alice').value, committed],
          [encodeAuthorityKey('user_spot', 'matchmaking').value, spotAuthority]
        ])
      );
    };
    if (operation === 'join') {
      await runtime.relocateActorJoin({
        meshName: 'mesh',
        actor,
        state,
        target,
        relocationId: '11111111-1111-1111-1111-111111111111'
      });
    } else {
      const {
        ZLinkSpotSerialTurnExecutor
      } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
      await runtime.relocateSpotAggregate(
        'mesh',
        {
          spotId: 'matchmaking',
          spot: {},
          serial: new ZLinkSpotSerialTurnExecutor(),
          async captureRelocation() {
            return { timers: [] };
          },
          async commitRelocation() {
            return true;
          },
          commitActorDeparture() {}
        },
        operation,
        [state],
        { rid: 'target', lifecycleGeneration: 11n, applicationVersion: 1n }
      );
    }
    const parts = [
      ZLinkBufferMessage.from(
        stream.encodeStreamHeader({
          kind: stream.ZLinkStreamMessageKind.Send,
          codec: stream.ZLinkStreamCodec.Json,
          flags: stream.ZLinkStreamHeaderFlags.None,
          name: 'RoomAssignment',
          metadata: new Map()
        })
      ),
      ZLinkBufferMessage.from(Buffer.from('{"roomId":"room-1"}'))
    ];
    const ref = follow.attachActorMessageFollowContext(
      {
        actorId: 'alice',
        objectGeneration: 19n,
        nodeRid: 'source',
        meshName: 'mesh'
      },
      follow.createInitialActorMessageFollowContext(
        {
          actorRef: { actorId: 'alice', objectGeneration: 19n, nodeRid: 'source' },
          ownerId: source.ownerId,
          ownerLeaseGeneration: source.ownerLeaseGeneration,
          ownerNodeGeneration: source.nodeGeneration,
          authorityOwnerGeneration: source.authorityOwnerGeneration,
          ownerNodeRid: 'source'
        },
        parts,
        false
      )
    );
    try {
      await handoff.capture('remote', 'alice', parts, false, undefined, ref);
      assert.equal(commitRoutes.length, 1);
      assert.equal(String(commitRoutes[0].spotId), 'matchmaking');
      assert.equal(commitRoutes[0].targetSpotGeneration, target.targetSpotGeneration);
      assert.equal(commitRoutes[0].authorityOwnerGeneration, target.authorityOwnerGeneration);
      assert.equal(commitRoutes[0].authorityStoreVersion, target.authorityStoreVersion);
      assert.equal(submissions.length, 1);
      const [submitted] = submissions;
      assert.deepEqual(submitted.actor, { actorId: 'alice', generation: 19n, nodeRid: 'target' });
      assert.deepEqual(submitted.routeFence, {
        actor: submitted.actor,
        targetNodeGeneration: 11n,
        authorityOwnerGeneration: 29n,
        ownerLeaseGeneration: 17n
      });
      assert.equal(submitted.relay.kind, 'actorSend');
      assert.equal(submitted.relay.hopCount, 1);
      assert.deepEqual(
        submitted.parts,
        parts.map((part) => Buffer.from(part.data()))
      );
    } finally {
      parts.forEach((part) => part.close());
    }
  });
}
