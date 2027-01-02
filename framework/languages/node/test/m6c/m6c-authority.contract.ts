import { createEmptyInMemoryLocationStoreForTesting } from '../contract/fixtures/m6c-location-store';
import { ServiceWireFrameworkErrorCode as code } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { creationPreparationError } from '../../packages/framework/src/runtime/creation-preparation-error';
import {
  createActive,
  reserveRequest,
  userSpotAuthorityPayload,
  userSpotCapacity,
  writeTargetDescriptor
} from './user-spot-authority-fixture';
import { CanonicalRelocationAuthorityFixture } from './canonical-relocation-authority-fixture';
import { ZLinkStatefulAuthorityRouteRuntime } from '../../packages/framework/src/runtime/host/stateful-authority-route-runtime';
import { encodeServiceInstanceAuthorityPayload } from '../../packages/framework/src/runtime/foundation/service-authority-payload-codec';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RequestResult } from '@zlink-systems/zlink';
import { ServiceWireFrameworkErrorCode } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import type {
  ZLinkAggregateId,
  ZLinkAuthorityKey,
  ZLinkCreationOperationIdentity,
  ZLinkLocationOwnerToken,
  ZLinkMeshNodeDescriptor,
  ZLinkObjectCreationTarget
} from '../../packages/framework/src/runtime/locations/internal-location-contracts';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotKind,
  ZLinkSpotCloseReason,
  ZLinkSpotCreateState
} from '../../packages/framework/src/contracts';
import {
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus
} from '../../packages/framework/src/contracts/Locations/Writes';
import { ZLinkInternalMeshNodeWriteIntent } from '../../packages/framework/src/runtime/locations/domain-store-contract';
import { ZLinkInMemoryAuthorityStore } from '../../packages/framework/src/runtime/locations/in-memory-authority-store';
import { ZLinkInMemoryLocationRepository } from '../../packages/framework/src/runtime/locations/in-memory-location-store';
import {
  PROVIDER_STORAGE_NAMESPACE_PREFIX,
  storeKey
} from '../../packages/framework/src/runtime/locations/provider-store-helpers';
import { ZLinkLocationStoreRepository } from '../../packages/framework/src/runtime/locations/location-store-repository';
import { opaqueRecordPreimage } from '../../packages/framework/src/runtime/locations/opaque-record-key';
import { encodeAuthorityKey } from '../../packages/framework/src/runtime/locations/authority-key-codec';
import { ZLinkSpotLocationClaims } from '../../packages/framework/src/runtime/locations/spot-location-claims';
import { ZLinkUserSpotCreationCoordinator } from '../../packages/framework/src/runtime/host/user-spot-creation-coordinator';
import { ZLinkActorPlacementCoordinator } from '../../packages/framework/src/runtime/host/actor-placement-coordinator';
import { randomOperationId } from '../../packages/framework/src/runtime/locations/creation-operation-id';
import { createFrameworkOptions } from '../../packages/framework/src/contracts/Configuration/RegistrationBuilders';
import type { ZLinkActorContext } from '../../packages/framework/src/contracts/Actors/ZLinkActorContext';
import type { ZLinkSpotNodeOptions } from '../../packages/framework/src/contracts/Configuration/RegistrationTypes';
import {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} from '../../packages/framework/src/runtime/foundation/creation-operation-terminal-codec';
import { publishInitialActorAuthority } from '../../packages/framework/src/runtime/actors/actor-authority-publication';
import { encodeActorAuthorityPayload } from '../../packages/framework/src/runtime/actors/actor-authority-payload-codec';
import { DefaultZLinkActorManager } from '../../packages/framework/src/runtime/actors';
import { readFrameworkCreationPayload } from '../../packages/framework/src/runtime/messaging/creation-payload-codec';
import {
  internalFrameworkErrorKind,
  internalFrameworkWireReply,
  wireReplyFailureException,
  ZLinkFrameworkInternalErrorKind
} from '../../packages/framework/src/runtime/framework-errors-internal';
import { ZLinkRuntimeAdmissionGate } from '../../packages/framework/src/runtime/admission';
import {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} from '../../packages/framework/src/runtime/execution';
import { ZLinkPublicSpotManager } from '../../packages/framework/src/runtime/spots/spot-manager-public';
import { ZLinkSpotSerialTurnExecutor } from '../../packages/framework/src/runtime/spots/spot-serial-turn-executor';
import {
  invokeSpotClosing,
  withLocalSpotClosingDeadline
} from '../../packages/framework/src/runtime/spots/spot-closing';
import { encodeServiceUserSpotAuthorityPayload } from '../../packages/framework/src/runtime/foundation/service-authority-payload-codec';
import {
  ZLinkLiveRowFilter,
  ZLinkOwnerLeaseTracker
} from '../../packages/framework/src/runtime/locations/lease-tracker';
import type { ZLinkOwnerLeaseStore } from '../../packages/framework/src/runtime/locations/internal-store-contracts';

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

for (const backend of ['provider', 'memory'] as const) {
  for (const kind of ['user_spot', 'instance_spot'] as const) {
    for (const scenario of [
      'expired',
      'live',
      'recreate',
      'unregistered',
      'closing',
      'race',
      'snapshot',
      'ordinary',
      'relocation',
      'typeMismatch',
      'kindMismatch',
      ...(kind === 'user_spot' ? (['member', 'lateJoin', 'factory'] as const) : []),
      ...(backend === 'provider' && kind === 'user_spot'
        ? (['laterPageMember', 'scanExpired', 'scanExpiredClearsMember', 'storeFailure'] as const)
        : [])
    ] as const) {
      test(`ended Spot re-creation: ${backend} ${kind} ${scenario}`, async (t) => {
        let now = new Date(100);
        let monotonicMs = 0;
        t.mock.method(performance, 'now', () => monotonicMs);
        const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
        const store =
          backend === 'provider'
            ? new ZLinkLocationStoreRepository(provider, () => now)
            : new ZLinkInMemoryLocationRepository(() => now);
        const old = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
        const configure = async (descriptor: typeof old) => {
          await store.removeMeshNode({ meshName: 'mesh', rid: descriptor.rid }, descriptor);
          await store.updateMeshNode(
            {
              ...descriptor,
              objectCapabilities: (
                [
                  {
                    objectKind: 'actor',
                    stableType: 'player',
                    policy: 'disabled',
                    hasSnapshotAdapter: false,
                    entryAccepted: false,
                    limit: 0
                  },
                  {
                    objectKind: kind,
                    stableType: 'room',
                    policy:
                      descriptor.ownerId === 'owner-b'
                        ? scenario === 'recreate'
                          ? 'recreate'
                          : scenario === 'snapshot'
                            ? 'snapshot'
                            : 'disabled'
                        : 'disabled',
                    hasSnapshotAdapter: scenario === 'snapshot' && descriptor.ownerId === 'owner-b',
                    entryAccepted: false,
                    limit: 0
                  }
                ] satisfies ZLinkMeshNodeDescriptor['objectCapabilities']
              ).filter(
                (capability) =>
                  scenario !== 'unregistered' ||
                  descriptor.ownerId !== 'owner-b' ||
                  capability.objectKind !== kind
              ),
              populationCapacity: {
                ...descriptor.populationCapacity,
                actors: { active: 0, reserved: 0, limit: 2 },
                spotTypes: [
                  { objectKind: kind, stableType: 'room', active: 0, reserved: 0, limit: 1 }
                ]
              }
            },
            ZLinkLocationWriteIntent.NewClaim
          );
        };
        await configure(old);
        const spotId = `ended-${kind}-${scenario}`;
        const base = reserveRequest(spotId, target('node-a', 'owner-a'));
        const request = {
          ...base,
          key: { kind, globalId: spotId },
          intent: kind === 'instance_spot' ? { stableType: 'room' } : base.intent,
          creatingPayload:
            kind === 'instance_spot'
              ? encodeServiceInstanceAuthorityPayload({
                  state: 'coldActivating',
                  stableType: 'room',
                  spotId,
                  ownerId: old.ownerId,
                  ownerLeaseGeneration: old.leaseGeneration,
                  ownerMeshName: old.meshName,
                  ownerNodeRid: old.rid,
                  ownerNodeGeneration: old.lifecycleGeneration
                })
              : base.creatingPayload,
          capacity: {
            actors: 0,
            spots: 1,
            spotType: { objectKind: kind, stableType: 'room', count: 1 }
          }
        };
        const first = await store.reserve(request);
        assert.equal(first.kind, 'reserved');
        if (first.kind !== 'reserved') throw new Error('reservation missing');
        const encode =
          kind === 'user_spot'
            ? encodeServiceUserSpotAuthorityPayload
            : encodeServiceInstanceAuthorityPayload;
        const payload = encode({
          state: scenario === 'closing' ? 'closing' : 'ready',
          stableType: 'room',
          spotId: request.key.globalId,
          ownerId: old.ownerId,
          ownerLeaseGeneration: old.leaseGeneration,
          ownerMeshName: 'mesh',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 1n
        });
        const committed = await store.commit({
          key: request.key,
          target: request.target,
          reservationId: first.reservationId,
          expectedStoreVersion: first.creating.storeVersion.value,
          readyPayload: payload
        });
        assert.equal(committed.kind, 'committed');
        if (committed.kind !== 'committed') throw new Error('Ready missing');
        const addAuthority = async (
          actorId: string,
          spotKind: ZLinkSpotKind.Entry | ZLinkSpotKind.User
        ) => {
          const actorRequest = {
            key: { kind: 'actor' as const, globalId: actorId },
            intent: {
              stableType: 'player',
              requestBytes: Buffer.alloc(10, 2)
            },
            target: request.target,
            creatingPayload: actorAuthorityPayload(actorId, request.target, 'creating'),
            capacity: { actors: 1, spots: 0 }
          };
          const member = await store.reserve(actorRequest);
          if (member.kind !== 'reserved') throw new Error('Actor reservation missing');
          assert.equal(
            (
              await store.completeCreation({
                key: actorRequest.key,
                target: actorRequest.target,
                reservationId: member.reservationId,
                expectedStoreVersion: member.creating.storeVersion.value,
                completion: {
                  kind: 'created',
                  readyPayload: encodeActorAuthorityPayload({
                    state: 'ready',
                    stableType: 'player',
                    actorId,
                    currentSpotKind: spotKind,
                    currentSpotId: request.key.globalId,
                    currentSpotGeneration: committed.ready.objectGeneration,
                    ownerId: old.ownerId,
                    ownerLeaseGeneration: old.leaseGeneration,
                    meshName: 'mesh',
                    nodeRid: 'node-a',
                    nodeGeneration: 1n
                  }),
                  terminal: {
                    operation: {
                      sourceNodeRid: 'node-a',
                      sourceNodeGeneration: 1n,
                      operationId: { high: 3n, low: actorId === 'member' ? 1n : 2n }
                    },
                    terminalEnvelope: Buffer.from('member-terminal'),
                    operationDeadline: new Date(Date.now() + 60_000)
                  }
                }
              })
            ).kind,
            'created'
          );
        };
        if (
          scenario === 'member' ||
          scenario === 'laterPageMember' ||
          scenario === 'scanExpired' ||
          scenario === 'scanExpiredClearsMember'
        ) {
          if (scenario !== 'member')
            await addAuthority(
              scenario === 'scanExpiredClearsMember' ? 'z-last' : 'a-first',
              ZLinkSpotKind.Entry
            );
          await addAuthority('member', ZLinkSpotKind.User);
        }
        if (scenario === 'relocation') {
          const updated = await store.compareExchangeAuthority(
            encodeAuthorityKey(kind, request.key.globalId),
            committed.ready.storeVersion,
            {
              kind: 'put',
              generationTransition: 'preserve',
              payload: new CanonicalRelocationAuthorityFixture().publish(payload, {
                reference: 'old-relocation',
                checksumCrc32c: 0,
                aggregateId: '00000000-0000-0000-0000-000000000001',
                aggregateGeneration: 1n,
                targetOwnerId: 'owner-b',
                targetOwnerLeaseGeneration: 1n
              })
            }
          );
          assert.equal(updated.kind, 'stored');
        }
        if (scenario !== 'live') now = new Date(61_000);
        const replacement = await writeTargetDescriptor(store, 'owner-b', 'node-b', 60_000);
        await configure(replacement);
        const next = {
          ...request,
          target: {
            ...target('node-b', 'owner-b'),
            nodeLifecycleGeneration: 1n,
            owner: { ownerId: replacement.ownerId, leaseGeneration: replacement.leaseGeneration }
          }
        };
        const beforeAttempt = await store.readAuthority(
          encodeAuthorityKey(kind, request.key.globalId)
        );
        if (scenario === 'typeMismatch' || scenario === 'kindMismatch') {
          const mismatched =
            scenario === 'typeMismatch'
              ? { ...next, intent: { ...next.intent, stableType: 'different' } }
              : {
                  ...next,
                  key: {
                    ...next.key,
                    kind: kind === 'user_spot' ? ('instance_spot' as const) : ('user_spot' as const)
                  },
                  intent: kind === 'user_spot' ? { stableType: 'room' } : base.intent
                };
          assert.equal((await store.reserve(mismatched)).kind, 'typeMismatch');
          assert.deepEqual(
            await store.readAuthority(encodeAuthorityKey(kind, request.key.globalId)),
            beforeAttempt
          );
          return;
        }
        if (scenario === 'laterPageMember') {
          const scan = provider.scan.bind(provider);
          provider.scan = (scanRequest, signal) => scan({ ...scanRequest, limit: 1 }, signal);
        }
        const scanRequests: { prefix: string; continued: boolean }[] = [];
        if (scenario === 'scanExpired' || scenario === 'scanExpiredClearsMember') {
          const scan = provider.scan.bind(provider);
          let expired = false;
          let staleMemberKey: ReturnType<typeof storeKey> | undefined;
          provider.scan = async (scanRequest, signal) => {
            scanRequests.push({
              prefix: scanRequest.prefix,
              continued: scanRequest.cursor !== undefined
            });
            if (!expired && scanRequest.cursor !== undefined) {
              expired = true;
              if (scenario === 'scanExpiredClearsMember') {
                assert.ok(staleMemberKey);
                await provider.write({
                  conditions: [],
                  mutations: [{ kind: 'delete', key: staleMemberKey }]
                });
              }
              return { kind: 'expired', storeNow: now };
            }
            const result = await scan({ ...scanRequest, limit: 1 }, signal);
            if (!expired && result.kind === 'page') staleMemberKey = result.value.items[0]?.key;
            return result;
          };
        }
        if (
          [
            'expired',
            'recreate',
            'unregistered',
            'closing',
            'race',
            'snapshot',
            'member',
            'lateJoin',
            'factory',
            'laterPageMember',
            'scanExpired',
            'scanExpiredClearsMember',
            'storeFailure'
          ].includes(scenario)
        ) {
          await assert.rejects(
            store.reserve(next),
            (error: unknown) =>
              error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.Unavailable
          );
          assert.deepEqual(
            await store.readAuthority(encodeAuthorityKey(kind, request.key.globalId)),
            beforeAttempt
          );
          monotonicMs = 34_999;
          now = new Date(61_000 + 34_999);
          if (
            [
              'recreate',
              'unregistered',
              'snapshot',
              'member',
              'laterPageMember',
              'scanExpired'
            ].includes(scenario)
          ) {
            await assert.rejects(
              store.reserve(next),
              (error: unknown) =>
                error instanceof ZLinkFrameworkException &&
                error.kind === ZLinkFrameworkErrorKind.Unavailable
            );
          }
          monotonicMs = 35_000;
          now = new Date(61_000 + 35_000);
        }
        if (scenario === 'storeFailure') {
          provider.scan = async () => {
            throw new Error('Store unavailable');
          };
          await assert.rejects(store.reserve(next), /Location Store provider is unavailable/);
          const retained = await store.readAuthority(
            encodeAuthorityKey(kind, request.key.globalId)
          );
          assert.equal(retained.kind, 'snapshot');
          if (retained.kind === 'snapshot')
            assert.equal(retained.storeVersion.value, committed.ready.storeVersion.value);
        } else if (scenario === 'ordinary') {
          const key = encodeAuthorityKey(kind, request.key.globalId);
          assert.equal((await store.readAuthority(key)).kind, 'snapshot');
          assert.equal(
            await store.releaseEndedReservation(key, committed.ready.storeVersion.value),
            false
          );
          const retained = await store.readAuthority(key);
          if (retained.kind !== 'snapshot') throw new Error('authority missing');
          assert.equal(retained.storeVersion.value, committed.ready.storeVersion.value);
        } else if (scenario === 'factory') {
          let factories = 0;
          let selections = 0;
          const coordinator = new ZLinkUserSpotCreationCoordinator({
            leaseTracker: creationLeaseTracker(store),
            store,
            targetHost: localTargetHost('node-b', 1n, next.target.owner),
            target: async () => {
              selections++;
              return {
                meshName: 'mesh',
                nodeRid: 'node-b',
                nodeGeneration: 1n,
                descriptorRevision: 1n,
                owner: next.target.owner,
                isLocal: true
              };
            }
          });
          const result = await coordinator.getOrCreate(
            {
              meshName: 'mesh',
              spotId: request.key.globalId,
              stableType: 'room',
              requestPayload: Buffer.from('new-operation'),
              timeoutMs: 1000
            },
            async (selected) => {
              factories++;
              return {
                spotId: request.key.globalId,
                state: ZLinkSpotCreateState.Created,
                target: selected
              };
            }
          );
          assert.equal(factories, 1);
          assert.equal(selections, 1);
          assert.equal(result.result.state, ZLinkSpotCreateState.Created);
          const ready = await store.readAuthority(encodeAuthorityKey(kind, request.key.globalId));
          if (ready.kind !== 'snapshot') throw new Error('new authority missing');
          assert.ok(ready.objectGeneration > committed.ready.objectGeneration);
        } else if (scenario === 'relocation') {
          await assert.rejects(
            store.reserve(next),
            (error: unknown) =>
              error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.Unavailable
          );
        } else if (scenario === 'closing') {
          await assert.rejects(
            store.reserve(next),
            (error: unknown) =>
              error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.Unavailable
          );
          const retained = await store.readAuthority(
            encodeAuthorityKey(kind, request.key.globalId)
          );
          assert.equal(retained.kind, 'snapshot');
          if (retained.kind !== 'snapshot') throw new Error('authority missing');
          assert.equal(retained.storeVersion.value, committed.ready.storeVersion.value);
          assert.equal(retained.objectGeneration, committed.ready.objectGeneration);
          assert.deepEqual(retained.payload, committed.ready.payload);
        } else if (scenario === 'live') {
          assert.equal((await store.reserve(next)).kind, 'alreadyExists');
        } else {
          if (scenario === 'lateJoin') {
            const member = {
              meshName: 'mesh',
              actorId: 'member',
              actorType: 'player',
              actorRef: {
                actorId: 'member',
                objectGeneration: 1n,
                meshName: 'mesh',
                nodeRid: 'node-a'
              },
              ownerNodeRid: 'node-a',
              ownerNodeGeneration: 1n,
              spotKind: ZLinkSpotKind.User,
              spotId: request.key.globalId,
              spotGeneration: committed.ready.objectGeneration,
              membershipEpoch: 1n,
              ownerId: old.ownerId,
              leaseGeneration: old.leaseGeneration,
              updatedAt: now
            };
            assert.equal(
              (
                await store.updateActor(
                  {
                    ...member,
                    ownerId: replacement.ownerId,
                    leaseGeneration: replacement.leaseGeneration
                  },
                  ZLinkLocationWriteIntent.NewClaim
                )
              ).status,
              ZLinkLocationWriteStatus.RejectedConflict
            );
          }
          const results =
            scenario === 'race'
              ? await Promise.all([store.reserve(next), store.reserve(next)])
              : [await store.reserve(next)];
          assert.equal(results.filter((result) => result.kind === 'reserved').length, 1);
          const winner = results.find((result) => result.kind === 'reserved');
          if (winner?.kind !== 'reserved') throw new Error('winner missing');
          assert.ok(winner.creating.objectGeneration > committed.ready.objectGeneration);
          assert.deepEqual(winner.creating.payload, request.creatingPayload);
          // Ended authority members on every page are released with the Spot.
          if (scenario === 'member' || scenario === 'laterPageMember' || scenario === 'scanExpired')
            assert.equal(
              (await store.readAuthority(encodeAuthorityKey('actor', 'member'))).kind,
              'missing'
            );
          if (scenario === 'scanExpired') assert.ok(scanRequests.length >= 4);
          if (scenario === 'scanExpired' || scenario === 'scanExpiredClearsMember') {
            assert.deepEqual(scanRequests.slice(0, 3), [
              { prefix: 'authority\0actor\0', continued: false },
              { prefix: 'authority\0actor\0', continued: true },
              { prefix: 'authority\0actor\0', continued: false }
            ]);
          }
          if (backend === 'provider') {
            const total = await provider.read(capacityCounterKey('node-a', 'spots', 'active'));
            const type = await provider.read(
              capacityCounterKey(
                'node-a',
                `spot-type\0${kind === 'user_spot' ? 'userSpot' : 'instanceSpot'}\0room`,
                'active'
              )
            );
            if (total.kind !== 'found' || type.kind !== 'found')
              throw new Error('capacity missing');
            assert.equal(Buffer.from(total.value.bytes).toString(), '0');
            assert.equal(Buffer.from(type.value.bytes).toString(), '0');
          }
        }
      });
    }
  }
}

for (const backend of ['provider', 'memory'] as const) {
  for (const scenario of [
    'dead',
    'staleRoute',
    'live',
    'moving',
    'aggregate',
    'unactivated',
    'batchBound',
    'batchFits',
    ...(backend === 'provider'
      ? (['memberReclaimed', 'memberCapacityCorrupt', 'memberMissingExpiry'] as const)
      : [])
  ] as const) {
    test(`ended User Spot member release: ${backend} ${scenario}`, async (t) => {
      let now = new Date(100);
      let monotonicMs = 0;
      t.mock.method(performance, 'now', () => monotonicMs);
      const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
      const store =
        backend === 'provider'
          ? new ZLinkLocationStoreRepository(provider, () => now)
          : new ZLinkInMemoryLocationRepository(() => now);
      // The Spot and member-a share one owner lease and the source descriptor.
      // Provider uses three active counters plus one isolation revision for all members.
      // The fixed keys include member-a. At 2,041 members the provider batch has 2,048 keys.
      const fixedBatchKeys = backend === 'provider' ? 8 : 5;
      const batchFits = 2048 - fixedBatchKeys;
      const bulk =
        scenario === 'batchFits' ? batchFits : scenario === 'batchBound' ? batchFits + 1 : 0;
      const configure = async (descriptor: Awaited<ReturnType<typeof writeTargetDescriptor>>) => {
        await store.removeMeshNode({ meshName: 'mesh', rid: descriptor.rid }, descriptor);
        const configured = {
          ...descriptor,
          objectCapabilities: [
            ...descriptor.objectCapabilities,
            {
              objectKind: 'actor' as const,
              stableType: 'player',
              policy: 'disabled' as const,
              hasSnapshotAdapter: false,
              entryAccepted: false,
              limit: 0
            }
          ],
          populationCapacity: {
            ...descriptor.populationCapacity,
            actors: { active: 0, reserved: 0, limit: Math.max(2, bulk + 1) }
          }
        };
        assert.equal(
          (await store.updateMeshNode(configured, ZLinkLocationWriteIntent.NewClaim)).status,
          ZLinkLocationWriteStatus.Stored
        );
        return configured;
      };
      const old = await configure(await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000));
      const live = await configure(
        await writeTargetDescriptor(store, 'owner-c', 'node-c', 600_000)
      );
      const placement = (descriptor: typeof old) => ({
        meshName: 'mesh',
        nodeRid: descriptor.rid,
        nodeLifecycleGeneration: descriptor.lifecycleGeneration,
        owner: owner(descriptor.ownerId, descriptor.leaseGeneration)
      });
      const spotId = `member-release-${scenario}`;
      const request = {
        ...reserveRequest(spotId, placement(old))
      };
      const first = await store.reserve(request);
      if (first.kind !== 'reserved') throw new Error('Spot reservation missing');
      const committed = await store.commit({
        key: request.key,
        target: request.target,
        reservationId: first.reservationId,
        expectedStoreVersion: first.creating.storeVersion.value,
        readyPayload: encodeServiceUserSpotAuthorityPayload({
          state: 'ready',
          stableType: 'room',
          spotId,
          ownerId: old.ownerId,
          ownerLeaseGeneration: old.leaseGeneration,
          ownerMeshName: 'mesh',
          ownerNodeRid: 'node-a',
          ownerNodeGeneration: 1n
        })
      });
      if (committed.kind !== 'committed') throw new Error('Spot Ready missing');
      const memberPayload = (
        actorId: string,
        descriptor: typeof old,
        state: 'creating' | 'ready'
      ) =>
        encodeActorAuthorityPayload({
          state,
          stableType: 'player',
          actorId,
          currentSpotId: spotId,
          currentSpotGeneration: committed.ready.objectGeneration,
          currentSpotKind: ZLinkSpotKind.User,
          ownerId: descriptor.ownerId,
          ownerLeaseGeneration: descriptor.leaseGeneration,
          meshName: 'mesh',
          nodeRid: descriptor.rid,
          nodeGeneration: 1n
        });
      let operations = 0;
      const addMember = async (
        actorId: string,
        descriptor: typeof old,
        options: { activated?: boolean; wrap?: (payload: Buffer) => Uint8Array } = {}
      ) => {
        const actorRequest = {
          key: { kind: 'actor' as const, globalId: actorId },
          intent: {
            stableType: 'player',
            requestBytes: Buffer.alloc(10, 2)
          },
          target: placement(descriptor),
          creatingPayload: memberPayload(actorId, descriptor, 'creating'),
          capacity: { actors: 1, spots: 0 }
        };
        const reserved = await store.reserve(actorRequest);
        if (reserved.kind !== 'reserved') throw new Error(`member ${actorId} not reserved`);
        if (options.activated === false) return actorRequest.key;
        const ready = memberPayload(actorId, descriptor, 'ready');
        const result = await store.completeCreation({
          key: actorRequest.key,
          target: actorRequest.target,
          reservationId: reserved.reservationId,
          expectedStoreVersion: reserved.creating.storeVersion.value,
          completion: {
            kind: 'created',
            readyPayload: options.wrap?.(ready) ?? ready,
            terminal: {
              operation: {
                sourceNodeRid: descriptor.rid,
                sourceNodeGeneration: 1n,
                operationId: { high: 2n, low: BigInt(++operations) }
              },
              terminalEnvelope: Buffer.from('member-terminal'),
              operationDeadline: new Date(Date.now() + 60_000)
            }
          }
        });
        assert.equal(result.kind, 'created');
        return actorRequest.key;
      };
      const memberDescriptor =
        scenario === 'memberReclaimed' ||
        scenario === 'memberCapacityCorrupt' ||
        scenario === 'memberMissingExpiry'
          ? await configure(await writeTargetDescriptor(store, 'owner-d', 'node-d', 60_000))
          : old;
      const members =
        scenario === 'staleRoute' ? [] : [await addMember('member-a', memberDescriptor)];
      // A route projection is not Actor authority and must not determine membership.
      const routeOwner = live;
      assert.equal(
        (
          await store.updateActor(
            {
              meshName: 'mesh',
              actorId: 'member-row',
              actorType: 'player',
              actorRef: {
                actorId: 'member-row',
                objectGeneration: 1n,
                meshName: 'mesh',
                nodeRid: 'node-a'
              },
              ownerNodeRid: 'node-a',
              ownerNodeGeneration: 1n,
              spotKind: ZLinkSpotKind.User,
              spotId,
              spotGeneration: committed.ready.objectGeneration,
              membershipEpoch: 1n,
              ownerId: routeOwner.ownerId,
              leaseGeneration: routeOwner.leaseGeneration,
              updatedAt: now
            },
            ZLinkLocationWriteIntent.NewClaim
          )
        ).status,
        ZLinkLocationWriteStatus.Stored
      );
      if (scenario === 'live') members.push(await addMember('member-live', live));
      if (scenario === 'moving')
        members.push(
          await addMember('member-moving', old, {
            wrap: (payload) =>
              new CanonicalRelocationAuthorityFixture().publish(payload, {
                reference: 'member-relocation',
                checksumCrc32c: 0,
                aggregateId: '00000000-0000-0000-0000-000000000002',
                aggregateGeneration: 1n,
                targetOwnerId: 'owner-c',
                targetOwnerLeaseGeneration: 1n
              })
          })
        );
      if (scenario === 'unactivated')
        members.push(await addMember('member-unactivated', old, { activated: false }));
      if (scenario === 'aggregate') {
        const current = await store.readAuthority(encodeAuthorityKey('actor', 'member-a'));
        if (current.kind !== 'snapshot') throw new Error('member authority missing');
        const prepared = await store.prepareAggregate({
          aggregateId: { value: '44444444-4444-4444-8444-444444444444' } as ZLinkAggregateId,
          aggregateGeneration: 1n,
          participants: [
            {
              authorityKey: encodeAuthorityKey('actor', 'member-a'),
              expectedStoreVersion: current.storeVersion,
              ownerTransition: 'newOwner',
              authorityPayload: Buffer.from('aggregate-member'),
              membershipMutation: Buffer.from('aggregate-membership')
            }
          ],
          targetDescriptor: { meshName: 'mesh', rid: 'node-c' },
          targetDescriptorLifecycleGeneration: live.lifecycleGeneration,
          capacity: { actors: 1, spots: 0 },
          targetOwner: owner(live.ownerId, live.leaseGeneration)
        });
        assert.equal(prepared.kind, 'prepared');
      }
      for (let index = 0; index < bulk; index++)
        members.push(await addMember(`member-bulk-${String(index).padStart(4, '0')}`, old));
      const versions = async () =>
        Promise.all(
          [request.key, ...members].map(async (key) => {
            const read = await store.readAuthority(encodeAuthorityKey(key.kind, key.globalId));
            return read.kind === 'snapshot' ? read.storeVersion.value : 'missing';
          })
        );
      const memberRow = async () =>
        backend === 'provider'
          ? (await provider.read(storeKey('zlink:v11:actor:mesh:member-row'))).kind
          : (await store.resolveActor({ meshName: 'mesh', actorId: 'member-row' })) === undefined
            ? 'missing'
            : 'found';
      const before = await versions();
      now = new Date(61_000);
      assert.equal((await store.claimOwnerLease('requester', 600_000)).kind, 'claimed');
      const next = {
        ...request,
        target: placement(live)
      };
      if (scenario === 'dead')
        await assert.rejects(
          store.reserve({
            key: { kind: 'actor', globalId: 'member-a' },
            intent: {
              stableType: 'player',
              requestBytes: Buffer.alloc(10, 4)
            },
            target: placement(live),
            creatingPayload: actorAuthorityPayload('member-a', placement(live), 'creating'),
            capacity: { actors: 1, spots: 0 }
          }),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
        );
      if (scenario === 'memberReclaimed')
        await assert.rejects(
          store.reserve({
            key: { kind: 'actor', globalId: 'member-a' },
            intent: {
              stableType: 'player',
              requestBytes: Buffer.alloc(10, 3)
            },
            target: placement(live),
            creatingPayload: actorAuthorityPayload('member-a', placement(live), 'creating'),
            capacity: { actors: 1, spots: 0 }
          }),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
        );
      await assert.rejects(
        store.reserve(next),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
      );
      monotonicMs = 34_999;
      now = new Date(61_000 + 34_999);
      if (
        [
          'dead',
          'batchFits',
          'batchBound',
          'memberReclaimed',
          'memberCapacityCorrupt',
          'memberMissingExpiry'
        ].includes(scenario)
      ) {
        await assert.rejects(
          store.reserve(next),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
        );
      }
      monotonicMs = 35_000;
      now = new Date(61_000 + 35_000);
      if (scenario === 'memberMissingExpiry') {
        const memberOwnerKey = storeKey(
          opaqueRecordPreimage('owner-lease', memberDescriptor.ownerId)
        );
        assert.equal(
          (
            await provider.write({
              conditions: [],
              mutations: [
                {
                  kind: 'put',
                  key: memberOwnerKey,
                  bytes: Buffer.from(
                    JSON.stringify({
                      recordVersion: 1,
                      ownerId: memberDescriptor.ownerId,
                      leaseGeneration: memberDescriptor.leaseGeneration.toString()
                    })
                  )
                }
              ]
            })
          ).kind,
          'applied'
        );
        const capacityKey = capacityCounterKey('node-d', 'actors', 'active');
        const capacityBefore = await provider.read(capacityKey);
        const write = provider.write.bind(provider);
        let writes = 0;
        provider.write = async (...args: Parameters<typeof write>) => {
          writes++;
          return write(...args);
        };
        await assert.rejects(store.reserve(next), /owner lease record is invalid/i);
        assert.equal(writes, 0);
        assert.deepEqual(await versions(), before);
        assert.deepEqual(await provider.read(capacityKey), capacityBefore);
        return;
      }
      if (scenario === 'memberCapacityCorrupt') {
        const capacityKey = capacityCounterKey('node-d', 'actors', 'active');
        const capacity = await provider.read(capacityKey);
        if (capacity.kind !== 'found') throw new Error('member capacity missing');
        assert.equal(
          (
            await provider.write({
              conditions: [{ kind: 'version', key: capacityKey, expected: capacity.value.version }],
              mutations: [{ kind: 'put', key: capacityKey, bytes: Buffer.from('0') }]
            })
          ).kind,
          'applied'
        );
        const write = provider.write.bind(provider);
        const results: string[] = [];
        provider.write = async (...args: Parameters<typeof write>) => {
          const result = await write(...args);
          results.push(result.kind);
          return result;
        };
        await assert.rejects(
          store.reserve(next),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.DataLost
        );
        assert.deepEqual(results, ['corrupt']);
        assert.deepEqual(await versions(), before);
        return;
      }
      if (scenario === 'memberReclaimed') {
        const write = provider.write.bind(provider);
        let replacementGeneration: bigint | undefined;
        let replacementVersion: string | undefined;
        provider.write = async (...args: Parameters<typeof write>) => {
          if (
            args[0].mutations.some(
              (mutation) =>
                mutation.kind === 'delete' && mutation.key.value === 'authority\0actor\0member-a'
            )
          ) {
            provider.write = write;
            const replacement = await store.reserve({
              key: { kind: 'actor', globalId: 'member-a' },
              intent: {
                stableType: 'player',
                requestBytes: Buffer.alloc(10, 3)
              },
              target: placement(live),
              creatingPayload: actorAuthorityPayload('member-a', placement(live), 'creating'),
              capacity: { actors: 1, spots: 0 }
            });
            assert.equal(replacement.kind, 'reserved');
            if (replacement.kind !== 'reserved') throw new Error('member replacement missing');
            replacementGeneration = replacement.creating.objectGeneration;
            replacementVersion = replacement.creating.storeVersion.value;
            const unchangedSpot = await store.readAuthority(
              encodeAuthorityKey(request.key.kind, spotId)
            );
            assert.equal(unchangedSpot.kind, 'snapshot');
            if (unchangedSpot.kind === 'snapshot')
              assert.equal(unchangedSpot.storeVersion.value, before[0]);
          }
          return write(...args);
        };
        const recreated = await store.reserve(next);
        assert.equal(recreated.kind, 'reserved');
        if (recreated.kind !== 'reserved') throw new Error('Spot replacement missing');
        assert.ok(recreated.creating.objectGeneration > committed.ready.objectGeneration);
        assert.notEqual(replacementGeneration, undefined);
        const retained = await store.readAuthority(encodeAuthorityKey('actor', 'member-a'));
        assert.equal(retained.kind, 'snapshot');
        if (retained.kind !== 'snapshot') throw new Error('member replacement lost');
        assert.equal(retained.objectGeneration, replacementGeneration);
        assert.equal(retained.storeVersion.value, replacementVersion);
        assert.equal(retained.allocation.state, 'reserved');
        const releasedCapacity = await provider.read(
          capacityCounterKey('node-d', 'actors', 'active')
        );
        if (releasedCapacity.kind !== 'found') throw new Error('member capacity missing');
        assert.equal(Buffer.from(releasedCapacity.value.bytes).toString(), '0');
        return;
      }
      if (backend === 'provider' && scenario === 'batchFits') {
        const write = provider.write.bind(provider);
        provider.write = async (batch, signal) => {
          if (
            batch.mutations.some(
              (m) => m.kind === 'delete' && m.key.value === 'authority\0actor\0member-a'
            )
          ) {
            assert.equal(members.length, 2041);
            const keys = new Set(batch.mutations.map((m) => m.key.value));
            for (const condition of batch.conditions) {
              if (condition.kind === 'sumAtMost')
                for (const key of condition.keys) keys.add(key.value);
              else keys.add(condition.key.value);
            }
            assert.ok(keys.has('authority-isolation-revision'));
            assert.equal(keys.size, 2048);
          }
          return write(batch, signal);
        };
      }
      if (scenario === 'dead' || scenario === 'staleRoute' || scenario === 'batchFits') {
        const recreated = await store.reserve(next);
        assert.equal(recreated.kind, 'reserved');
        if (recreated.kind !== 'reserved') return;
        assert.ok(recreated.creating.objectGeneration > committed.ready.objectGeneration);
        assert.ok((await versions()).slice(1).every((version) => version === 'missing'));
        assert.equal(await memberRow(), 'found');
        if (backend === 'provider') {
          const capacity = await provider.read(capacityCounterKey('node-a', 'actors', 'active'));
          assert.equal(capacity.kind, scenario === 'staleRoute' ? 'missing' : 'found');
          if (capacity.kind === 'found')
            assert.equal(Buffer.from(capacity.value.bytes).toString(), '0');
        }
        // A released member is Missing: its next creation starts a new incarnation.
        const again = await store.reserve({
          key: { kind: 'actor', globalId: 'member-a' },
          intent: {
            stableType: 'player',
            requestBytes: Buffer.alloc(10, 3)
          },
          target: placement(live),
          creatingPayload: actorAuthorityPayload('member-a', placement(live), 'creating'),
          capacity: { actors: 1, spots: 0 }
        });
        assert.equal(again.kind, 'reserved');
        if (again.kind === 'reserved' && members.length > 0)
          assert.ok(again.creating.objectGeneration > committed.ready.objectGeneration);
        return;
      }
      await assert.rejects(
        store.reserve(next),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
      );
      assert.deepEqual(await versions(), before);
      assert.equal(await memberRow(), 'found');
    });
  }
}

for (const backend of ['provider', 'memory'] as const) {
  for (const scenario of [
    'expired',
    'live',
    'liveDescriptorGone',
    'recreate',
    'snapshot',
    'typeMismatch',
    'race',
    'relocation',
    'relocationRecreate',
    ...(backend === 'provider' ? (['capacityRace', 'capacityCorrupt'] as const) : [])
  ] as const) {
    test(`ended Active Actor recreation: ${backend} ${scenario}`, async (t) => {
      let monotonicMs = 0;
      t.mock.method(performance, 'now', () => monotonicMs);
      class ReclaimFactory {
        async create(context: ZLinkActorContext) {
          return { context };
        }
      }
      const registration = createFrameworkOptions((options) => {
        options
          .addRouteMesh('reclaim-target')
          .listen('tcp://127.0.0.1:0')
          .objects()
          .server()
          .addActorFactory('player', ReclaimFactory, (factory) => factory.disableRelocation());
      });
      const policy = (registration.spotNodes as Readonly<Record<string, ZLinkSpotNodeOptions>>)[
        'reclaim-target'
      ].actorFactoryRegistrations!['player'].relocation.kind;
      let now = new Date(100);
      const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
      const store =
        backend === 'provider'
          ? new ZLinkLocationStoreRepository(provider, () => now)
          : new ZLinkInMemoryLocationRepository(() => now);
      const old = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
      await store.removeMeshNode(
        { meshName: 'mesh', rid: 'node-a' },
        target('node-a', 'owner-a').owner
      );
      await store.updateMeshNode(
        {
          ...old,
          objectCapabilities: [
            {
              objectKind: 'actor',
              stableType: 'player',
              policy: 'disabled',
              hasSnapshotAdapter: false,
              entryAccepted: false,
              limit: 0
            }
          ]
        },
        ZLinkLocationWriteIntent.NewClaim
      );
      const baseRequest = reserveRequest(`reclaim-${scenario}`, target('node-a', 'owner-a'));
      const request = {
        ...baseRequest,
        key: { ...baseRequest.key, kind: 'actor' as const },
        intent: { ...baseRequest.intent, stableType: 'player' },
        creatingPayload: actorAuthorityPayload(
          baseRequest.key.globalId,
          baseRequest.target,
          'creating'
        ),
        capacity: { actors: 1, spots: 0 }
      };
      const first = await store.reserve(request);
      assert.equal(first.kind, 'reserved');
      if (first.kind !== 'reserved') throw new Error('reservation missing');
      const ready = actorAuthorityPayload(request.key.globalId, request.target, 'ready');
      const readyPayload =
        scenario === 'relocation' || scenario === 'relocationRecreate'
          ? new CanonicalRelocationAuthorityFixture().publish(ready, {
              reference: 'reclaim-relocation',
              checksumCrc32c: 0,
              aggregateId: '00000000-0000-0000-0000-000000000001',
              aggregateGeneration: 1n,
              targetOwnerId: 'reclaim-target',
              targetOwnerLeaseGeneration: 1n
            })
          : ready;
      const completed = await store.completeCreation({
        key: request.key,
        target: request.target,
        reservationId: first.reservationId,
        expectedStoreVersion: first.creating.storeVersion.value,
        completion: {
          kind: 'created',
          readyPayload,
          terminal: {
            operation: {
              sourceNodeRid: 'node-a',
              sourceNodeGeneration: 1n,
              operationId: { high: 1n, low: 1n }
            },
            terminalEnvelope: Buffer.from('old-terminal'),
            operationDeadline: new Date(Date.now() + 60_000)
          }
        }
      });
      assert.equal(completed.kind, 'created');
      if (scenario === 'liveDescriptorGone')
        await store.removeMeshNode({ meshName: 'mesh', rid: 'node-a' }, old);
      if (scenario !== 'live' && scenario !== 'liveDescriptorGone') now = new Date(61_000);
      const replacement = await writeTargetDescriptor(store, 'owner-b', 'node-b', 60_000);
      await store.removeMeshNode({ meshName: 'mesh', rid: 'node-b' }, replacement);
      await store.updateMeshNode(
        {
          ...replacement,
          objectCapabilities: [
            {
              objectKind: 'actor',
              stableType: 'player',
              policy:
                scenario === 'recreate' || scenario === 'relocationRecreate'
                  ? 'recreate'
                  : scenario === 'snapshot'
                    ? 'snapshot'
                    : policy,
              hasSnapshotAdapter: scenario === 'snapshot',
              entryAccepted: false,
              limit: 0
            }
          ]
        },
        ZLinkLocationWriteIntent.NewClaim
      );
      const next = {
        ...request,
        target: {
          ...target('node-b', 'owner-b'),
          nodeLifecycleGeneration: 1n,
          owner: { ownerId: replacement.ownerId, leaseGeneration: replacement.leaseGeneration }
        },
        intent: {
          ...request.intent,
          stableType: scenario === 'typeMismatch' ? 'different' : 'player'
        }
      };
      if (
        ['expired', 'recreate', 'snapshot', 'race', 'capacityRace', 'capacityCorrupt'].includes(
          scenario
        )
      ) {
        await assert.rejects(
          store.reserve(next),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
        );
        monotonicMs = 35_000;
        now = new Date(61_000 + 35_000);
      }
      if (scenario === 'relocation' || scenario === 'relocationRecreate') {
        // Location runtime §6.1: an invalid lease with excluded relocation authority is Unavailable.
        await assert.rejects(
          store.reserve(next),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
        );
        const retained = await store.readAuthority(
          encodeAuthorityKey('actor', request.key.globalId)
        );
        assert.equal(retained.kind, 'snapshot');
        if (retained.kind !== 'snapshot') throw new Error('authority missing');
        assert.equal(retained.objectGeneration, first.creating.objectGeneration);
        assert.deepEqual(retained.payload, readyPayload);
      } else if (scenario === 'capacityCorrupt') {
        const key = capacityCounterKey('node-a', 'actors', 'active');
        const read = await provider.read(key);
        assert.equal(read.kind, 'found');
        if (read.kind !== 'found') throw new Error('capacity missing');
        const write = await provider.write({
          conditions: [{ kind: 'version', key, expected: read.value.version }],
          mutations: [{ kind: 'put', key, bytes: Buffer.from('0') }]
        });
        assert.equal(write.kind, 'applied');
        await assert.rejects(
          store.reserve(next),
          (error: unknown) =>
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.DataLost
        );
        const current = await store.readAuthority(
          encodeAuthorityKey('actor', request.key.globalId)
        );
        assert.equal(current.kind, 'snapshot');
        if (current.kind === 'snapshot') {
          assert.equal(current.objectGeneration, first.creating.objectGeneration);
          assert.deepEqual(current.payload, completed.ready.payload);
        }
      } else if (scenario === 'capacityRace') {
        const activeKey = capacityCounterKey('node-a', 'actors', 'active');
        const write = provider.write.bind(provider);
        let winner: Awaited<ReturnType<typeof store.reserve>> | undefined;
        provider.write = async (request, signal) => {
          if (
            request.mutations.some(
              (mutation) =>
                mutation.kind === 'add' &&
                mutation.key.value === activeKey.value &&
                mutation.delta < 0n
            )
          ) {
            provider.write = write;
            winner = await store.reserve(next);
          }
          return write(request, signal);
        };
        const loser = await store.reserve(next);
        assert.equal(winner?.kind, 'reserved');
        assert.equal(loser.kind, 'conflict');
      } else if (scenario === 'race') {
        const results = await Promise.all([store.reserve(next), store.reserve(next)]);
        assert.equal(results.filter((result) => result.kind === 'reserved').length, 1);
      } else {
        const result = await store.reserve(next);
        assert.equal(
          result.kind,
          scenario === 'live' || scenario === 'liveDescriptorGone'
            ? 'alreadyExists'
            : scenario === 'typeMismatch'
              ? 'typeMismatch'
              : 'reserved'
        );
        if (result.kind === 'reserved') {
          assert.ok(result.creating.objectGeneration > first.creating.objectGeneration);
          assert.deepEqual(result.creating.payload, request.creatingPayload);
          if (backend === 'provider') {
            const capacity = await provider.read(capacityCounterKey('node-a', 'actors', 'active'));
            assert.equal(capacity.kind, 'found');
            if (capacity.kind === 'found')
              assert.equal(Buffer.from(capacity.value.bytes).toString(), '0');
          }
        }
      }
    });
  }
}

for (const backend of ['provider', 'memory'] as const) {
  test(`steady Ready release waits for the isolation timeout after an invalid owner read: ${backend}`, async () => {
    let now = new Date(100);
    let monotonicMs = 0;
    const marginMs = 10_000;
    const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
    const store =
      backend === 'provider'
        ? new ZLinkLocationStoreRepository(
            provider,
            () => now,
            undefined,
            () => monotonicMs,
            marginMs
          )
        : new ZLinkInMemoryLocationRepository(
            () => now,
            () => monotonicMs,
            marginMs
          );
    const oldDescriptor = await writeTargetDescriptor(store, 'owner-a', 'node-a', 100);
    const oldTarget = {
      meshName: oldDescriptor.meshName,
      nodeRid: oldDescriptor.rid,
      nodeLifecycleGeneration: oldDescriptor.lifecycleGeneration,
      owner: owner(oldDescriptor.ownerId, oldDescriptor.leaseGeneration)
    };
    const ready = await createActive(store, 'release-delay', oldTarget);

    now = new Date(201);
    const newDescriptor = await writeTargetDescriptor(store, 'owner-b', 'node-b', 60_000);
    const request = {
      ...reserveRequest('release-delay', {
        meshName: newDescriptor.meshName,
        nodeRid: newDescriptor.rid,
        nodeLifecycleGeneration: newDescriptor.lifecycleGeneration,
        owner: owner(newDescriptor.ownerId, newDescriptor.leaseGeneration)
      })
    };
    const key = encodeAuthorityKey('user_spot', 'release-delay');
    const expectUnavailable = async (observer: typeof store) => {
      await assert.rejects(
        observer.reserve(request),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
      );
      const retained = await observer.readAuthority(key);
      assert.equal(retained.kind, 'snapshot');
      if (retained.kind === 'snapshot') {
        assert.equal(retained.storeVersion.value, ready.storeVersion.value);
      }
    };

    await expectUnavailable(store);
    monotonicMs = 39_999;
    now = new Date(201 + 39_999);
    await expectUnavailable(store);

    let observer = store;
    if (backend === 'provider') {
      monotonicMs = 0;
      now = new Date(201);
      observer = new ZLinkLocationStoreRepository(
        provider,
        () => now,
        undefined,
        () => monotonicMs,
        marginMs
      ) as typeof store;
      assert.equal((await observer.claimOwnerLease('restarted', 60_000)).kind, 'claimed');
      await expectUnavailable(observer);
    }
    monotonicMs = 40_000;
    now = new Date(201 + 40_000);
    assert.equal((await observer.reserve(request)).kind, 'reserved');
  });
}

function capacityCounterKey(nodeRid: string, dimension: string, state: 'active' | 'pending') {
  return storeKey(
    `zlink:v12:capacity\0mesh\0${Buffer.from(nodeRid).toString('hex')}\0${dimension}\0${state}`
  );
}

test('a Missing authority row retains the previous owner token release delay', async (t) => {
  let now = new Date(100);
  let monotonicMs = 0;
  t.mock.method(performance, 'now', () => monotonicMs);
  const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
  const store = new ZLinkLocationStoreRepository(provider, () => now);
  const oldDescriptor = await writeTargetDescriptor(
    store,
    'missing-old',
    'missing-old-node',
    100,
    2
  );
  const oldTarget = {
    meshName: oldDescriptor.meshName,
    nodeRid: oldDescriptor.rid,
    nodeLifecycleGeneration: oldDescriptor.lifecycleGeneration,
    owner: owner(oldDescriptor.ownerId, oldDescriptor.leaseGeneration)
  };
  await createActive(store, 'missing-release', oldTarget);
  await createActive(store, 'missing-release-other', oldTarget);
  now = new Date(201);
  const newDescriptor = await writeTargetDescriptor(
    store,
    'missing-new',
    'missing-new-node',
    60_000,
    2
  );
  const request = {
    ...reserveRequest('missing-release', {
      meshName: newDescriptor.meshName,
      nodeRid: newDescriptor.rid,
      nodeLifecycleGeneration: newDescriptor.lifecycleGeneration,
      owner: owner(newDescriptor.ownerId, newDescriptor.leaseGeneration)
    })
  };
  await assert.rejects(
    store.reserve(request),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );

  const rowKey = storeKey(opaqueRecordPreimage('authority', 'spot', 'missing-release'));
  const row = await provider.read(rowKey);
  assert.equal(row.kind, 'found');
  if (row.kind !== 'found') throw new Error('authority missing before external deletion');
  assert.equal(
    (
      await provider.write({
        conditions: [{ kind: 'version', key: rowKey, expected: row.value.version }],
        mutations: [{ kind: 'delete', key: rowKey }]
      })
    ).kind,
    'applied'
  );
  assert.equal(
    (await store.readAuthority(encodeAuthorityKey('user_spot', 'missing-release'))).kind,
    'missing'
  );

  const replacement = await store.reserve(request);
  assert.equal(replacement.kind, 'reserved');

  // The other object of the same token waits from the first observation, not from its own.
  monotonicMs = 35_000;
  now = new Date(201 + 35_000);
  assert.equal(
    (await store.reserve(reserveRequest('missing-release-other', request.target))).kind,
    'reserved'
  );
});

for (const backend of ['provider', 'memory'] as const) {
  test(`Fixed RID claim waits for the isolation timeout after an invalid owner read: ${backend}`, async (t) => {
    let now = new Date(100);
    let monotonicMs = 0;
    t.mock.method(performance, 'now', () => monotonicMs);
    const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
    const store =
      backend === 'provider'
        ? new ZLinkLocationStoreRepository(provider, () => now)
        : new ZLinkInMemoryLocationRepository(() => now);
    const oldDescriptor = await writeTargetDescriptor(store, 'fixed-old', 'fixed-rid', 100);
    now = new Date(201);
    const nextOwner = await store.claimOwnerLease('fixed-next', 60_000);
    assert.equal(nextOwner.kind, 'claimed');
    if (nextOwner.kind !== 'claimed') throw new Error('new owner lease claim failed');
    const replacement = {
      ...oldDescriptor,
      lifecycleGeneration: 2n,
      descriptorRevision: 1n,
      endpoint: 'tcp://fixed-rid-next',
      ownerId: nextOwner.token.ownerId,
      leaseGeneration: nextOwner.token.leaseGeneration,
      updatedAt: now
    };
    const expectUnavailable = async () =>
      await assert.rejects(
        store.updateMeshNode(replacement, ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
      );
    const assertPreviousDescriptorRetained = async () => {
      const descriptors = await store.listMeshNodes('mesh');
      assert.equal(descriptors.items.length, 1);
      assert.equal(descriptors.items[0]?.ownerId, oldDescriptor.ownerId);
      assert.equal(descriptors.items[0]?.lifecycleGeneration, oldDescriptor.lifecycleGeneration);
    };

    await expectUnavailable();
    await assertPreviousDescriptorRetained();
    monotonicMs = 34_999;
    now = new Date(201 + 34_999);
    await expectUnavailable();
    await assertPreviousDescriptorRetained();
    monotonicMs = 35_000;
    now = new Date(201 + 35_000);
    assert.equal(
      (await store.updateMeshNode(replacement, ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim))
        .status,
      ZLinkLocationWriteStatus.Stored
    );

    const liveOwner = await store.claimOwnerLease('fixed-live', 60_000);
    assert.equal(liveOwner.kind, 'claimed');
    if (liveOwner.kind !== 'claimed') throw new Error('live owner lease claim failed');
    const conflicting = {
      ...replacement,
      lifecycleGeneration: 3n,
      ownerId: liveOwner.token.ownerId,
      leaseGeneration: liveOwner.token.leaseGeneration,
      endpoint: 'tcp://fixed-rid-live'
    };
    assert.equal(
      (await store.updateMeshNode(conflicting, ZLinkLocationWriteIntent.NewClaim)).status,
      ZLinkLocationWriteStatus.RejectedConflict
    );
  });
}

for (const backend of ['provider', 'memory'] as const) {
  test(`Fixed RID lease recovery reclaims immediately for the same owner lifecycle: ${backend}`, async (t) => {
    let now = new Date(100);
    let monotonicMs = 0;
    t.mock.method(performance, 'now', () => monotonicMs);
    const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
    const store =
      backend === 'provider'
        ? new ZLinkLocationStoreRepository(provider, () => now)
        : new ZLinkInMemoryLocationRepository(() => now);
    const oldDescriptor = await writeTargetDescriptor(
      store,
      'fixed-recovering',
      'fixed-recovering-rid',
      100
    );
    now = new Date(201);
    const recoveredOwner = await store.claimOwnerLease(oldDescriptor.ownerId, 60_000);
    assert.equal(recoveredOwner.kind, 'claimed');
    if (recoveredOwner.kind !== 'claimed') throw new Error('recovered owner lease claim failed');
    const replacement = {
      ...oldDescriptor,
      descriptorRevision: 2n,
      leaseGeneration: recoveredOwner.token.leaseGeneration,
      updatedAt: now
    };

    assert.equal(
      (await store.updateMeshNode(replacement, ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim))
        .status,
      ZLinkLocationWriteStatus.Stored
    );
    assert.equal(
      (await store.listMeshNodes('mesh')).items[0]?.leaseGeneration,
      recoveredOwner.token.leaseGeneration
    );
  });

  test(`automatic RID NewClaim remains immediate after an invalid owner: ${backend}`, async (t) => {
    let now = new Date(100);
    let monotonicMs = 0;
    t.mock.method(performance, 'now', () => monotonicMs);
    const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
    const store =
      backend === 'provider'
        ? new ZLinkLocationStoreRepository(provider, () => now)
        : new ZLinkInMemoryLocationRepository(() => now);
    const oldDescriptor = await writeTargetDescriptor(store, 'automatic-old', 'automatic-rid', 100);
    now = new Date(201);
    const nextOwner = await store.claimOwnerLease('automatic-next', 60_000);
    assert.equal(nextOwner.kind, 'claimed');
    if (nextOwner.kind !== 'claimed') throw new Error('automatic owner lease claim failed');
    const replacement = {
      ...oldDescriptor,
      lifecycleGeneration: 2n,
      descriptorRevision: 1n,
      endpoint: 'tcp://automatic-rid-next',
      ownerId: nextOwner.token.ownerId,
      leaseGeneration: nextOwner.token.leaseGeneration,
      updatedAt: now
    };

    assert.equal(
      (await store.updateMeshNode(replacement, ZLinkLocationWriteIntent.NewClaim)).status,
      ZLinkLocationWriteStatus.Stored
    );
  });
}

test('an earlier live lease callback cannot clear a later invalid observation', async () => {
  let now = new Date(100);
  let monotonicMs = 0;
  const marginMs = 10_000;
  const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
  const store = new ZLinkLocationStoreRepository(
    provider,
    () => now,
    undefined,
    () => monotonicMs,
    marginMs
  );
  const oldDescriptor = await writeTargetDescriptor(store, 'race-old', 'race-old-node', 100);
  const oldTarget = {
    meshName: oldDescriptor.meshName,
    nodeRid: oldDescriptor.rid,
    nodeLifecycleGeneration: oldDescriptor.lifecycleGeneration,
    owner: owner(oldDescriptor.ownerId, oldDescriptor.leaseGeneration)
  };
  await createActive(store, 'lease-callback-race', oldTarget);
  const leaseKey = storeKey(opaqueRecordPreimage('owner-lease', oldDescriptor.ownerId));
  const originalRead = provider.read.bind(provider);
  const liveLeaseRead = await originalRead(leaseKey);
  assert.equal(liveLeaseRead.kind, 'found');
  if (liveLeaseRead.kind !== 'found') throw new Error('owner lease missing');
  const newDescriptor = await writeTargetDescriptor(store, 'race-new', 'race-new-node', 60_000);
  const request = {
    ...reserveRequest('lease-callback-race', {
      meshName: newDescriptor.meshName,
      nodeRid: newDescriptor.rid,
      nodeLifecycleGeneration: newDescriptor.lifecycleGeneration,
      owner: owner(newDescriptor.ownerId, newDescriptor.leaseGeneration)
    })
  };
  const descriptorKey = opaqueRecordPreimage(
    'mesh-node',
    'mesh',
    Buffer.from('race-old-node').toString('hex')
  );
  let staleLeaseReadPending = true;
  let descriptorReadPending = true;
  let signalDescriptorEntered!: () => void;
  const descriptorEntered = new Promise<void>((resolve) => {
    signalDescriptorEntered = resolve;
  });
  let releaseDescriptor!: () => void;
  const descriptorGate = new Promise<void>((resolve) => {
    releaseDescriptor = resolve;
  });
  provider.read = async (key, signal) => {
    if (staleLeaseReadPending && key.value === leaseKey.value) {
      staleLeaseReadPending = false;
      return liveLeaseRead;
    }
    const result = await originalRead(key, signal);
    if (descriptorReadPending && key.value === descriptorKey) {
      descriptorReadPending = false;
      signalDescriptorEntered();
      await descriptorGate;
    }
    return result;
  };

  now = new Date(201);
  monotonicMs = 9_000;
  const liveAttempt = store.reserve(request);
  await descriptorEntered;
  monotonicMs = 10_000;
  await assert.rejects(
    store.reserve(request),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  monotonicMs = 12_000;
  releaseDescriptor();
  assert.equal((await liveAttempt).kind, 'alreadyExists');

  // The wait counts from the first invalid observation at 10_000.
  monotonicMs = 50_000;
  now = new Date(201 + 40_000);
  assert.equal((await store.reserve(request)).kind, 'reserved');
});

test('deferred Spot scan and release write preserve a different owner token t0', async () => {
  let now = new Date(100);
  let monotonicMs = 0;
  const marginMs = 10_000;
  const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
  const store = new ZLinkLocationStoreRepository(
    provider,
    () => now,
    undefined,
    () => monotonicMs,
    marginMs
  );
  const oldDescriptor = await writeTargetDescriptor(
    store,
    'generation-old',
    'generation-old-node',
    100
  );
  const oldTarget = {
    meshName: oldDescriptor.meshName,
    nodeRid: oldDescriptor.rid,
    nodeLifecycleGeneration: oldDescriptor.lifecycleGeneration,
    owner: owner(oldDescriptor.ownerId, oldDescriptor.leaseGeneration)
  };
  await createActive(store, 'same-spot-generation', oldTarget);
  const newDescriptor = await writeTargetDescriptor(
    store,
    'generation-new',
    'generation-new-node',
    600_000,
    2
  );
  const request = {
    ...reserveRequest('same-spot-generation', {
      meshName: newDescriptor.meshName,
      nodeRid: newDescriptor.rid,
      nodeLifecycleGeneration: newDescriptor.lifecycleGeneration,
      owner: owner(newDescriptor.ownerId, newDescriptor.leaseGeneration)
    })
  };
  const other = await endedSpotRequest(store, 'other-owner', request.target);
  const scanStarted = createDeferred<void>();
  const finishScan = createDeferred<void>();
  const originalScan = provider.scan.bind(provider);
  let delayScan = true;
  provider.scan = async (query, signal) => {
    if (delayScan) {
      delayScan = false;
      scanStarted.resolve();
      await finishScan.promise;
    }
    return originalScan(query, signal);
  };

  now = new Date(201);
  const firstAttempt = store.reserve(request);
  await scanStarted.promise;
  await assertReleaseWaits(store, other);
  monotonicMs = 5_000;
  now = new Date(201 + 5_000);
  finishScan.resolve();
  await assert.rejects(
    firstAttempt,
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  monotonicMs = 39_999;
  now = new Date(201 + 39_999);
  await assertReleaseWaits(store, other);

  const spotRowKey = storeKey(opaqueRecordPreimage('authority', 'spot', 'same-spot-generation'));
  const writeStarted = createDeferred<void>();
  const finishWrite = createDeferred<void>();
  const originalWrite = provider.write.bind(provider);
  let delayReleaseWrite = true;
  provider.write = async (write, signal) => {
    if (
      delayReleaseWrite &&
      write.mutations.some(
        (mutation) => mutation.kind === 'delete' && mutation.key.value === spotRowKey.value
      )
    ) {
      delayReleaseWrite = false;
      writeStarted.resolve();
      await finishWrite.promise;
    }
    return originalWrite(write, signal);
  };
  monotonicMs = 40_000;
  now = new Date(201 + 40_000);
  const releaseAttempt = store.reserve(request);
  await writeStarted.promise;
  assert.equal((await store.reserve(other)).kind, 'reserved');
  finishWrite.resolve();
  assert.equal((await releaseAttempt).kind, 'reserved');
});

test('a completed member release preserves a newer token observation made after the batch applies', async () => {
  let now = new Date(100);
  let monotonicMs = 0;
  const marginMs = 10_000;
  const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
  const store = new ZLinkLocationStoreRepository(
    provider,
    () => now,
    undefined,
    () => monotonicMs,
    marginMs
  );
  const oldDescriptor = await writeActorTargetDescriptor(
    store,
    'member-old-owner',
    'member-old-node',
    100
  );
  const oldTarget = {
    meshName: 'mesh',
    nodeRid: oldDescriptor.rid,
    nodeLifecycleGeneration: oldDescriptor.lifecycleGeneration,
    owner: owner(oldDescriptor.ownerId, oldDescriptor.leaseGeneration)
  };
  const spotId = 'deferred-member-release';
  const readySpot = await createActive(store, spotId, oldTarget);
  await createReadyMember(
    store,
    'member-after-release',
    spotId,
    readySpot.objectGeneration,
    oldTarget
  );
  const newDescriptor = await writeTargetDescriptor(
    store,
    'member-new-owner',
    'member-new-node',
    600_000,
    2
  );
  const request = {
    ...reserveRequest(spotId, {
      meshName: 'mesh',
      nodeRid: newDescriptor.rid,
      nodeLifecycleGeneration: newDescriptor.lifecycleGeneration,
      owner: owner(newDescriptor.ownerId, newDescriptor.leaseGeneration)
    })
  };
  const other = await endedSpotRequest(store, 'other-owner', request.target);
  const spotRowKey = storeKey(opaqueRecordPreimage('authority', 'spot', spotId));
  const memberRowKey = storeKey(opaqueRecordPreimage('authority', 'actor', 'member-after-release'));
  const writeApplied = createDeferred<void>();
  const finishWrite = createDeferred<void>();
  const originalWrite = provider.write.bind(provider);
  let holdAppliedBatch = true;
  provider.write = async (write, signal) => {
    const result = await originalWrite(write, signal);
    if (
      holdAppliedBatch &&
      result.kind === 'applied' &&
      write.mutations.some(
        (mutation) => mutation.kind === 'delete' && mutation.key.value === spotRowKey.value
      ) &&
      write.mutations.some(
        (mutation) => mutation.kind === 'delete' && mutation.key.value === memberRowKey.value
      )
    ) {
      holdAppliedBatch = false;
      writeApplied.resolve();
      await finishWrite.promise;
    }
    return result;
  };

  now = new Date(201);
  await assert.rejects(
    store.reserve(request),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  monotonicMs = 40_000;
  now = new Date(201 + 40_000);
  const releaseAttempt = store.reserve(request);
  await writeApplied.promise;
  monotonicMs = 41_000;
  now = new Date(201 + 41_000);
  await assertReleaseWaits(store, other);
  finishWrite.resolve();
  assert.equal((await releaseAttempt).kind, 'reserved');

  monotonicMs = 80_999;
  now = new Date(201 + 80_999);
  await assertReleaseWaits(store, other);
  monotonicMs = 81_000;
  now = new Date(201 + 81_000);
  assert.equal((await store.reserve(other)).kind, 'reserved');
});

test('a delayed Missing authority read preserves a newer token observation', async () => {
  let now = new Date(100);
  let monotonicMs = 0;
  const marginMs = 10_000;
  const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
  const store = new ZLinkLocationStoreRepository(
    provider,
    () => now,
    undefined,
    () => monotonicMs,
    marginMs
  );
  const key = encodeAuthorityKey('actor', 'delayed-missing-authority');
  const newDescriptor = await writeTargetDescriptor(
    store,
    'missing-read-owner',
    'missing-read-node',
    600_000
  );
  const other = await endedSpotRequest(store, 'other-owner', {
    meshName: 'mesh',
    nodeRid: newDescriptor.rid,
    nodeLifecycleGeneration: newDescriptor.lifecycleGeneration,
    owner: owner(newDescriptor.ownerId, newDescriptor.leaseGeneration)
  });
  now = new Date(201);

  const missingReadStarted = createDeferred<void>();
  const finishMissingRead = createDeferred<void>();
  const originalRead = provider.read.bind(provider);
  const rowKey = storeKey(opaqueRecordPreimage('authority', 'actor', 'delayed-missing-authority'));
  let holdMissingRead = true;
  provider.read = async (readKey, signal) => {
    const result = await originalRead(readKey, signal);
    if (holdMissingRead && readKey.value === rowKey.value && result.kind === 'missing') {
      holdMissingRead = false;
      missingReadStarted.resolve();
      await finishMissingRead.promise;
    }
    return result;
  };

  const missingAttempt = store.readAuthority(key);
  await missingReadStarted.promise;
  monotonicMs = 1_000;
  now = new Date(201 + 1_000);
  await assertReleaseWaits(store, other);
  finishMissingRead.resolve();
  assert.equal((await missingAttempt).kind, 'missing');

  monotonicMs = 40_999;
  now = new Date(201 + 40_999);
  await assertReleaseWaits(store, other);
  monotonicMs = 41_000;
  now = new Date(201 + 41_000);
  assert.equal((await store.reserve(other)).kind, 'reserved');
});

for (const scenario of ['live', 'expired', 'missingCapacity', 'underflow'] as const) {
  test(`ended reservation release preserves Store invariants: ${scenario}`, async () => {
    let now = new Date(100);
    const provider = createEmptyInMemoryLocationStoreForTesting(() => now);
    const store = new ZLinkLocationStoreRepository(provider, () => now);
    await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
    const request = reserveRequest(`release-${scenario}`, target('node-a', 'owner-a'));
    const first = await store.reserve(request);
    assert.equal(first.kind, 'reserved');
    if (first.kind !== 'reserved') throw new Error('reservation missing');
    const capacityKey = capacityCounterKey('node-a', 'spots', 'pending');
    if (scenario === 'missingCapacity' || scenario === 'underflow') {
      await provider.write({
        conditions: [],
        mutations: [
          scenario === 'missingCapacity'
            ? { kind: 'delete', key: capacityKey }
            : {
                kind: 'put',
                key: capacityKey,
                bytes: Buffer.from('0')
              }
        ]
      });
    }
    if (scenario !== 'live') now = new Date(61_000);
    const key = encodeAuthorityKey('user_spot', request.key.globalId);
    if (scenario === 'underflow' || scenario === 'missingCapacity') {
      const capacityBefore = await provider.read(capacityKey);
      assert.equal(capacityBefore.kind, scenario === 'underflow' ? 'found' : 'missing');
      await assert.rejects(store.releaseEndedReservation(key, first.creating.storeVersion.value), {
        kind: ZLinkFrameworkErrorKind.DataLost
      });
      const capacityAfter = await provider.read(capacityKey);
      assert.deepEqual(capacityAfter, capacityBefore);
      if (capacityBefore.kind === 'found' && capacityAfter.kind === 'found') {
        assert.equal(capacityBefore.value.version.value, capacityAfter.value.version.value);
        assert.deepEqual(capacityBefore.value.bytes, capacityAfter.value.bytes);
      }
      const current = await store.readAuthority(key);
      assert.equal(current.kind, 'snapshot');
      if (current.kind === 'snapshot')
        assert.equal(current.storeVersion.value, first.creating.storeVersion.value);
    } else {
      assert.equal(
        await store.releaseEndedReservation(key, first.creating.storeVersion.value),
        scenario !== 'live'
      );
      if (scenario === 'live')
        assert.equal(
          (
            await store.commit({
              key: request.key,
              target: request.target,
              reservationId: first.reservationId,
              expectedStoreVersion: first.creating.storeVersion.value,
              readyPayload: userSpotAuthorityPayload(request.key.globalId, request.target, 'ready')
            })
          ).kind,
          'committed'
        );
      else {
        assert.equal((await store.readAuthority(key)).kind, 'missing');
        assert.equal(
          (
            await store.commit({
              key: request.key,
              target: request.target,
              reservationId: first.reservationId,
              expectedStoreVersion: first.creating.storeVersion.value,
              readyPayload: userSpotAuthorityPayload(request.key.globalId, request.target, 'ready')
            })
          ).kind,
          'stale'
        );
      }
    }
  });
}

test('a late Commit wins against reservation release only by winning the Store batch', async (t) => {
  const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
  const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
  const descriptor = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
  const request = reserveRequest('release-race', target('node-a', 'owner-a'));
  const first = await store.reserve(request);
  if (first.kind !== 'reserved') throw new Error('reservation missing');
  await store.removeMeshNode({ meshName: 'mesh', rid: 'node-a' }, request.target.owner);
  const write = provider.write.bind(provider);
  let committed = false;
  t.mock.method(provider, 'write', async (...args: Parameters<typeof write>) => {
    if (
      !committed &&
      args[0].mutations.some((m) => m.kind === 'delete' && m.key.value.startsWith('authority'))
    ) {
      committed = true;
      await store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
      assert.equal(
        (
          await store.commit({
            key: request.key,
            target: request.target,
            reservationId: first.reservationId,
            expectedStoreVersion: first.creating.storeVersion.value,
            readyPayload: userSpotAuthorityPayload(request.key.globalId, request.target, 'ready')
          })
        ).kind,
        'committed'
      );
    }
    return write(...args);
  });
  assert.equal(
    await store.releaseEndedReservation(
      encodeAuthorityKey('user_spot', request.key.globalId),
      first.creating.storeVersion.value
    ),
    false
  );
  assert.equal(committed, true);
});

async function seedStaleInstanceActivation() {
  const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
  const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
  const initial = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
  await store.removeMeshNode(
    { meshName: 'mesh', rid: 'node-a' },
    target('node-a', 'owner-a').owner
  );
  const descriptor = {
    ...initial,
    objectCapabilities: [
      { ...initial.objectCapabilities[0]!, objectKind: 'instance_spot' as const }
    ],
    populationCapacity: {
      ...initial.populationCapacity,
      spotTypes: [
        { ...initial.populationCapacity.spotTypes[0]!, objectKind: 'instance_spot' as const }
      ]
    }
  };
  await store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NewClaim);
  const request = {
    ...reserveRequest('startup-root', target('node-a', 'owner-a')),
    key: { kind: 'instance_spot' as const, globalId: 'startup-root' },
    intent: { stableType: 'room' },
    capacity: {
      actors: 0,
      spots: 1,
      spotType: { objectKind: 'instance_spot' as const, stableType: 'room', count: 1 }
    },
    creatingPayload: encodeServiceInstanceAuthorityPayload({
      state: 'coldActivating',
      stableType: 'room',
      spotId: 'startup-root',
      ownerId: 'owner-a',
      ownerLeaseGeneration: 1n,
      ownerMeshName: 'mesh',
      ownerNodeRid: 'node-a',
      ownerNodeGeneration: 1n
    })
  };
  assert.equal((await store.reserve(request)).kind, 'reserved');
  await store.removeMeshNode({ meshName: 'mesh', rid: 'node-a' }, request.target.owner);
  await store.updateMeshNode(
    { ...descriptor, lifecycleGeneration: 2n },
    ZLinkLocationWriteIntent.NewClaim
  );
  const sink = {
    status: () => ({ routingId: 'node-a', lifecycleGeneration: 2n, descriptorRevision: 1n }),
    rememberSpotRoute() {},
    forgetSpotRoute() {},
    registerInstanceIntent() {},
    forgetInstanceIntent() {}
  };
  return { provider, store, sink };
}

test('startup releases previous lifecycle Creating and its capacity without a Relocation Store', async () => {
  const { provider, store, sink } = await seedStaleInstanceActivation();
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store,
    creationStore: store,
    meshNodes: new Map([['mesh', sink as never]]),
    pageSize: 100,
    reportError(error) {
      throw error;
    }
  });
  await runtime.start();
  assert.equal(
    (await store.readAuthority(encodeAuthorityKey('instance_spot', 'startup-root'))).kind,
    'missing'
  );
  const capacity = await provider.read(capacityCounterKey('node-a', 'spots', 'pending'));
  if (capacity.kind !== 'found') throw new Error('capacity missing');
  assert.equal(Buffer.from(capacity.value.bytes).toString(), '0');
});

test('provider reclaims Reserved after descriptor lifecycle replacement with a live lease', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
  const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
  const descriptor = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
  const placement = target('node-a', 'owner-a');
  const first = await store.reserve(reserveRequest('ended-lifecycle', placement));
  assert.equal(first.kind, 'reserved');
  await store.removeMeshNode(
    { meshName: descriptor.meshName, rid: descriptor.rid },
    placement.owner
  );
  const replacement = { ...descriptor, lifecycleGeneration: 2n };
  await store.updateMeshNode(replacement, ZLinkLocationWriteIntent.NewClaim);
  const next = await store.reserve(
    reserveRequest('ended-lifecycle', { ...placement, nodeLifecycleGeneration: 2n })
  );
  assert.equal(next.kind, 'reserved');
});

for (const backend of ['provider', 'memory'] as const) {
  test(`owner lease uses exact claim read renew and release fencing: ${backend}`, async () => {
    let now = 100;
    const store =
      backend === 'provider'
        ? new ZLinkLocationStoreRepository(
            createEmptyInMemoryLocationStoreForTesting(() => new Date(now)),
            () => new Date(now)
          )
        : new ZLinkInMemoryLocationRepository(() => new Date(now));
    assert.equal((await store.readOwnerLease('missing-owner')).kind, 'missing');
    assert.deepEqual(await store.renewOwnerLease(owner('missing-owner', 1n), 50), {
      kind: 'stale'
    });
    assert.equal(await store.releaseOwnerLease(owner('missing-owner', 1n)), 'stale');
    const claimed = await store.claimOwnerLease('owner-a', 50);
    assert.equal(claimed.kind, 'claimed');
    if (claimed.kind !== 'claimed') return;
    assert.equal(claimed.token.leaseGeneration, 1n);
    assert.deepEqual(await store.claimOwnerLease('owner-a', 50), { kind: 'conflict' });
    const found = await store.readOwnerLease('owner-a');
    assert.equal(found.kind, 'found');
    assert.deepEqual(await store.renewOwnerLease({ ownerId: 'owner-a', leaseGeneration: 2n }, 50), {
      kind: 'stale'
    });
    const renewed = await store.renewOwnerLease(claimed.token, 50);
    assert.equal(renewed.kind, 'renewed');
    assert.equal(
      await store.releaseOwnerLease({ ownerId: 'owner-a', leaseGeneration: 2n }),
      'stale'
    );
    assert.equal(await store.releaseOwnerLease(claimed.token), 'released');
    now++;
    const reclaimed = await store.claimOwnerLease('owner-a', 50);
    assert.equal(reclaimed.kind, 'claimed');
    if (reclaimed.kind === 'claimed') {
      assert.ok(reclaimed.token.leaseGeneration > claimed.token.leaseGeneration);
      now += 50;
      assert.equal((await store.readOwnerLease('owner-a')).kind, 'missing');
      assert.deepEqual(await store.renewOwnerLease(reclaimed.token, 50), { kind: 'stale' });
      assert.equal(await store.releaseOwnerLease(reclaimed.token), 'stale');
    }
  });
}

for (const operation of [
  'read',
  'reserve',
  'publish',
  'removeAll',
  'abort',
  'abortDescriptorMissing'
] as const) {
  test(`provider owner lease rejects missing expiry before ${operation}`, async () => {
    const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
    const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
    const descriptor = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
    const token = owner(descriptor.ownerId, descriptor.leaseGeneration);
    const request = reserveRequest('malformed-owner-object', {
      ...target('node-a', 'owner-a'),
      owner: token
    });
    const reserved = operation === 'reserve' ? undefined : await store.reserve(request);
    if (reserved !== undefined) assert.equal(reserved.kind, 'reserved');
    if (operation === 'abortDescriptorMissing') {
      assert.equal(
        await store.removeMeshNode({ meshName: 'mesh', rid: 'node-a' }, token),
        ZLinkLocationWriteStatus.Stored
      );
      assert.deepEqual((await store.listMeshNodes('mesh')).items, []);
    }
    const ownerKey = storeKey(opaqueRecordPreimage('owner-lease', token.ownerId));
    const existing = await provider.read(ownerKey);
    if (existing.kind !== 'found') throw new Error('owner lease missing');
    assert.equal(
      (
        await provider.write({
          conditions: [{ kind: 'version', key: ownerKey, expected: existing.value.version }],
          mutations: [{ kind: 'put', key: ownerKey, bytes: existing.value.bytes }]
        })
      ).kind,
      'applied'
    );
    const corrupted = await provider.read(ownerKey);
    if (corrupted.kind !== 'found') throw new Error('owner lease missing');
    assert.equal(corrupted.value.expiresAt, undefined);
    const authorityKey = encodeAuthorityKey(request.key.kind, request.key.globalId);
    const authorityBefore = await store.readAuthority(authorityKey);
    const capacityKey = capacityCounterKey('node-a', 'spots', 'pending');
    const capacityBefore = await provider.read(capacityKey);
    const write = provider.write.bind(provider);
    let writes = 0;
    provider.write = async (...args: Parameters<typeof write>) => {
      writes++;
      return write(...args);
    };
    await assert.rejects(async () => {
      switch (operation) {
        case 'read':
          return store.readOwnerLease(token.ownerId);
        case 'reserve':
          return store.reserve(request);
        case 'publish':
          return store.updateMeshNode(
            { ...descriptor, descriptorRevision: 2n },
            ZLinkLocationWriteIntent.Renew
          );
        case 'removeAll':
          return store.removeAllByOwner(token);
        case 'abort':
        case 'abortDescriptorMissing':
          if (reserved?.kind !== 'reserved') throw new Error('reservation missing');
          return store.abort({
            key: request.key,
            target: request.target,
            reservationId: reserved.reservationId,
            expectedStoreVersion: reserved.creating.storeVersion.value
          });
      }
    }, /owner lease record is invalid/i);
    assert.equal(writes, 0);
    assert.deepEqual(await provider.read(ownerKey), corrupted);
    assert.deepEqual(await store.readAuthority(authorityKey), authorityBefore);
    assert.deepEqual(await provider.read(capacityKey), capacityBefore);
  });
}

test('User Spot target selection excludes an expired descriptor owner and continues with the live owner', async () => {
  let now = 100;
  const store = new ZLinkInMemoryLocationRepository(() => new Date(now));
  await writeTargetDescriptor(store, 'owner-expired', 'node-expired', 50);
  now += 50;
  await writeTargetDescriptor(store, 'owner-live', 'node-live', 50);

  const result = await createThroughLiveDescriptor(store, 'expired-owner-room');

  assert.equal(String(result.spot.nodeRid), 'node-live');
});

test('User Spot target selection maps a Found owner lease without expiry to InternalFailure', async () => {
  const store = new ZLinkInMemoryLocationRepository(() => new Date(100));
  await writeTargetDescriptor(store, 'owner-corrupt', 'node-corrupt', 50);
  const corruptLeaseStore = {
    async readOwnerLease(ownerId: string, signal?: AbortSignal) {
      const found = await store.readOwnerLease(ownerId, signal);
      assert.equal(found.kind, 'found');
      return { ...found, leaseExpiresAt: undefined };
    }
  };

  await assert.rejects(
    () =>
      createThroughLiveDescriptor(
        store,
        'corrupt-owner-room',
        corruptLeaseStore as unknown as ZLinkOwnerLeaseStore
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InternalFailure &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.RequestFailed
  );
});

test('generic reservation is the only Missing to Pending to Active path', async () => {
  const live = new Set(['mesh:node-a:1:owner-a:1']);
  const store = authority(live);
  const reserved = await store.reserve(reserveRequest('room', target('node-a', 'owner-a')));
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') return;
  assert.equal(reserved.creating.allocation.state, 'reserved');
  assert.equal(reserved.creating.allocation.stableType, 'room');
  assert.equal(reserved.creating.ownerId, 'owner-a');
  assert.deepEqual(reserved.creating.pendingCreation, {
    reservationId: reserved.reservationId
  });

  const committed = await store.commit({
    key: { kind: 'user_spot', globalId: 'room' },
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target: target('node-a', 'owner-a'),
    readyPayload: Buffer.from('ready')
  });
  assert.equal(committed.kind, 'committed');
  if (committed.kind !== 'committed') return;
  assert.equal(committed.ready.allocation.state, 'active');
  assert.equal(committed.ready.objectGeneration, reserved.creating.objectGeneration);
  assert.equal(
    committed.ready.authorityOwnerGeneration,
    reserved.creating.authorityOwnerGeneration
  );
  assert.equal(committed.ready.pendingCreation, undefined);
});

test('in-memory authority reclaims only a Reserved creation whose owner is no longer live', async () => {
  const live = new Set(['mesh:node-a:1:owner-a:1', 'mesh:node-b:2:owner-b:2']);
  const store = authority(live);
  const first = await store.reserve(reserveRequest('expired-owner', target('node-a', 'owner-a')));
  assert.equal(first.kind, 'reserved');
  if (first.kind !== 'reserved') return;

  live.delete('mesh:node-a:1:owner-a:1');
  const replacement = await store.reserve(
    reserveRequest('expired-owner', target('node-b', 'owner-b'))
  );
  assert.equal(replacement.kind, 'reserved');
  if (replacement.kind !== 'reserved') return;
  assert.ok(replacement.creating.objectGeneration > first.creating.objectGeneration);

  const protectedLive = await store.reserve(
    reserveRequest('live-owner', target('node-b', 'owner-b'))
  );
  assert.equal(protectedLive.kind, 'reserved');
  assert.equal(
    (await store.reserve(reserveRequest('live-owner', target('node-a', 'owner-a')))).kind,
    'conflict'
  );
});

test('creation abort cleans pending capacity without requiring a live target', async () => {
  const live = new Set(['mesh:node-a:1:owner-a:1']);
  const store = authority(live);
  const reserved = await store.reserve(reserveRequest('ephemeral', target('node-a', 'owner-a')));
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') return;
  live.clear();
  assert.deepEqual(
    await store.abort({
      key: { kind: 'user_spot', globalId: 'ephemeral' },
      reservationId: reserved.reservationId,
      expectedStoreVersion: reserved.creating.storeVersion.value,
      target: target('node-a', 'owner-a')
    }),
    { kind: 'aborted' }
  );
  assert.equal((await store.readAuthority(authorityKey('ephemeral'))).kind, 'missing');
});

test('Actor creation terminal is scoped to the exact source operation and published atomically', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const placement = target('node-a', 'owner-a');
  const actorRequest = {
    ...reserveRequest('actor-a', placement),
    key: { kind: 'actor' as const, globalId: 'actor-a' },
    capacity: { actors: 1, spots: 0 },
    intent: {
      ...reserveRequest('actor-a', placement).intent,
      stableType: 'player'
    }
  };
  const operation = {
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n,
    operationId: { high: 0n, low: 1n }
  };
  const distinctOperation = {
    ...operation,
    operationId: { high: 0n, low: 2n }
  };
  const envelope = Buffer.from('creation-operation-terminal-v1:created');
  const reserved = await store.reserve(actorRequest);
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') return;
  await assert.rejects(
    () =>
      store.commit({
        key: actorRequest.key,
        reservationId: reserved.reservationId,
        expectedStoreVersion: reserved.creating.storeVersion.value,
        target: placement,
        readyPayload: Buffer.from('ready')
      }),
    /completeCreation/
  );
  const pending = await store.readAuthority(encodeAuthorityKey('actor', 'actor-a'));
  assert.equal(pending.kind, 'snapshot');
  if (pending.kind === 'snapshot') assert.equal(pending.allocation.state, 'reserved');
  const committed = await store.completeCreation({
    key: actorRequest.key,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target: placement,
    completion: {
      kind: 'created',
      readyPayload: Buffer.from('ready'),
      terminal: {
        operation,
        terminalEnvelope: envelope,
        operationDeadline: new Date(1_000)
      }
    }
  });
  assert.equal(committed.kind, 'created');
  if (committed.kind === 'created') {
    assert.deepEqual(Object.keys(committed.terminal).sort(), [
      'expiresAt',
      'operation',
      'storeNow',
      'terminalEnvelope'
    ]);
  }
  const found = await store.readCreationTerminal(operation);
  assert.equal(found.kind, 'found');
  if (found.kind === 'found') assert.deepEqual(found.terminalEnvelope, envelope);
  assert.equal((await store.readCreationTerminal(distinctOperation)).kind, 'missing');
});

test('Actor rejection removes Creating authority and does not leak its reply to another operation', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const placement = target('node-a', 'owner-a');
  const actorRequest = {
    ...reserveRequest('actor-rejected', placement),
    key: { kind: 'actor' as const, globalId: 'actor-rejected' },
    capacity: { actors: 1, spots: 0 },
    intent: {
      ...reserveRequest('actor-rejected', placement).intent,
      stableType: 'player'
    }
  };
  const operation = {
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n,
    operationId: { high: 0n, low: 3n }
  };
  const envelope = Buffer.from('creation-operation-terminal-v1:rejected');
  const reserved = await store.reserve(actorRequest);
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') return;
  const rejected = await store.completeCreation({
    key: actorRequest.key,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target: placement,
    completion: {
      kind: 'rejected',
      terminal: {
        operation,
        terminalEnvelope: envelope,
        operationDeadline: new Date(1_000)
      }
    }
  });
  assert.equal(rejected.kind, 'rejected');
  assert.equal(
    (await store.readAuthority(encodeAuthorityKey('actor', 'actor-rejected'))).kind,
    'missing'
  );
  const terminal = await store.readCreationTerminal(operation);
  assert.equal(terminal.kind, 'found');
  if (terminal.kind === 'found') assert.deepEqual(terminal.terminalEnvelope, envelope);
  assert.equal(
    (
      await store.readCreationTerminal({
        ...operation,
        operationId: { high: 0n, low: 4n }
      })
    ).kind,
    'missing'
  );
});

test('creation terminal uses the cross-language key and retains only terminal envelope bytes', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(1_000));
  const store = new ZLinkLocationStoreRepository(provider, () => new Date(1_000));
  const operation: ZLinkCreationOperationIdentity = {
    sourceNodeRid: {
      toHex: () => '00ff10',
      toString: () => 'source-node'
    } as unknown as ZLinkCreationOperationIdentity['sourceNodeRid'],
    sourceNodeGeneration: 7n,
    operationId: { high: 0x1n, low: 0xabcdefn }
  };
  const key = ['creation-terminal', '00ff10', '7', '00000000000000010000000000abcdef'].join('\0');
  const envelope = encodeCreationOperationTerminal({
    terminalResult: RequestResult.Ok,
    failureCode: ServiceWireFrameworkErrorCode.none,
    creation: {
      createResult: 'rejected',
      actor: { actorId: 'actor-rejected', objectGeneration: 1n }
    }
  });
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: storeKey(key), bytes: envelope }]
  });

  const found = await store.readCreationTerminal(operation);
  assert.equal(found.kind, 'found');
  if (found.kind === 'found') assert.deepEqual(found.terminalEnvelope, envelope);
  const rows = await provider.scan({ prefix: key, limit: 10 });
  assert.equal(rows.kind, 'page');
  if (rows.kind === 'page') assert.equal(rows.value.items.length, 1);

  const maximumGenerationOperation = {
    ...operation,
    sourceNodeGeneration: 0xffff_ffff_ffff_ffffn,
    operationId: { high: 0x2n, low: 0x1n }
  };
  const maximumGenerationKey = [
    'creation-terminal',
    '00ff10',
    '18446744073709551615',
    '00000000000000020000000000000001'
  ].join('\0');
  await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key: storeKey(maximumGenerationKey), bytes: envelope }]
  });
  const maximumGenerationFound = await store.readCreationTerminal(maximumGenerationOperation);
  assert.equal(maximumGenerationFound.kind, 'found');
  if (maximumGenerationFound.kind === 'found') {
    assert.deepEqual(maximumGenerationFound.terminalEnvelope, envelope);
  }
});

test('Actor creation operation ID replaces the all-zero random value', () => {
  assert.deepEqual(randomOperationId(Buffer.alloc(16)), { high: 0n, low: 1n });
});

test('creation terminal codec round-trips taxonomy failures and rejects malformed bytes', () => {
  const failures = [
    { terminalResult: RequestResult.TimedOut, failureCode: ServiceWireFrameworkErrorCode.none },
    {
      terminalResult: RequestResult.InternalError,
      failureCode: ServiceWireFrameworkErrorCode.actorCreateFailed
    }
  ];
  const encoded = failures.map(encodeCreationOperationTerminal);
  for (let index = 0; index < failures.length; index++) {
    assert.deepEqual(decodeCreationOperationTerminal(encoded[index]!), failures[index]);
  }
  assert.throws(
    () => decodeCreationOperationTerminal(Buffer.concat([encoded[0]!, Buffer.from([0])])),
    { name: 'ServiceWireParseError' }
  );
  assert.throws(() => decodeCreationOperationTerminal(Buffer.from([1])), {
    name: 'ServiceWireParseError'
  });
});

test('initial Actor authority publication stores a schema creation terminal', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const completeCreation = store.completeCreation.bind(store);
  const requestBytes = Buffer.from([0x00, 0xff]);
  let terminalEnvelope: Uint8Array | undefined;
  let terminalOperation: ZLinkCreationOperationIdentity | undefined;
  store.completeCreation = async (request, signal) => {
    assert.equal(await store.readCreationRequest(request.reservationId), undefined);
    terminalEnvelope = request.completion.terminal.terminalEnvelope;
    terminalOperation = request.completion.terminal.operation;
    return await completeCreation(request, signal);
  };

  await publishInitialActorAuthority(store, {
    actorType: 'player',
    actor: {
      actorId: 'actor-published',
      objectGeneration: 1n,
      meshName: 'mesh',
      nodeRid: 'node-a'
    },
    meshName: 'mesh',
    ownerNodeGeneration: 1n,
    owner: owner('owner-a', 1n),
    spotId: 'entry-node-a',
    spotGeneration: 1n,
    spotKind: ZLinkSpotKind.Entry,
    requestBytes
  });

  if (terminalEnvelope === undefined) throw new Error('Publication omitted creation terminal.');
  if (terminalOperation === undefined) throw new Error('Publication omitted creation operation.');
  assert.equal(
    terminalOperation.operationId.high === 0n && terminalOperation.operationId.low === 0n,
    false
  );
  const decoded = decodeCreationOperationTerminal(terminalEnvelope);
  assert.equal(decoded.terminalResult, RequestResult.Ok);
  assert.equal(decoded.creation?.createResult, 'created');
  if (decoded.creation?.createResult === 'created') {
    assert.equal(decoded.creation.actor.actorId, 'actor-published');
    assert.equal(decoded.creation.actor.objectGeneration, 1n);
  }
});

test('initial Actor authority publication does not hide abort transport failure', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const completionFailure = new Error('completion transport failed');
  const abortFailure = new Error('abort transport failed');
  store.completeCreation = async () => {
    throw completionFailure;
  };
  store.abort = async () => {
    throw abortFailure;
  };

  await assert.rejects(
    () =>
      publishInitialActorAuthority(store, {
        actorType: 'player',
        actor: {
          actorId: 'actor-publication-abort-failure',
          objectGeneration: 1n,
          meshName: 'mesh',
          nodeRid: 'node-a'
        },
        meshName: 'mesh',
        ownerNodeGeneration: 1n,
        owner: owner('owner-a', 1n),
        spotId: 'entry-node-a',
        spotGeneration: 1n,
        spotKind: ZLinkSpotKind.Entry,
        requestBytes: Buffer.from('creation request')
      }),
    abortFailure
  );
});

test('Actor creation replays a retained terminal after uncertain remote completion', async () => {
  const target = {
    meshName: 'mesh',
    nodeRid: 'node-b',
    nodeGeneration: 2n,
    entrySpotId: 'entry-node-b',
    owner: owner('owner-b', 2n),
    isLocal: false,
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n
  };
  for (const outcome of ['exception', 'abnormalTerminal'] as const) {
    const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
    const actorId = `actor-replayed-${outcome}`;
    const reply = Buffer.from(`reply-${outcome}`);
    const targetCoordinator = new ZLinkActorPlacementCoordinator({
      leaseTracker: creationLeaseTracker(store),
      store,
      targetHost: () => ({
        meshName: target.meshName,
        nodeRid: target.nodeRid,
        nodeGeneration: target.nodeGeneration,
        entrySpotId: target.entrySpotId,
        owner: () => target.owner,
        state: () => 1,
        canHostActor: () => true
      }),
      target: async () => undefined,
      remoteCreate: async () => {
        throw new Error('target coordinator does not issue remote creates');
      }
    });
    const coordinator = new ZLinkActorPlacementCoordinator({
      leaseTracker: creationLeaseTracker(store),
      store,
      target: async () => target,
      remoteCreate: async (_mesh, _node, request, payload) => {
        assert.equal(request.sourceNodeRid, 'source-node');
        assert.equal(request.sourceNodeGeneration, 7n);
        assert.equal(request.operation.high === 0n && request.operation.low === 0n, false);
        await targetCoordinator.handleRemoteCreate(
          { kind: 'actorCreate', correlation: 1n, ...request },
          payload.payload,
          async (requestPayload) => {
            assert.deepEqual(requestPayload, Buffer.from('create'));
            return {
              result: 'created',
              actor: {
                actorId: request.actorId,
                objectGeneration: 1n,
                meshName: target.meshName,
                nodeRid: target.nodeRid
              },
              reply,
              entrySpotId: target.entrySpotId,
              entrySpotGeneration: target.nodeGeneration
            };
          },
          AbortSignal.timeout(1_000),
          target.meshName
        );
        if (outcome === 'exception') throw new Error('remote response lost');
        return { terminalResult: RequestResult.TimedOut, failureCode: 0 };
      },
      decodeRemoteReply: (payload) => Buffer.from(payload)
    });

    const result = await coordinator.create(
      actorId,
      'player',
      false,
      'mesh',
      Buffer.from('create'),
      1_000
    );
    assert.equal(result.status, 'created');
    if (result.status === 'created') {
      assert.equal(result.actor.actorId, actorId);
      assert.deepEqual(result.reply, reply);
    }
  }
});

test('Actor factory failure records and replays a typed failed terminal', async () => {
  const target = {
    meshName: 'mesh',
    nodeRid: 'node-b',
    nodeGeneration: 2n,
    entrySpotId: 'entry-node-b',
    owner: owner('owner-b', 2n),
    isLocal: false,
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n
  };
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  const callbackFailure = new Error('actor factory failed');
  const actors = new DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'player',
          {
            create() {
              throw callbackFailure;
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => target.nodeRid
    },
    detachedTaskRunner
  );
  let operation: ZLinkCreationOperationIdentity | undefined;
  const targetCoordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: target.meshName,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      entrySpotId: target.entrySpotId,
      owner: () => target.owner,
      state: () => 1,
      canHostActor: () => true
    }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('target coordinator does not issue remote creates');
    }
  });
  const coordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => target,
    remoteCreate: async (_mesh, _node, request, payload) => {
      operation = {
        sourceNodeRid: request.sourceNodeRid,
        sourceNodeGeneration: request.sourceNodeGeneration,
        operationId: request.operation
      };
      return await targetCoordinator.handleRemoteCreate(
        { kind: 'actorCreate', correlation: 1n, ...request },
        payload.payload,
        async () => {
          const local = await actors.createReservedActorResult(
            request.actorId,
            request.stableType,
            undefined
          );
          if (local.status !== 'failed') {
            throw new Error('Failing Actor factory unexpectedly completed creation.');
          }
          return { result: 'failed' as const, error: local.error };
        },
        AbortSignal.timeout(1_000),
        target.meshName
      );
    }
  });

  await assert.rejects(
    () =>
      coordinator.create(
        'actor-callback-failed',
        'player',
        false,
        'mesh',
        Buffer.from('create'),
        1_000
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InternalFailure &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.ActorCreateFailed
  );

  if (operation === undefined) throw new Error('Requester omitted the creation operation.');
  const retained = await store.readCreationTerminal(operation);
  assert.equal(retained.kind, 'found');
  if (retained.kind === 'found') {
    assert.deepEqual(decodeCreationOperationTerminal(retained.terminalEnvelope), {
      terminalResult: RequestResult.InternalError,
      failureCode: ServiceWireFrameworkErrorCode.actorCreateFailed
    });
  }
  assert.equal((await store.readAuthority(authorityKey('actor-callback-failed'))).kind, 'missing');
});

test('Actor onCreateActor failure records and replays a typed failed terminal', async () => {
  const target = {
    meshName: 'mesh',
    nodeRid: 'node-b',
    nodeGeneration: 2n,
    entrySpotId: 'entry-node-b',
    owner: owner('owner-b', 2n),
    isLocal: false,
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n
  };
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  const callbackFailure = new Error('actor onCreateActor failed');
  const actors = new DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'player',
          {
            async create(context) {
              return { context };
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => target.nodeRid,
      async actorCreatedNotifier() {
        throw callbackFailure;
      }
    },
    detachedTaskRunner
  );
  let operation: ZLinkCreationOperationIdentity | undefined;
  const targetCoordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: target.meshName,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      entrySpotId: target.entrySpotId,
      owner: () => target.owner,
      state: () => 1,
      canHostActor: () => true
    }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('target coordinator does not issue remote creates');
    }
  });
  const coordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => target,
    remoteCreate: async (_mesh, _node, request, payload) => {
      operation = {
        sourceNodeRid: request.sourceNodeRid,
        sourceNodeGeneration: request.sourceNodeGeneration,
        operationId: request.operation
      };
      return await targetCoordinator.handleRemoteCreate(
        { kind: 'actorCreate', correlation: 1n, ...request },
        payload.payload,
        async () => {
          const local = await actors.createReservedActorResult(
            request.actorId,
            request.stableType,
            undefined
          );
          if (local.status !== 'failed') {
            throw new Error('Failing onCreateActor callback unexpectedly completed creation.');
          }
          return { result: 'failed' as const, error: local.error };
        },
        AbortSignal.timeout(1_000),
        target.meshName
      );
    }
  });

  await assert.rejects(
    () =>
      coordinator.create(
        'actor-on-create-failed',
        'player',
        false,
        'mesh',
        Buffer.from('create'),
        1_000
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InternalFailure &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.ActorCreateFailed
  );

  if (operation === undefined) throw new Error('Requester omitted the creation operation.');
  const retained = await store.readCreationTerminal(operation);
  assert.equal(retained.kind, 'found');
  if (retained.kind === 'found') {
    assert.deepEqual(decodeCreationOperationTerminal(retained.terminalEnvelope), {
      terminalResult: RequestResult.InternalError,
      failureCode: ServiceWireFrameworkErrorCode.actorCreateFailed
    });
  }
  assert.equal((await store.readAuthority(authorityKey('actor-on-create-failed'))).kind, 'missing');
});

test('Actor payload decode failure aborts without recording a terminal', async () => {
  const target = {
    meshName: 'mesh',
    nodeRid: 'node-b',
    nodeGeneration: 2n,
    entrySpotId: 'entry-node-b',
    owner: owner('owner-b', 2n),
    isLocal: false,
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n
  };
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  let operation: ZLinkCreationOperationIdentity | undefined;
  const targetCoordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: target.meshName,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      entrySpotId: target.entrySpotId,
      owner: () => target.owner,
      state: () => 1,
      canHostActor: () => true
    }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('target coordinator does not issue remote creates');
    }
  });
  const coordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => target,
    remoteCreate: async (_mesh, _node, request, payload) => {
      operation = {
        sourceNodeRid: request.sourceNodeRid,
        sourceNodeGeneration: request.sourceNodeGeneration,
        operationId: request.operation
      };
      return await targetCoordinator.handleRemoteCreate(
        { kind: 'actorCreate', correlation: 1n, ...request },
        payload.payload,
        async (requestPayload) => {
          readFrameworkCreationPayload(requestPayload);
          throw new Error('invalid payload must not reach the application callback');
        },
        AbortSignal.timeout(1_000),
        target.meshName
      );
    }
  });

  await assert.rejects(
    () =>
      coordinator.create(
        'actor-payload-decode-failed',
        'player',
        false,
        'mesh',
        Buffer.from('invalid'),
        1_000
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.ProtocolError &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed
  );

  if (operation === undefined) throw new Error('Requester omitted the creation operation.');
  assert.equal((await store.readCreationTerminal(operation)).kind, 'missing');
  assert.equal(
    (await store.readAuthority(authorityKey('actor-payload-decode-failed'))).kind,
    'missing'
  );
});

test('Actor admission failure aborts without recording a terminal', async () => {
  const target = {
    meshName: 'mesh',
    nodeRid: 'node-b',
    nodeGeneration: 2n,
    entrySpotId: 'entry-node-b',
    owner: owner('owner-b', 2n),
    isLocal: false,
    sourceNodeRid: 'source-node',
    sourceNodeGeneration: 7n
  };
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  let factoryCalls = 0;
  const admission = new ZLinkRuntimeAdmissionGate();
  admission.register('mesh');
  admission.seal('mesh');
  const actors = new DefaultZLinkActorManager(
    {
      actorFactories: new Map([
        [
          'player',
          {
            async create(context) {
              factoryCalls++;
              return { context };
            }
          }
        ]
      ]),
      actorMeshNameProvider: () => 'mesh',
      actorCreatedNodeRidProvider: () => target.nodeRid,
      admission
    },
    detachedTaskRunner
  );
  let operation: ZLinkCreationOperationIdentity | undefined;
  const targetCoordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: target.meshName,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      entrySpotId: target.entrySpotId,
      owner: () => target.owner,
      state: () => 1,
      canHostActor: () => true
    }),
    target: async () => undefined,
    remoteCreate: async () => {
      throw new Error('target coordinator does not issue remote creates');
    }
  });
  const coordinator = new ZLinkActorPlacementCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => target,
    remoteCreate: async (_mesh, _node, request, payload) => {
      operation = {
        sourceNodeRid: request.sourceNodeRid,
        sourceNodeGeneration: request.sourceNodeGeneration,
        operationId: request.operation
      };
      return await targetCoordinator.handleRemoteCreate(
        { kind: 'actorCreate', correlation: 1n, ...request },
        payload.payload,
        async () => {
          const local = await actors.createReservedActorResult(
            request.actorId,
            request.stableType,
            undefined
          );
          if (local.status === 'failed') {
            return { result: 'failed' as const, error: local.error };
          }
          throw new Error('Admission failure unexpectedly materialized an Actor.');
        },
        AbortSignal.timeout(1_000),
        target.meshName
      );
    }
  });

  await assert.rejects(
    () =>
      coordinator.create(
        'actor-admission-failed',
        'player',
        false,
        'mesh',
        Buffer.from('create'),
        1_000
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.Unavailable &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable
  );

  assert.equal(factoryCalls, 0);
  if (operation === undefined) throw new Error('Requester omitted the creation operation.');
  assert.equal((await store.readCreationTerminal(operation)).kind, 'missing');
  assert.equal((await store.readAuthority(authorityKey('actor-admission-failed'))).kind, 'missing');
});

test('public User Spot coordinator hides Pending, runs one factory, then publishes Ready generation', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const publicationOrder: string[] = [];
  let publishedMesh: string | undefined;
  let publishedRoute: unknown;
  let forgottenMesh: string | undefined;
  let forgottenRoute: unknown;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    publishReadyRoute: (meshName, route) => {
      publicationOrder.push('route');
      publishedMesh = meshName;
      publishedRoute = route;
    },
    forgetReadyRoute: (meshName, route) => {
      publicationOrder.push('forget');
      forgottenMesh = meshName;
      forgottenRoute = route;
    },
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    }),
    pollIntervalMs: 1
  });
  let release!: () => void;
  const initialize = new Promise<void>((resolve) => {
    release = resolve;
  });
  let materializations = 0;
  const request = {
    meshName: 'mesh',
    spotId: 'room-42',
    stableType: 'room',
    requestPayload: Buffer.from('create-room'),
    timeoutMs: 1_000
  };
  const first = coordinator.getOrCreate(request, async () => {
    materializations++;
    await initialize;
    return {
      spotId: request.spotId,
      state: ZLinkSpotCreateState.Created,
      publication: {
        publish: () => {
          publicationOrder.push('publish');
        },
        abort: () => {
          publicationOrder.push('abort');
        }
      }
    };
  });
  await new Promise((resolve) => setImmediate(resolve));
  const pending = await store.readAuthority(authorityKey('room-42'));
  assert.equal(pending.kind, 'snapshot');
  if (pending.kind === 'snapshot') {
    assert.equal(pending.allocation.state, 'reserved');
  }

  const joined = coordinator.getOrCreate(request, async () => {
    materializations++;
    throw new Error('CAS loser must not materialize.');
  });
  release();
  const [created, existing] = await Promise.all([first, joined]);
  assert.equal(materializations, 1);
  assert.equal(created.result.state, ZLinkSpotCreateState.Created);
  assert.equal(existing.result.state, ZLinkSpotCreateState.Existing);
  assert.equal(created.spot.objectGeneration, existing.spot.objectGeneration);
  assert.ok(created.spot.objectGeneration > 0n);
  const ready = await store.readAuthority(authorityKey('room-42'));
  assert.equal(ready.kind, 'snapshot');
  if (ready.kind === 'snapshot') {
    assert.equal(ready.allocation.state, 'active');
    assert.equal(ready.objectGeneration, created.spot.objectGeneration);
    assert.equal(publishedMesh, 'mesh');
    assert.deepEqual(publishedRoute, {
      spot: { spotId: 'room-42', generation: created.spot.objectGeneration },
      targetNodeRid: 'node-a',
      targetNodeGeneration: 1n,
      authorityOwnerGeneration: ready.authorityOwnerGeneration,
      ownerLeaseGeneration: ready.ownerLeaseGeneration,
      storeVersion: ready.storeVersion.value
    });
  }
  assert.deepEqual(publicationOrder, ['route', 'publish']);
  assert.equal(await coordinator.close(created.spot, closeOwnerWithAuthority), true);
  assert.equal(forgottenMesh, 'mesh');
  assert.deepEqual(forgottenRoute, publishedRoute);
  assert.deepEqual(publicationOrder, ['route', 'publish', 'forget']);
});

test('User Spot rejection is terminal and aborts the Location reservation without Relocation Store', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    encodeRemoteReply: (reply) => Buffer.from(JSON.stringify(reply)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  const result = await coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId: 'rejected-room',
      stableType: 'room',
      requestPayload: Buffer.from('reject-me'),
      timeoutMs: 1_000
    },
    async () => ({
      spotId: 'rejected-room',
      state: ZLinkSpotCreateState.Rejected,
      reply: { reason: 'closed' }
    })
  );
  assert.equal(result.result.state, ZLinkSpotCreateState.Rejected);
  assert.deepEqual(result.result.reply, { reason: 'closed' });
  assert.equal((await store.readAuthority(authorityKey('rejected-room'))).kind, 'missing');
});

test('User Spot creation applies one deadline signal through factory and abort cleanup', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  await assert.rejects(
    () =>
      coordinator.getOrCreate(
        {
          meshName: 'mesh',
          spotId: 'deadline-room',
          stableType: 'room',
          requestPayload: Buffer.from('slow'),
          timeoutMs: 5
        },
        async (_target, _authority, signal) =>
          await new Promise((_resolve, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason), { once: true });
          })
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.DeadlineExceeded
  );
  // Target abort settlement continues in the background after the caller deadline returns (§7).
  const settleDeadline = Date.now() + 1_000;
  let observed = await store.readAuthority(authorityKey('deadline-room'));
  while (observed.kind !== 'missing' && Date.now() < settleDeadline) {
    await new Promise((resolve) => setTimeout(resolve, 5));
    observed = await store.readAuthority(authorityKey('deadline-room'));
  }
  assert.equal(observed.kind, 'missing');
});

test('User Spot abort settlement ends when the target owner lease ends', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const leaseListeners = new Set<() => void>();
  let abortStarted!: () => void;
  const startedAbort = new Promise<void>((resolve) => {
    abortStarted = resolve;
  });
  store.abort = async () => {
    abortStarted();
    return await new Promise(() => undefined);
  };
  let ownerLive = true;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      owner: () => (ownerLive ? owner('owner-a', 1n) : undefined),
      state: () => 1,
      canHostSpot: () => true,
      subscribeLeaseEnded: (listener) => {
        leaseListeners.add(listener);
        return () => {
          leaseListeners.delete(listener);
        };
      }
    }),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    }),
    cleanupTimeoutMs: 5
  });
  const pending = coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId: 'cleanup-deadline-room',
      stableType: 'room',
      requestPayload: Buffer.from('create'),
      timeoutMs: 1_000
    },
    async () => {
      throw creationPreparationError(new Error('target retired before the factory'));
    }
  );
  await startedAbort;
  ownerLive = false;
  for (const listener of [...leaseListeners]) listener();
  await assert.rejects(
    () => pending,
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
});

test('User Spot reservation maps capacity exhaustion and Pending expiry to exact typed errors', async () => {
  const base = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const exhausted = Object.create(base) as ZLinkInMemoryAuthorityStore;
  let capacityExhausted = false;
  exhausted.reserve = async () => {
    capacityExhausted = true;
    return { kind: 'placementCapacityExhausted' };
  };
  const targetOptions = {
    meshName: 'mesh',
    nodeRid: 'node-a',
    nodeGeneration: 1n,
    descriptorRevision: 1n,
    owner: owner('owner-a', 1n),
    isLocal: true
  } as const;
  const exhaustedCoordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(exhausted),
    store: exhausted,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => (capacityExhausted ? undefined : targetOptions)
  });
  await assert.rejects(
    () =>
      exhaustedCoordinator.getOrCreate(
        {
          meshName: 'mesh',
          spotId: 'full-room',
          stableType: 'room',
          requestPayload: Buffer.from('create'),
          timeoutMs: 100
        },
        async () => {
          throw new Error('factory must not start');
        }
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.Unavailable &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.RouteNotConnected
  );

  const pendingStore = authority(new Set(['mesh:node-a:1:owner-a:1']));
  await pendingStore.reserve(reserveRequest('pending-room', target('node-a', 'owner-a')));
  const pendingCoordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(pendingStore),
    store: pendingStore,
    target: async () => targetOptions,
    pollIntervalMs: 1
  });
  await assert.rejects(
    () =>
      pendingCoordinator.getOrCreate(
        {
          meshName: 'mesh',
          spotId: 'pending-room',
          stableType: 'room',
          requestPayload: Buffer.from('same-request'),
          timeoutMs: 5
        },
        async () => {
          throw new Error('CAS loser must not start factory');
        }
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.DeadlineExceeded
  );
});

test('User Spot placement refreshes capacity after a race and reserves the next candidate', async () => {
  const base = authority(new Set(['mesh:node-a:1:owner-a:1', 'mesh:node-b:1:owner-b:1']));
  const store = Object.create(base) as ZLinkInMemoryAuthorityStore;
  const reserve = base.reserve.bind(base);
  let reserveCalls = 0;
  store.reserve = async (request, signal) => {
    reserveCalls++;
    return reserveCalls === 1 ? { kind: 'placementCapacityExhausted' } : reserve(request, signal);
  };
  let selectedNode: { nodeRid: string; ownerId: string } = {
    nodeRid: 'node-a',
    ownerId: 'owner-a'
  };
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: selectedNode.nodeRid,
      nodeGeneration: 1n,
      owner: () => owner(selectedNode.ownerId, 1n),
      state: () => 1,
      canHostSpot: () => true
    }),
    target: async () => {
      const node = reserveCalls === 0 ? 'node-a' : 'node-b';
      const ownerId = node === 'node-a' ? 'owner-a' : 'owner-b';
      selectedNode = { nodeRid: node, ownerId };
      return {
        meshName: 'mesh',
        nodeRid: node,
        nodeGeneration: 1n,
        descriptorRevision: 1n,
        owner: owner(ownerId, 1n),
        isLocal: true
      };
    }
  });

  const result = await coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId: 'capacity-race-room',
      stableType: 'room',
      requestPayload: Buffer.from('create'),
      timeoutMs: 1_000
    },
    async (target) => ({
      spotId: 'capacity-race-room',
      state: ZLinkSpotCreateState.Created,
      target
    })
  );

  assert.equal(reserveCalls, 2);
  assert.equal(result.spot.nodeRid, 'node-b');
});

test('User Spot production placement maps no target to retriable capacity exhaustion and provider faults to RequestFailed', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const request = {
    meshName: 'mesh',
    spotId: 'placement-room',
    stableType: 'room',
    requestPayload: Buffer.from('create'),
    timeoutMs: 100
  };
  const noTarget = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => undefined
  });
  await assert.rejects(
    () =>
      noTarget.getOrCreate(request, async () => {
        throw new Error('factory must not start');
      }),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.Unavailable &&
      internalFrameworkErrorKind(error) ===
        ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted
  );

  const providerFault = new Error('provider unavailable');
  const failedProvider = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => {
      throw providerFault;
    }
  });
  await assert.rejects(
    () =>
      failedProvider.getOrCreate(request, async () => {
        throw new Error('factory must not start');
      }),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InternalFailure &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.RequestFailed &&
      error.cause === providerFault
  );

  const storeFault = new Error('store unavailable');
  const failedStore = authority(new Set(['mesh:node-a:1:owner-a:1']));
  failedStore.reserve = async () => {
    throw storeFault;
  };
  const failedReservation = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(failedStore),
    store: failedStore,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  await assert.rejects(
    () =>
      failedReservation.getOrCreate(request, async () => {
        throw new Error('factory must not start');
      }),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InternalFailure &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.RequestFailed &&
      error.cause === storeFault
  );
});

test('User Spot creation reserves at the source and materializes exact Pending content at the remote target', async () => {
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  let materializations = 0;
  let published = false;
  let release!: () => void;
  const initialized = new Promise<void>((resolve) => {
    release = resolve;
  });
  const targetCoordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: 'node-b',
      nodeGeneration: 2n,
      owner: () => owner('owner-b', 2n),
      state: () => 1,
      canHostSpot: () => true
    }),
    target: async () => undefined
  });
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-b',
      nodeGeneration: 2n,
      descriptorRevision: 1n,
      owner: owner('owner-b', 2n),
      isLocal: false
    }),
    remoteCreate: async (_meshName, _targetNodeRid, record, payload) => {
      const coordinated = await targetCoordinator.handleRemoteCreate(
        {
          kind: 'userSpotCreate',
          meshName: _meshName,
          correlation: 1n,
          operation: { high: 1n, low: 1n },
          ...record,
          sourceNodeRid: record.sourceNodeRid || 'source-node'
        },
        payload.payload,
        async (requestPayload) => {
          materializations++;
          assert.deepEqual(requestPayload, Buffer.from('create'));
          await initialized;
          return {
            spotId: record.spotId,
            state: ZLinkSpotCreateState.Created,
            publication: {
              publish: () => {
                published = true;
              },
              abort: () => {
                published = false;
              }
            }
          };
        }
      );
      return {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        tail: {
          kind: 'userSpotCreate',
          createResult: 'created',
          spotId: String(coordinated.spot.spotId),
          objectGeneration: coordinated.spot.objectGeneration
        }
      };
    }
  });
  const create = () =>
    coordinator.getOrCreate(
      {
        meshName: 'mesh',
        spotId: 'remote-selected-room',
        stableType: 'room',
        requestPayload: Buffer.from('create'),
        timeoutMs: 100
      },
      async () => {
        throw new Error('remote owner must not start local factory');
      }
    );
  const first = create();
  await new Promise((resolve) => setImmediate(resolve));
  const second = create();
  assert.equal(published, false);
  release();
  const [created, joined] = await Promise.all([first, second]);
  assert.equal(materializations, 1);
  assert.equal(created.result.state, ZLinkSpotCreateState.Created);
  assert.equal(joined.spot.objectGeneration, created.spot.objectGeneration);
  assert.equal(published, true);
  const ready = await store.readAuthority(authorityKey('remote-selected-room'));
  assert.equal(ready.kind, 'snapshot');
  if (ready.kind === 'snapshot') assert.equal(ready.allocation.state, 'active');
});

test('remote User Spot target records Failed and releases the exact reservation when materialization fails', async () => {
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  const targetCoordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () => ({
      meshName: 'mesh',
      nodeRid: 'node-b',
      nodeGeneration: 2n,
      owner: () => owner('owner-b', 2n),
      state: () => 1,
      canHostSpot: () => true
    }),
    target: async () => undefined
  });
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-b',
      nodeGeneration: 2n,
      descriptorRevision: 1n,
      owner: owner('owner-b', 2n),
      isLocal: false
    }),
    remoteCreate: async (_meshName, _targetNodeRid, record, payload) => {
      const operation = {
        sourceNodeRid: 'source-node',
        sourceNodeGeneration: 1n,
        operationId: { high: 1n, low: 1n }
      };
      await assert.rejects(
        () =>
          targetCoordinator.handleRemoteCreate(
            {
              kind: 'userSpotCreate',
              meshName: _meshName,
              correlation: 1n,
              ...record,
              operation: operation.operationId,
              sourceNodeRid: operation.sourceNodeRid,
              sourceNodeGeneration: operation.sourceNodeGeneration
            },
            payload.payload,
            async () => {
              throw new Error('factory failed');
            }
          ),
        (error) =>
          error instanceof ZLinkFrameworkException &&
          /factory failed/.test(error.message) &&
          internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.SpotCreateFailed
      );
      assert.equal((await store.readAuthority(authorityKey(record.spotId))).kind, 'missing');
      assert.equal((await store.readCreationTerminal(operation)).kind, 'found');
      throw new Error('remote target rejected creation');
    }
  });
  await assert.rejects(
    () =>
      coordinator.getOrCreate(
        {
          meshName: 'mesh',
          spotId: 'remote-failed-room',
          stableType: 'room',
          requestPayload: Buffer.from('create'),
          timeoutMs: 1_000
        },
        async () => {
          throw new Error('remote owner must not start local factory');
        }
      ),
    /remote target rejected creation/
  );
});

test('User Spot Ready completion retries after transient Store rejection without re-running factory', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const complete = store.completeCreation.bind(store);
  let attempts = 0;
  let factories = 0;
  store.completeCreation = async (request, signal) => {
    attempts++;
    if (attempts === 1) throw new Error('commit unavailable');
    return await complete(request, signal);
  };
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  const created = await coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId: 'commit-failed-room',
      stableType: 'room',
      requestPayload: Buffer.from('create'),
      timeoutMs: 1_000
    },
    async () => {
      factories++;
      return {
        spotId: 'commit-failed-room',
        state: ZLinkSpotCreateState.Created
      };
    }
  );
  assert.equal(created.result.state, ZLinkSpotCreateState.Created);
  assert.equal(attempts, 2);
  assert.equal(factories, 1);
  assert.equal((await store.readAuthority(authorityKey('commit-failed-room'))).kind, 'snapshot');
});

test('User Spot get-or-create returns an existing Ready remote incarnation without local factory work', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1', 'mesh:node-b:2:owner-b:2']));
  await createActive(store, 'remote-room', target('node-b', 'owner-b'));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    }),
    pollIntervalMs: 1
  });
  const existing = await coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId: 'remote-room',
      stableType: 'room',
      requestPayload: Buffer.from('create'),
      timeoutMs: 1_000
    },
    async () => {
      throw new Error('remote CAS loser must not start factory');
    }
  );
  assert.equal(existing.result.state, ZLinkSpotCreateState.Existing);
  assert.equal(existing.spot.nodeRid, 'node-b');
});

test('User Spot close fences the exact generation and deletes authority only after owner close', async () => {
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const closeMutations: string[] = [];
  const compareExchange = store.compareExchangeAuthority.bind(store);
  store.compareExchangeAuthority = async (key, version, mutation, signal) => {
    closeMutations.push(mutation.kind);
    return await compareExchange(key, version, mutation, signal);
  };
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  const created = await coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId: 'close-room',
      stableType: 'room',
      requestPayload: Buffer.from('create'),
      timeoutMs: 1_000
    },
    async () => ({
      spotId: 'close-room',
      state: ZLinkSpotCreateState.Created
    })
  );
  let ownerClosed = false;
  assert.equal(
    await coordinator.close(created.spot, async (current, beginAuthority) => {
      ownerClosed = true;
      return await closeOwnerWithAuthority(current, beginAuthority);
    }),
    true
  );
  assert.equal(ownerClosed, true);
  assert.deepEqual(closeMutations, ['put', 'delete']);
  assert.equal((await store.readAuthority(authorityKey('close-room'))).kind, 'missing');
});

test('Spot closing callback receives exact reason, absolute deadline, and cleanup signal', async () => {
  let observed = false;
  const deadline = new Date(Date.now() + 100);
  const signal = new AbortController().signal;
  await invokeSpotClosing(
    async (context, cleanupSignal) => {
      observed = true;
      assert.equal(context.reason, ZLinkSpotCloseReason.HostShutdown);
      assert.equal(context.deadline.getTime(), deadline.getTime());
      assert.equal(cleanupSignal.aborted, false);
    },
    ZLinkSpotCloseReason.HostShutdown,
    { wallTime: deadline, signal }
  );
  assert.equal(observed, true);
});

test('Instance Spot host shutdown keeps a fenced Delete conflict and completes cleanup', async () => {
  const snapshot = {
    objectGeneration: 3n,
    authorityOwnerGeneration: 2n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 1n,
    allocation: {
      state: 'active',
      objectKind: 'instance_spot',
      stableType: 'room',
      descriptor: { meshName: 'mesh', rid: 'node-a' },
      descriptorLifecycleGeneration: 4n
    }
  };
  let deleteAttempts = 0;
  const store = {
    compareExchangeAuthority: async () => {
      deleteAttempts += 1;
      return {
        kind: 'conflict',
        current: { kind: 'snapshot', ...snapshot, storeVersion: { value: 'v1' } }
      };
    }
  };
  const makeClaims = () => {
    const claims = new ZLinkSpotLocationClaims({} as never, store as never);
    claims.trackInstanceAuthority({
      meshName: 'mesh',
      spotId: 'spot-a',
      stableType: 'room',
      nodeRid: 'node-a',
      nodeGeneration: 4n,
      objectGeneration: 3n,
      authorityOwnerGeneration: 2n,
      ownerId: 'owner-a',
      ownerLeaseGeneration: 1n,
      storeVersion: 'v0'
    });
    return claims;
  };

  await assert.doesNotReject(makeClaims().release('mesh', 'spot-a', undefined, true));
  assert.equal(deleteAttempts, 2);
  await assert.rejects(makeClaims().release('mesh', 'spot-a'));
});

test('Spot closing deadline aborts cleanup and stops waiting for a stuck callback', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
  let aborted = false;
  let settled = false;
  let callbackCompleted = false;
  const closing = withLocalSpotClosingDeadline(
    (deadline) =>
      invokeSpotClosing(
        async (_context, cleanupSignal) => {
          cleanupSignal.addEventListener(
            'abort',
            () => {
              aborted = true;
            },
            { once: true }
          );
          await new Promise<void>(() => undefined);
          callbackCompleted = true;
        },
        ZLinkSpotCloseReason.ExplicitClose,
        deadline
      ),
    5
  ).then(() => {
    settled = true;
  });
  t.mock.timers.tick(4);
  await Promise.resolve();
  assert.equal(aborted, false);
  assert.equal(settled, false);
  t.mock.timers.tick(1);
  await closing;
  assert.equal(aborted, true);
  assert.equal(settled, true);
  assert.equal(callbackCompleted, false);
});

test('exact User Spot manager call is single-use and returns the committed SpotRef', async () => {
  class RoomSpot {}
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  let created = 0;
  let staged = false;
  let published = false;
  const manager = new ZLinkPublicSpotManager({
    local: {
      beginUserSpotCreation(_mesh: string, spotId: string) {
        staged = true;
        const discard = () => {
          staged = false;
        };
        return {
          discard,
          async materialize() {
            assert.equal(staged, true);
            assert.equal(published, false);
            created++;
            return {
              spotId,
              state: ZLinkSpotCreateState.Created,
              publication: {
                publish() {
                  published = true;
                  staged = false;
                },
                abort: discard
              }
            };
          }
        };
      },
      async close() {
        return true;
      }
    } as never,
    coordinator,
    factories: new Map([
      [
        'mesh',
        new Map([
          [
            'room',
            {
              implementation: RoomSpot,
              relocation: { kind: 'disabled' } as never
            }
          ]
        ])
      ]
    ]) as never,
    resolver: () => undefined,
    isLocalNode: () => true,
    defaultTimeoutMs: 1_000
  });
  const call = manager
    .getOrCreate('room-7', 'room')
    .inMesh('mesh')
    .request({ title: 'room' })
    .timeout(500);
  const result = await call.submit();
  assert.equal(created, 1);
  assert.equal(result.state, ZLinkSpotCreateState.Created);
  assert.equal(result.spot.spotId, 'room-7');
  assert.equal(staged, false);
  assert.equal(published, true);
  assert.ok(result.spot.objectGeneration > 0n);
  await assert.rejects(() => call.submit(), /already been submitted/);

  published = false;
  const outsideTurn = manager.getOrCreate('room-outside', 'room').inMesh('mesh');
  assert.throws(
    () => outsideTurn.yield(),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal((await outsideTurn.submit()).state, ZLinkSpotCreateState.Created);

  published = false;
  let entryTurn: ReturnType<ZLinkPublicSpotManager['getOrCreate']> | undefined;
  await new ZLinkSpotSerialTurnExecutor(false, 'entry').execute(async () => {
    const call = manager.getOrCreate('room-entry', 'room').inMesh('mesh');
    entryTurn = call;
    assert.throws(
      () => call.yield(),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.InvalidOperation
    );
  });
  assert.equal((await entryTurn!.submit()).state, ZLinkSpotCreateState.Created);

  published = false;
  const spotWideSerial = new ZLinkSpotSerialTurnExecutor(true, 'owner');
  let initialSegment: object | undefined;
  let resumedSegment: object | undefined;
  const yielded = await spotWideSerial.execute(async () => {
    initialSegment = spotWideSerial.currentSegment;
    assert.ok(initialSegment);
    const created = await manager.getOrCreate('room-yield', 'room').inMesh('mesh').yield();
    resumedSegment = spotWideSerial.currentSegment;
    assert.ok(resumedSegment);
    return created;
  });
  assert.equal(yielded.state, ZLinkSpotCreateState.Created);
  assert.notStrictEqual(resumedSegment, initialSegment);
});

test('User Spot create reports its first generated SpotId collision without another UUID or reservation', async () => {
  class RoomSpot {}
  const store = authority(new Set(['mesh:node-a:1:owner-a:1']));
  const collision = await store.reserve({
    ...reserveRequest('spot-collision', target('node-a', 'owner-a')),
    intent: {
      ...reserveRequest('spot-collision', target('node-a', 'owner-a')).intent,
      stableType: 'another-room'
    }
  });
  assert.equal(collision.kind, 'reserved');
  if (collision.kind !== 'reserved') return;
  await store.commit({
    key: { kind: 'user_spot', globalId: 'spot-collision' },
    reservationId: collision.reservationId,
    expectedStoreVersion: collision.creating.storeVersion.value,
    target: target('node-a', 'owner-a'),
    readyPayload: Buffer.from('ready')
  });
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  let generated = 0;
  const materialized: string[] = [];
  const manager = new ZLinkPublicSpotManager({
    local: {
      async getOrCreate(_mesh: string, _type: typeof RoomSpot, spotId: string) {
        materialized.push(spotId);
        return { spotId, state: ZLinkSpotCreateState.Created };
      },
      async close() {
        return true;
      }
    } as never,
    coordinator,
    factories: new Map([
      [
        'mesh',
        new Map([['room', { implementation: RoomSpot, relocation: { kind: 'disabled' } as never }]])
      ]
    ]) as never,
    resolver: () => undefined,
    isLocalNode: () => true,
    defaultTimeoutMs: 1_000,
    ridFactory: () => {
      generated++;
      return generated === 1 ? 'spot-collision' : 'spot-unexpected';
    }
  });
  await assert.rejects(
    () => manager.create('room').inMesh('mesh').submit(),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.AlreadyExists
  );
  assert.equal(generated, 1);
  assert.deepEqual(materialized, []);
});

test('User Spot create rejects its first remote SpotId collision while getOrCreate returns that Ready incarnation', async () => {
  class RoomSpot {}
  const store = authority(new Set(['mesh:node-a:1:owner-a:1', 'mesh:node-b:2:owner-b:2']));
  await createActive(store, 'spot-remote-collision', target('node-b', 'owner-b'));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: localTargetHost('node-a', 1n, owner('owner-a', 1n)),
    target: async () => ({
      meshName: 'mesh',
      nodeRid: 'node-a',
      nodeGeneration: 1n,
      descriptorRevision: 1n,
      owner: owner('owner-a', 1n),
      isLocal: true
    })
  });
  let generated = 0;
  const materialized: string[] = [];
  const manager = new ZLinkPublicSpotManager({
    local: {
      async getOrCreate(_mesh: string, _type: typeof RoomSpot, spotId: string) {
        materialized.push(spotId);
        return { spotId, state: ZLinkSpotCreateState.Created };
      },
      async close() {
        return true;
      }
    } as never,
    coordinator,
    factories: new Map([
      [
        'mesh',
        new Map([['room', { implementation: RoomSpot, relocation: { kind: 'disabled' } as never }]])
      ]
    ]) as never,
    resolver: () => undefined,
    isLocalNode: () => true,
    defaultTimeoutMs: 1_000,
    ridFactory: () => {
      generated++;
      return generated === 1 ? 'spot-remote-collision' : 'spot-unexpected';
    }
  });

  await assert.rejects(
    () => manager.create('room').inMesh('mesh').submit(),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.AlreadyExists
  );
  assert.equal(generated, 1);
  assert.deepEqual(materialized, []);

  const existing = await manager
    .getOrCreate('spot-remote-collision', 'room')
    .inMesh('mesh')
    .submit();
  assert.equal(existing.state, ZLinkSpotCreateState.Existing);
  assert.equal(existing.spot.nodeRid, 'node-b');
});

test('User Spot manager close sends the exact authority fence to the remote owner', async () => {
  const current = {
    spotId: 'remote-close',
    objectGeneration: 1n,
    meshName: 'mesh',
    nodeRid: 'node-b'
  } as const;
  let localCloseCalled = false;
  let remoteCloseCalled = false;
  let forgottenSpot: unknown;
  let forgottenSnapshot: unknown;
  const snapshot = {
    allocation: { descriptorLifecycleGeneration: 2n },
    authorityOwnerGeneration: 3n,
    storeVersion: { value: 'version-1' }
  };
  const manager = new ZLinkPublicSpotManager({
    local: {
      async close() {
        localCloseCalled = true;
        return true;
      }
    } as never,
    coordinator: {
      async resolveCloseTarget() {
        return { spot: current, snapshot };
      }
    } as never,
    factories: new Map(),
    resolver: () => undefined,
    isLocalNode: () => false,
    defaultTimeoutMs: 1_000,
    forgetReadyRoute: (spot, routeSnapshot) => {
      forgottenSpot = spot;
      forgottenSnapshot = routeSnapshot;
    },
    remoteClose: async (_meshName, targetNodeRid, request) => {
      remoteCloseCalled = true;
      assert.equal(targetNodeRid, 'node-b');
      assert.deepEqual(request.target, {
        spotId: 'remote-close',
        objectGeneration: 1n,
        targetNodeRid: 'node-b',
        targetNodeGeneration: 2n,
        authorityOwnerGeneration: 3n,
        expectedStoreVersion: 'version-1'
      });
      return {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        tail: { kind: 'userSpotClose', closed: true }
      };
    }
  });
  assert.equal(await manager.close(current), true);
  assert.equal(localCloseCalled, false);
  assert.equal(remoteCloseCalled, true);
  assert.deepEqual(forgottenSpot, current);
  assert.deepEqual(forgottenSnapshot, snapshot);
});

test('remote User Spot close remains deleted when the terminal reply is lost', async () => {
  const store = authority(new Set(['mesh:node-b:2:owner-b:2']));
  const ready = await createActive(store, 'reply-loss-close', target('node-b', 'owner-b'));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    target: async () => undefined
  });
  const spot = {
    spotId: 'reply-loss-close',
    objectGeneration: ready.objectGeneration,
    meshName: 'mesh',
    nodeRid: 'node-b'
  } as const;
  const manager = new ZLinkPublicSpotManager({
    local: {} as never,
    coordinator,
    factories: new Map(),
    resolver: () => undefined,
    isLocalNode: () => false,
    defaultTimeoutMs: 1_000,
    remoteClose: async (_meshName, _targetNodeRid, request) => {
      await coordinator.handleRemoteClose(
        {
          ...request,
          kind: 'userSpotClose',
          correlation: 1n,
          operation: { high: 1n, low: 1n }
        },
        closeOwnerWithAuthority
      );
      throw new Error('terminal reply lost');
    }
  });

  await assert.rejects(() => manager.close(spot), /terminal reply lost/);
  assert.equal((await store.readAuthority(authorityKey('reply-loss-close'))).kind, 'missing');
  assert.equal(await manager.close(spot), false);
});

test('command 48 target classifies generation as 33 and every owner fence or moving state as 34', async () => {
  const cases: ReadonlyArray<{
    readonly name: string;
    readonly target: (ready: {
      objectGeneration: bigint;
      authorityOwnerGeneration: bigint;
      storeVersion: { value: string };
    }) => Record<string, unknown>;
    readonly allocationState?: string;
    readonly failureCode: number;
    readonly sourceKind: ZLinkFrameworkErrorKind;
  }> = [
    {
      name: 'objectGeneration+1',
      target: (ready) => ({ objectGeneration: ready.objectGeneration + 1n }),
      failureCode: code.spotGenerationStale,
      sourceKind: ZLinkFrameworkErrorKind.InvalidOperation
    },
    {
      name: 'allocation not active',
      target: () => ({}),
      allocationState: 'reserved',
      failureCode: code.spotMoving,
      sourceKind: ZLinkFrameworkErrorKind.Unavailable
    },
    {
      name: 'StoreVersion mismatch',
      target: () => ({ expectedStoreVersion: 'stale-store-version' }),
      failureCode: code.spotMoving,
      sourceKind: ZLinkFrameworkErrorKind.Unavailable
    },
    {
      name: 'AuthorityOwnerGeneration mismatch',
      target: (ready) => ({ authorityOwnerGeneration: ready.authorityOwnerGeneration + 1n }),
      failureCode: code.spotMoving,
      sourceKind: ZLinkFrameworkErrorKind.Unavailable
    }
  ];
  for (const scenario of cases) {
    const base = authority(new Set(['mesh:node-b:2:owner-b:2']));
    const spotId = `classify-close-${cases.indexOf(scenario)}`;
    const ready = await createActive(base, spotId, target('node-b', 'owner-b'));
    const store = Object.create(base) as ZLinkInMemoryAuthorityStore;
    store.readAuthority = async (key, signal) => {
      const current = await base.readAuthority(key, signal);
      return scenario.allocationState === undefined || current.kind !== 'snapshot'
        ? current
        : ({
            ...current,
            allocation: { ...current.allocation, state: scenario.allocationState }
          } as never);
    };
    const coordinator = new ZLinkUserSpotCreationCoordinator({
      leaseTracker: creationLeaseTracker(store),
      store,
      target: async () => undefined
    });
    let ownerCalls = 0;
    const error = await coordinator
      .handleRemoteClose(
        {
          kind: 'userSpotClose',
          correlation: 1n,
          operation: { high: 1n, low: 1n },
          sourceNodeRid: 'node-a',
          sourceNodeGeneration: 1n,
          target: {
            spotId,
            objectGeneration: ready.objectGeneration,
            targetNodeRid: 'node-b',
            targetNodeGeneration: 2n,
            authorityOwnerGeneration: ready.authorityOwnerGeneration,
            expectedStoreVersion: ready.storeVersion.value,
            ...scenario.target(ready)
          },
          deadlineUnixMs: BigInt(Date.now() + 1_000)
        } as never,
        async () => {
          ownerCalls++;
          return true;
        }
      )
      .then(
        () => undefined,
        (failure: unknown) => failure
      );
    assert.ok(error instanceof ZLinkFrameworkException, scenario.name);
    const reply = internalFrameworkWireReply(error);
    assert.equal(reply.failureCode, scenario.failureCode, scenario.name);
    const source = wireReplyFailureException(
      reply.terminalResult,
      reply.failureCode,
      scenario.name
    );
    assert.equal(source.kind, scenario.sourceKind, scenario.name);
    assert.equal(ownerCalls, 0, scenario.name);
    assert.equal((await base.readAuthority(authorityKey(spotId))).kind, 'snapshot', scenario.name);
  }
});

test('local manager Close classifies an owner node change as 34 through the same fence', async () => {
  const base = authority(new Set(['mesh:node-b:2:owner-b:2']));
  const ready = await createActive(base, 'classify-local-owner', target('node-b', 'owner-b'));
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(base),
    store: base,
    target: async () => undefined
  });
  const error = await coordinator
    .resolveCloseTarget({
      spotId: 'classify-local-owner',
      objectGeneration: ready.objectGeneration,
      meshName: 'mesh',
      nodeRid: 'node-c'
    })
    .then(
      () => undefined,
      (failure: unknown) => failure
    );
  assert.ok(error instanceof ZLinkFrameworkException);
  assert.equal(internalFrameworkWireReply(error).failureCode, code.spotMoving);
  assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
});

test('aggregate prepare reserves one typed bundle until aggregate commit or abort', async () => {
  const live = new Set(['mesh:node-a:1:owner-a:1', 'mesh:node-b:2:owner-b:2']);
  const store = authority(live);
  const first = await createActive(store, 'aggregate-a', target('node-a', 'owner-a'));
  const second = await createActive(store, 'aggregate-b', target('node-a', 'owner-a'));
  const aggregateId = { value: '33333333-3333-4333-8333-333333333333' } as ZLinkAggregateId;
  const capacity = {
    actors: 0,
    spots: 2,
    spotType: {
      objectKind: 'user_spot' as const,
      stableType: 'room',
      count: 2
    }
  };
  const prepared = await store.prepareAggregate({
    aggregateId,
    aggregateGeneration: 1n,
    participants: [
      {
        authorityKey: authorityKey('aggregate-a'),
        expectedStoreVersion: first.storeVersion,
        ownerTransition: 'newOwner',
        authorityPayload: Buffer.from(first.payload),
        membershipMutation: Buffer.from('membership-a')
      },
      {
        authorityKey: authorityKey('aggregate-b'),
        expectedStoreVersion: second.storeVersion,
        ownerTransition: 'newOwner',
        authorityPayload: Buffer.from(second.payload),
        membershipMutation: Buffer.from('membership-b')
      }
    ],
    targetDescriptor: { meshName: 'mesh', rid: 'node-b' },
    targetDescriptorLifecycleGeneration: 2n,
    capacity,
    targetOwner: owner('owner-b', 2n)
  });
  assert.equal(prepared.kind, 'prepared');
  if (prepared.kind !== 'prepared') return;
  assert.deepEqual(await store.commitAggregate(prepared.fence), { kind: 'committed' });
});

function authority(live: Set<string>) {
  const ownerLive = (token: ZLinkLocationOwnerToken) =>
    [...live].some((value) => value.endsWith(`:${token.ownerId}:${token.leaseGeneration}`));
  return Object.assign(
    new ZLinkInMemoryAuthorityStore(
      {
        isOwnerLive: ownerLive,
        isTargetLive(descriptor, lifecycle, token) {
          return live.has(
            `${descriptor.meshName}:${descriptor.rid}:${lifecycle}:${token.ownerId}:${token.leaseGeneration}`
          );
        }
      },
      () => new Date(100)
    ),
    {
      leaseTracker: { isOwnerTokenLive: async (token: ZLinkLocationOwnerToken) => ownerLive(token) }
    }
  );
}

function creationLeaseTracker(store: object): Pick<ZLinkOwnerLeaseTracker, 'isOwnerTokenLive'> {
  if ('readOwnerLease' in store)
    return new ZLinkOwnerLeaseTracker({ store: store as ZLinkOwnerLeaseStore });
  return (store as ReturnType<typeof authority>).leaseTracker;
}

test('provider aggregate publishes the preparing state before prepared', async (t) => {
  const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
  const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
  const source = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
  const destination = await writeTargetDescriptor(store, 'owner-b', 'node-b', 60_000);
  const key = authorityKey('aggregate-state');
  const active = await createActive(store, 'aggregate-state', {
    meshName: 'mesh',
    nodeRid: source.rid,
    nodeLifecycleGeneration: source.lifecycleGeneration,
    owner: owner(source.ownerId, source.leaseGeneration)
  });
  const aggregateId = { value: '55555555-5555-4555-8555-555555555555' } as ZLinkAggregateId;
  const aggregateRow = `${PROVIDER_STORAGE_NAMESPACE_PREFIX}aggregate:${aggregateId.value}:1`;
  const write = provider.write.bind(provider);
  const states = new Set<unknown>();
  t.mock.method(provider, 'write', async (...args: Parameters<typeof write>) => {
    const result = await write(...args);
    if (result.kind === 'applied') {
      for (const mutation of args[0].mutations) {
        if (mutation.kind === 'put' && mutation.key.value === aggregateRow) {
          states.add(JSON.parse(Buffer.from(mutation.bytes).toString('utf8')).state);
        }
      }
    }
    return result;
  });

  const prepared = await store.prepareAggregate({
    aggregateId,
    aggregateGeneration: 1n,
    participants: [
      {
        authorityKey: key,
        expectedStoreVersion: active.storeVersion,
        ownerTransition: 'newOwner',
        authorityPayload: Buffer.from(active.payload),
        membershipMutation: Buffer.from('aggregate-membership')
      }
    ],
    targetDescriptor: { meshName: 'mesh', rid: destination.rid },
    targetDescriptorLifecycleGeneration: destination.lifecycleGeneration,
    capacity: userSpotCapacity('room'),
    targetOwner: owner(destination.ownerId, destination.leaseGeneration)
  });

  assert.equal(prepared.kind, 'prepared');
  assert.deepEqual([...states], ['preparing', 'prepared']);
  const visible = await store.readAuthority(key);
  assert.equal(visible.kind, 'snapshot');
  assert.deepEqual(visible.storeVersion, active.storeVersion);

  const authorityRow = storeKey(opaqueRecordPreimage('authority', 'spot', 'aggregate-state'));
  const stored = await provider.read(authorityRow);
  assert.equal(stored.kind, 'found');
  const record = JSON.parse(Buffer.from(stored.value.bytes).toString('utf8'));
  delete record.visibleStoreVersion;
  const corrupted = await write({
    conditions: [{ kind: 'version', key: authorityRow, expected: stored.value.version }],
    mutations: [{ kind: 'put', key: authorityRow, bytes: Buffer.from(JSON.stringify(record)) }]
  });
  assert.equal(corrupted.kind, 'applied');
  await assert.rejects(store.readAuthority(key), (error: unknown) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal(error.kind, ZLinkFrameworkErrorKind.DataLost);
    assert.ok(error.cause instanceof Error);
    assert.match(error.cause.message, /missing visibleStoreVersion/);
    return true;
  });
});

for (const boundary of ['attempts', 'elapsed time', 'cancellation', 'target lease loss'] as const) {
  const description =
    boundary === 'cancellation' || boundary === 'target lease loss'
      ? `provider aggregate commit retains its ${boundary} terminal`
      : `provider aggregate commit remains prepared beyond its former ${boundary} boundary`;
  test(description, async (t) => {
    const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
    const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
    const source = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
    const destination = await writeTargetDescriptor(store, 'owner-b', 'node-b', 60_000);
    const active = await createActive(store, 'aggregate-retry', {
      meshName: 'mesh',
      nodeRid: source.rid,
      nodeLifecycleGeneration: source.lifecycleGeneration,
      owner: owner(source.ownerId, source.leaseGeneration)
    });
    const prepared = await store.prepareAggregate({
      aggregateId: { value: '44444444-4444-4444-8444-444444444444' } as ZLinkAggregateId,
      aggregateGeneration: 1n,
      participants: [
        {
          authorityKey: authorityKey('aggregate-retry'),
          expectedStoreVersion: active.storeVersion,
          ownerTransition: 'newOwner',
          authorityPayload: Buffer.from(active.payload),
          membershipMutation: Buffer.from('retry-membership')
        }
      ],
      targetDescriptor: { meshName: 'mesh', rid: destination.rid },
      targetDescriptorLifecycleGeneration: destination.lifecycleGeneration,
      capacity: userSpotCapacity('room'),
      targetOwner: owner(destination.ownerId, destination.leaseGeneration)
    });
    assert.equal(prepared.kind, 'prepared');
    if (prepared.kind !== 'prepared') throw new Error('aggregate was not prepared');
    let attempts = 0;
    let clock = 0;
    const cancellation = new AbortController();
    const cancellationFailure = new Error('aggregate commit cancelled');
    if (boundary === 'cancellation') {
      const read = provider.read.bind(provider);
      t.mock.method(provider, 'read', (key: Parameters<typeof read>[0]) => read(key));
    }
    t.mock.method(performance, 'now', () => clock);
    // Advance existing retry timers without introducing real-time ordering into the test.
    t.mock.method(globalThis, 'setTimeout', (callback: () => void) => {
      queueMicrotask(callback);
      return undefined;
    });
    const write = provider.write.bind(provider);
    t.mock.method(provider, 'write', async (...args: Parameters<typeof write>) => {
      const isCommit = args[0].mutations.some(
        (mutation) =>
          mutation.kind === 'put' &&
          Buffer.from(mutation.bytes).toString().includes('"state":"committed"')
      );
      if (isCommit) {
        attempts++;
        if (boundary === 'elapsed time') clock = 5_001;
        if (boundary === 'cancellation') cancellation.abort(cancellationFailure);
        if (boundary === 'target lease loss') {
          assert.equal(
            await store.releaseOwnerLease(owner(destination.ownerId, destination.leaseGeneration)),
            'released'
          );
        }
        if (attempts <= 65) return { kind: 'conflict' as const };
      }
      return await write(...args);
    });
    if (boundary === 'cancellation') {
      await assert.rejects(
        store.commitAggregate(prepared.fence, cancellation.signal),
        (error) => error === cancellationFailure
      );
      assert.equal(attempts, 1);
    } else if (boundary === 'target lease loss') {
      assert.deepEqual(await store.commitAggregate(prepared.fence), { kind: 'stale' });
      assert.equal(attempts, 1);
    } else {
      assert.deepEqual(await store.commitAggregate(prepared.fence), { kind: 'committed' });
      assert.equal(attempts, 66);
    }
  });
}

async function writeActorTargetDescriptor(
  store: ZLinkInMemoryLocationRepository,
  ownerId: string,
  nodeRid: string,
  leaseTtlMs: number
) {
  const descriptor = await writeTargetDescriptor(store, ownerId, nodeRid, leaseTtlMs);
  assert.equal(
    await store.removeMeshNode(
      { meshName: descriptor.meshName, rid: descriptor.rid },
      owner(descriptor.ownerId, descriptor.leaseGeneration)
    ),
    ZLinkLocationWriteStatus.Stored
  );
  const actorDescriptor = {
    ...descriptor,
    objectCapabilities: [
      ...descriptor.objectCapabilities,
      {
        objectKind: 'actor' as const,
        stableType: 'player',
        policy: 'disabled' as const,
        hasSnapshotAdapter: false,
        entryAccepted: false,
        limit: 0
      }
    ],
    populationCapacity: {
      ...descriptor.populationCapacity,
      actors: { active: 0, reserved: 0, limit: 2 }
    }
  };
  assert.equal(
    (await store.updateMeshNode(actorDescriptor, ZLinkLocationWriteIntent.NewClaim)).status,
    ZLinkLocationWriteStatus.Stored
  );
  return actorDescriptor;
}

async function createThroughLiveDescriptor(
  store: ZLinkInMemoryLocationRepository,
  spotId: string,
  ownerLeaseStore: ZLinkOwnerLeaseStore = store
) {
  const tracker = new ZLinkOwnerLeaseTracker({ store: ownerLeaseStore });
  const liveRows = new ZLinkLiveRowFilter();
  let selected:
    | { meshName: string; nodeRid: string; nodeGeneration: bigint; owner: ZLinkLocationOwnerToken }
    | undefined;
  const coordinator = new ZLinkUserSpotCreationCoordinator({
    leaseTracker: creationLeaseTracker(store),
    store,
    targetHost: () =>
      selected === undefined
        ? undefined
        : {
            meshName: selected.meshName,
            nodeRid: selected.nodeRid,
            nodeGeneration: selected.nodeGeneration,
            owner: () => selected!.owner,
            state: () => 1,
            canHostSpot: () => true
          },
    target: async () => {
      const descriptors = await liveRows.filter(
        (await store.listMeshNodes('mesh')).items,
        (descriptor, signal) => tracker.isOwnerTokenLive(descriptor, signal)
      );
      const descriptor = descriptors[0];
      if (descriptor === undefined) return undefined;
      selected = {
        meshName: descriptor.meshName,
        nodeRid: descriptor.rid,
        nodeGeneration: descriptor.lifecycleGeneration,
        owner: owner(descriptor.ownerId, descriptor.leaseGeneration)
      };
      return {
        ...selected,
        descriptorRevision: descriptor.descriptorRevision,
        isLocal: true
      };
    }
  });
  return await coordinator.getOrCreate(
    {
      meshName: 'mesh',
      spotId,
      stableType: 'room',
      requestPayload: Buffer.from('create'),
      timeoutMs: 1_000
    },
    async (selected) => ({
      spotId,
      state: ZLinkSpotCreateState.Created,
      target: selected
    })
  );
}

function localTargetHost(
  nodeRid: string,
  nodeGeneration: bigint,
  ownerToken: ZLinkLocationOwnerToken
) {
  return () => ({
    meshName: 'mesh',
    nodeRid,
    nodeGeneration,
    owner: () => ownerToken,
    state: () => 1,
    canHostSpot: () => true
  });
}

function target(rid: string, ownerId: string): ZLinkObjectCreationTarget {
  const generation = rid === 'node-a' ? 1n : 2n;
  return {
    meshName: 'mesh',
    nodeRid: rid,
    nodeLifecycleGeneration: generation,
    owner: owner(ownerId, generation)
  };
}

function actorAuthorityPayload(
  actorId: string,
  placement: ZLinkObjectCreationTarget,
  state: 'creating' | 'ready'
): Buffer {
  return encodeActorAuthorityPayload({
    state,
    stableType: 'player',
    actorId,
    currentSpotId: `${placement.nodeRid}-entry`,
    currentSpotGeneration: 1n,
    currentSpotKind: ZLinkSpotKind.Entry,
    ownerId: placement.owner.ownerId,
    ownerLeaseGeneration: placement.owner.leaseGeneration,
    meshName: placement.meshName,
    nodeRid: placement.nodeRid,
    nodeGeneration: placement.nodeLifecycleGeneration
  });
}

async function createReadyMember(
  store: Pick<ZLinkInMemoryAuthorityStore, 'reserve' | 'commit'>,
  actorId: string,
  spotId: string,
  spotGeneration: bigint,
  placement: ZLinkObjectCreationTarget
): Promise<void> {
  const request = {
    key: { kind: 'actor' as const, globalId: actorId },
    intent: {
      stableType: 'player',
      requestBytes: Buffer.alloc(10, 2)
    },
    target: placement,
    creatingPayload: actorAuthorityPayload(actorId, placement, 'creating'),
    capacity: { actors: 1, spots: 0 }
  };
  const reserved = await store.reserve(request);
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') throw new Error('Actor member reservation missing');
  const committed = await store.commit({
    key: request.key,
    target: placement,
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    readyPayload: encodeActorAuthorityPayload({
      state: 'ready',
      stableType: 'player',
      actorId,
      currentSpotKind: ZLinkSpotKind.User,
      currentSpotId: spotId,
      currentSpotGeneration: spotGeneration,
      ownerId: placement.owner.ownerId,
      ownerLeaseGeneration: placement.owner.leaseGeneration,
      meshName: placement.meshName,
      nodeRid: String(placement.nodeRid),
      nodeGeneration: placement.nodeLifecycleGeneration
    })
  });
  assert.equal(committed.kind, 'committed');
}

/** A local owner Close: commits Closing, finishes local cleanup, then releases authority. */
async function closeOwnerWithAuthority(
  _spot: unknown,
  beginAuthority: (onCommitted: () => void) => Promise<{ release(): Promise<void> }>
): Promise<boolean> {
  const authority = await beginAuthority(() => undefined);
  await authority.release();
  return true;
}

function authorityKey(value: string): ZLinkAuthorityKey {
  return encodeAuthorityKey('user_spot', value);
}

function owner(ownerId: string, generation: bigint): ZLinkLocationOwnerToken {
  return { ownerId, leaseGeneration: generation };
}

/** A Ready User Spot whose owner lease ends at 200, and the request that creates it again. */
async function endedSpotRequest(
  store: ZLinkLocationStoreRepository,
  ownerId: string,
  target: ZLinkObjectCreationTarget
) {
  const descriptor = await writeTargetDescriptor(store, ownerId, `${ownerId}-node`, 100);
  const spotId = `${ownerId}-spot`;
  await createActive(store, spotId, {
    meshName: descriptor.meshName,
    nodeRid: descriptor.rid,
    nodeLifecycleGeneration: descriptor.lifecycleGeneration,
    owner: owner(descriptor.ownerId, descriptor.leaseGeneration)
  });
  // The host that creates it again is the last one that claimed a lease.
  assert.equal((await store.claimOwnerLease(`${ownerId}-requester`, 600_000)).kind, 'claimed');
  return reserveRequest(spotId, target);
}

async function assertReleaseWaits(
  store: ZLinkLocationStoreRepository,
  request: ReturnType<typeof reserveRequest>
) {
  await assert.rejects(
    store.reserve(request),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
}

function createDeferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

test('capacity Store observations follow reserve commit external polling and failed reads', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  let fail = false;
  let reads = 0;
  const watched = {
    read: provider.read.bind(provider),
    write: provider.write.bind(provider),
    scan: async (...args: Parameters<typeof provider.scan>) => {
      reads++;
      if (fail && args[0].prefix.startsWith('zlink:v12:capacity\0'))
        throw new Error('capacity read failed');
      return provider.scan(...args);
    }
  };
  const store = new ZLinkLocationStoreRepository(watched);
  const other = new ZLinkLocationStoreRepository(provider);
  const descriptor = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60_000);
  assert.equal((await other.claimOwnerLease('owner-b', 60_000)).kind, 'claimed');
  const limits = {
    ...descriptor.populationCapacity,
    spots: { active: 0, reserved: 0, limit: 8 },
    spotTypes: descriptor.populationCapacity.spotTypes.map((type) => ({ ...type, limit: 8 }))
  };
  await store.updateMeshNode(
    { ...descriptor, populationCapacity: limits, descriptorRevision: 2n },
    ZLinkLocationWriteIntent.Renew
  );
  const key = { meshName: 'mesh', rid: 'node-a' };
  assert.equal(store.confirmedCapacity(key, limits), undefined);
  reads = 0;
  assert.equal(store.confirmedCapacity(key, limits), undefined);
  assert.equal(reads, 0);
  const placement = target('node-a', 'owner-a');
  const first = await store.reserve(reserveRequest('capacity-one', placement));
  assert.equal(first.kind, 'reserved');
  if (first.kind !== 'reserved') throw new Error('missing reservation');
  await store.listMeshNodes('mesh');
  assert.equal(store.confirmedCapacity(key, limits)?.spots.reserved, 1);
  assert.equal(store.confirmedCapacity(key, limits)?.spotTypes[0]?.reserved, 1);
  assert.equal(store.confirmedCapacity(key, limits)?.spots.limit, 8);
  assert.equal(
    (
      await store.commit({
        key: { kind: 'user_spot', globalId: 'capacity-one' },
        reservationId: first.reservationId,
        expectedStoreVersion: first.creating.storeVersion.value,
        target: placement,
        readyPayload: userSpotAuthorityPayload('capacity-one', placement, 'ready')
      })
    ).kind,
    'committed'
  );
  await store.listMeshNodes('mesh');
  assert.equal(store.confirmedCapacity(key, limits)?.spots.active, 1);
  assert.equal(store.confirmedCapacity(key, limits)?.spots.reserved, 0);
  assert.equal((await other.reserve(reserveRequest('capacity-two', placement))).kind, 'reserved');
  assert.equal(store.confirmedCapacity(key, limits)?.spots.reserved, 0);
  // RouteMesh polling uses this descriptor query, whose existing capacity read is also the observation.
  await store.listMeshNodes('mesh');
  assert.equal(store.confirmedCapacity(key, limits)?.spots.reserved, 1);
  assert.equal(store.confirmedCapacity(key, limits)?.spotTypes[0]?.active, 1);
  const saved = store.confirmedCapacity(key, limits);
  reads = 0;
  store.confirmedCapacity(key, limits);
  assert.equal(reads, 0);
  fail = true;
  await assert.rejects(
    store.listMeshNodes('mesh'),
    /capacity read failed|provider is unavailable/i
  );
  assert.deepEqual(store.confirmedCapacity(key, limits), saved);
  fail = false;
  assert.equal(await store.removeMeshNode(key, placement.owner), ZLinkLocationWriteStatus.Stored);
  assert.equal(store.confirmedCapacity(key, limits), undefined);
});

for (const outcome of ['abort', 'commit'] as const) {
  test(`provider aggregate marker ${outcome} retains canonical relocation and terminal cleanup omits aggregate`, async () => {
    const provider = createEmptyInMemoryLocationStoreForTesting(() => new Date(100));
    const store = new ZLinkLocationStoreRepository(provider, () => new Date(100));
    const source = await writeTargetDescriptor(store, 'owner-a', 'node-a', 60000);
    const destination = await writeTargetDescriptor(store, 'owner-b', 'node-b', 60000);
    const key = authorityKey('canonical-relocation');
    const active = await createActive(store, 'canonical-relocation', {
      meshName: 'mesh',
      nodeRid: source.rid,
      nodeLifecycleGeneration: source.lifecycleGeneration,
      owner: owner(source.ownerId, source.leaseGeneration)
    });
    const fence = {
      nodeRid: Buffer.from(String(source.rid)).toString('hex'),
      nodeGeneration: source.lifecycleGeneration,
      ownerId: source.ownerId,
      ownerLeaseGeneration: source.leaseGeneration
    };
    const relocation = {
      relocationId: '11111111-1111-4111-8111-111111111111',
      phase: 'captured' as const,
      source: fence,
      target: null,
      coordinator: { ...fence, expectedStoreVersion: active.storeVersion.value },
      sourceInventorySha256: 'a'.repeat(64),
      applicationVersion: 9007199254740993n
    };
    const updated = await store.compareExchangeAuthority(key, active.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: active.payload,
      relocation
    });
    assert.equal(updated.kind, 'stored');
    if (updated.kind !== 'stored') throw new Error('phase CAS failed');
    const prepared = await store.prepareAggregate({
      aggregateId: { value: relocation.relocationId } as ZLinkAggregateId,
      aggregateGeneration: 1n,
      participants: [
        {
          authorityKey: key,
          expectedStoreVersion: updated.storeVersion,
          ownerTransition: 'newOwner',
          authorityPayload: Buffer.from(active.payload),
          membershipMutation: Buffer.from('membership')
        }
      ],
      targetDescriptor: { meshName: 'mesh', rid: destination.rid },
      targetDescriptorLifecycleGeneration: destination.lifecycleGeneration,
      capacity: userSpotCapacity('room'),
      targetOwner: owner(destination.ownerId, destination.leaseGeneration)
    });
    assert.equal(prepared.kind, 'prepared');
    if (prepared.kind !== 'prepared') throw new Error('aggregate prepare failed');
    const rowKey = storeKey(opaqueRecordPreimage('authority', 'spot', 'canonical-relocation'));
    const raw = await provider.read(rowKey);
    if (raw.kind !== 'found') throw new Error('authority is missing');
    const json = JSON.parse(Buffer.from(raw.value.bytes).toString());
    assert.equal(json.aggregate.aggregateId, relocation.relocationId);
    assert.equal(json.aggregate.relocation.phase, 'captured');
    assert.equal(
      json.aggregate.relocation.coordinator.expectedStoreVersion,
      active.storeVersion.value
    );
    const projected = await store.readAuthority(key);
    assert.equal(projected.kind, 'snapshot');
    if (projected.kind !== 'snapshot') throw new Error('authority is missing');
    assert.deepEqual(projected.relocation, relocation);
    if (outcome === 'abort') {
      assert.equal((await store.abortAggregate(prepared.fence)).kind, 'aborted');
      const afterAbort = await store.readAuthority(key);
      if (afterAbort.kind !== 'snapshot') throw new Error('authority is missing');
      assert.equal(afterAbort.relocation, undefined);
      const final = await provider.read(rowKey);
      if (final.kind !== 'found') throw new Error('authority is missing');
      assert.equal(JSON.parse(Buffer.from(final.value.bytes).toString()).aggregate, undefined);
      return;
    }
    assert.equal((await store.commitAggregate(prepared.fence)).kind, 'committed');
    const afterCommit = await store.readAuthority(key);
    if (afterCommit.kind !== 'snapshot') throw new Error('authority is missing');
    assert.deepEqual(afterCommit.relocation, relocation);
    const cleanup = await store.compareExchangeAuthority(key, afterCommit.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: afterCommit.payload,
      relocation: null
    });
    assert.equal(cleanup.kind, 'stored');
    const final = await provider.read(rowKey);
    if (final.kind !== 'found') throw new Error('authority is missing');
    assert.equal(JSON.parse(Buffer.from(final.value.bytes).toString()).aggregate, undefined);
  });
}
