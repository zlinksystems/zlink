import { awaitWithAbort } from '../abort';
import {
  DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
  createObjectOperationDeadline,
  readCreationAuthority
} from './object-operation-deadline';
import type { ZLinkOwnerLeaseTracker } from '../locations/lease-tracker';
import { waitForAuthorityChange } from '../locations/authority-observation';
import { sameAuthorityIncarnation } from '../locations/lifecycle-runtime';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKindFromWireReply,
  wireReplyFailureException
} from '../framework-errors-internal';
import { RequestResult } from '../backend/runtime-values';
import type { ActorRef, RoutingId, ZLinkActorCreateResult } from '../../contracts';
import { ZLinkSpotKind } from '../../contracts';
import { CREATION_TERMINAL_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import type {
  ZLinkAuthoritySnapshot,
  ZLinkCreationOperationIdentity,
  ZLinkLocationOwnerToken
} from '../locations/internal-location-contracts';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { randomOperationId } from '../locations/creation-operation-id';
import { diagnosticTextOrAbsent } from '../diagnostics/diagnostic-text';
import type {
  ServiceActorCreateRecord,
  ServiceActorRouteFence,
  ServiceUserSpotReservationFence
} from '../foundation/service-stateful-wire-codec';
import type { ServiceUserSpotOperationResult } from '../foundation/service-stateful-runtime';
import {
  decodeActorAuthorityIdentity,
  encodeActorAuthorityIdentity
} from '../actors/actor-authority-publication';
import { readCreationRequest } from '../locations/creation-request-record';
import {
  decodeCreationOperationTerminalV1,
  encodeCreationOperationTerminalV1,
  enumWireFrameworkErrorCode,
  enumWireRequestTerminalResult
} from '../protocol/service_wire_codec.generated';

const CREATION_TERMINAL_CODEC_CONTEXT = {
  effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: CREATION_TERMINAL_ENVELOPE_MAX_BYTES,
  effectiveCompleteMessageBytes: CREATION_TERMINAL_ENVELOPE_MAX_BYTES
} as const;

export interface ZLinkActorPlacementTarget {
  readonly meshName: string;
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
  readonly entrySpotId: string;
  readonly owner: ZLinkLocationOwnerToken;
  readonly isLocal: boolean;
  readonly sourceNodeRid: RoutingId;
  readonly sourceNodeGeneration: bigint;
}

export interface ZLinkActorPlacementCoordinatorOptions {
  readonly leaseTracker: Pick<ZLinkOwnerLeaseTracker, 'isOwnerTokenLive'>;
  readonly store: ZLinkObjectCreationStore & ZLinkAuthorityStore;
  readonly target: (
    meshName: string | undefined,
    stableType: string,
    signal?: AbortSignal,
    excludedHostRuns?: ReadonlyMap<string, bigint>
  ) => Promise<ZLinkActorPlacementTarget | undefined>;
  readonly remoteCreate: (
    meshName: string,
    targetNodeRid: string,
    request: Omit<ServiceActorCreateRecord, 'kind' | 'correlation'>,
    timeoutMs: number
  ) => Promise<ServiceUserSpotOperationResult>;
  readonly decodeRemoteReply?: (payload: Uint8Array) => unknown;
}

export class ZLinkActorPlacementCoordinator {
  constructor(readonly options: ZLinkActorPlacementCoordinatorOptions) {}

  async destroy(
    actor: ActorRef,
    timeoutMs: number,
    send: (meshName: string, fence: ServiceActorRouteFence) => Promise<void>,
    signal?: AbortSignal
  ): Promise<boolean> {
    const deadline = createObjectOperationDeadline(timeoutMs, 'Actor destroy', signal);
    const key = encodeAuthorityKey('actor', actor.actorId);
    const store = this.options.store;
    try {
      const current = await store.readAuthority(key, deadline.signal);
      deadline.signal.throwIfAborted();
      if (current.kind === 'missing') return false;
      if (current.objectGeneration !== actor.objectGeneration) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorGenerationStale,
          `Actor '${actor.actorId}' generation is stale.`
        );
      }
      if (current.relocation !== undefined) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorMoving,
          `Actor '${actor.actorId}' is sealed for relocation.`
        );
      }
      const { descriptor, descriptorLifecycleGeneration, state } = current.allocation;
      if (state !== 'active') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          `Actor '${actor.actorId}' has no active owner route.`
        );
      }
      await awaitWithAbort(
        send(descriptor.meshName, {
          actor: {
            actorId: actor.actorId,
            generation: current.objectGeneration,
            nodeRid: String(descriptor.rid)
          },
          targetNodeGeneration: descriptorLifecycleGeneration,
          authorityOwnerGeneration: current.authorityOwnerGeneration,
          ownerLeaseGeneration: current.ownerLeaseGeneration
        }),
        deadline.signal
      );
      for (;;) {
        const observed = await store.readAuthority(key, deadline.signal);
        deadline.signal.throwIfAborted();
        if (observed.kind === 'missing' || observed.objectGeneration > current.objectGeneration) {
          return true;
        }
        if (
          observed.objectGeneration === current.objectGeneration &&
          observed.allocation.state === 'active' &&
          decodeActorAuthorityIdentity(observed.payload, observed.objectGeneration)?.state ===
            'closing' &&
          (await store.releaseEndedReservation?.(
            key,
            observed.storeVersion.value,
            deadline.signal
          )) === true
        ) {
          return true;
        }
        await waitForAuthorityChange(deadline.signal);
      }
    } catch (error) {
      deadline.signal.throwIfAborted();
      throw error;
    } finally {
      deadline.close();
    }
  }

  async create(
    actorId: string,
    stableType: string,
    createOnly: boolean,
    meshName: string | undefined,
    requestPayload: Uint8Array,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<ZLinkActorCreateResult> {
    const deadlineUnixMs = Date.now() + timeoutMs;
    const remainingMs = Math.max(0, deadlineUnixMs - Date.now());
    const deadline = createObjectOperationDeadline(remainingMs, 'Actor creation', signal);
    const deadlineMs = performance.now() + remainingMs;
    const excludedHostRuns = new Map<string, bigint>();
    const operationId = randomOperationId();
    try {
      for (;;) {
        const current = await this.options.store.readAuthority(
          encodeAuthorityKey('actor', actorId),
          deadline.signal
        );
        if (current.kind === 'snapshot' && current.allocation.state === 'active') {
          const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
          if (
            identity?.actor.actorId === actorId &&
            current.allocation.stableType === stableType &&
            (identity.state === 'closing' || (!createOnly && identity.state === 'ready')) &&
            (await this.options.leaseTracker.isOwnerTokenLive(
              { ownerId: current.ownerId, leaseGeneration: current.ownerLeaseGeneration },
              deadline.signal
            ))
          ) {
            requireGetOrCreate(actorId, createOnly);
            if (identity.state === 'ready') {
              return {
                status: 'existing',
                actor: withActorAuthorityFence(identity.actor, current)
              };
            }
            await waitForAuthorityChange(deadline.signal);
            continue;
          }
        }
        const target = await this.options.target(
          meshName,
          stableType,
          deadline.signal,
          excludedHostRuns
        );
        if (target === undefined) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
            `No eligible Actor placement target is ready for '${stableType}'.`,
            true
          );
        }
        const creatingPayload = encodeActorAuthorityIdentity({
          actorType: stableType,
          actor: {
            actorId,
            objectGeneration: 1n,
            meshName: target.meshName,
            nodeRid: target.nodeRid
          },
          meshName: target.meshName,
          ownerNodeGeneration: target.nodeGeneration,
          owner: target.owner,
          state: 'creating',
          spotId: target.entrySpotId,
          spotGeneration: target.nodeGeneration,
          spotKind: ZLinkSpotKind.Entry
        });
        const reserved = await this.options.store.reserve(
          {
            key: { kind: 'actor', globalId: actorId },
            intent: { stableType, requestBytes: requestPayload },
            target: reservationTarget(target),
            creatingPayload,
            capacity: { actors: 1, spots: 0 }
          },
          deadline.signal,
          BigInt(deadlineUnixMs)
        );
        if (reserved.kind === 'alreadyExists') requireGetOrCreate(actorId, createOnly);
        if (reserved.kind === 'typeMismatch') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ActorTypeMismatch,
            `Actor '${actorId}' is registered with another stable type.`
          );
        }
        if (reserved.kind === 'placementCapacityExhausted') {
          excludedHostRuns.set(encodeRoutingIdStorageHex(target.nodeRid), target.nodeGeneration);
          continue;
        }
        if (reserved.kind === 'alreadyExists' || reserved.kind === 'conflict') {
          await waitForAuthorityChange(deadline.signal);
          continue;
        }
        if (reserved.kind !== 'reserved') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
            `Actor '${actorId}' reservation failed with '${reserved.kind}'.`,
            true
          );
        }
        const operation: ZLinkCreationOperationIdentity = {
          sourceNodeRid: target.sourceNodeRid,
          sourceNodeGeneration: target.sourceNodeGeneration,
          operationId
        };
        let remote: ServiceUserSpotOperationResult;
        try {
          remote = await awaitWithAbort(
            (async () => {
              let result: ServiceUserSpotOperationResult | undefined;
              let transportFailure: unknown;
              try {
                result = await this.options.remoteCreate(
                  target.meshName,
                  String(target.nodeRid),
                  actorCreateRecord(
                    actorId,
                    stableType,
                    reserved.creating,
                    target,
                    deadlineUnixMs,
                    operation
                  ),
                  Math.max(1, Math.ceil(deadlineMs - performance.now()))
                );
              } catch (error) {
                transportFailure = error;
              }
              if (result === undefined || !isCompletedActorCreate(result)) {
                const retained = await this.options.store.readCreationTerminal(operation);
                if (retained.kind === 'found') {
                  result = remoteActorCreateResult(
                    retained.terminalEnvelope,
                    String(target.nodeRid)
                  );
                }
              }
              if (result === undefined) throw transportFailure;
              return result;
            })(),
            deadline.signal
          );
        } catch (error) {
          if (deadline.signal.aborted) throw deadline.signal.reason ?? error;
          throw error;
        }
        if (
          internalFrameworkErrorKindFromWireReply(remote.terminalResult, remote.failureCode) ===
          ZLinkFrameworkInternalErrorKind.RouteNotConnected
        ) {
          //  The target refused before the callback and cancelled its reservation
          //  (Actor model §6.3); exclude this host run like a Reserve failure.
          excludedHostRuns.set(encodeRoutingIdStorageHex(target.nodeRid), target.nodeGeneration);
          continue;
        }
        if (remote.terminalResult !== RequestResult.Ok || remote.failureCode !== 0) {
          //  Classify the (terminal, fine failure code) pair via the shared
          //  ownership-aware translator instead of collapsing every non-OK
          //  remote create to InternalFailure (spec 32-framework-error-model:
          //  83-118, 99-108). Backpressured(113) still surfaces as target
          //  placement capacity -> Unavailable through the shared path.
          throw wireReplyFailureException(
            remote.terminalResult,
            remote.failureCode,
            `Remote Actor '${actorId}' creation failed with result ${remote.terminalResult}, ` +
              `failure code ${remote.failureCode}, and tail ${diagnosticTextOrAbsent(remote.tail?.kind)}.`
          );
        }
        if (remote.tail?.kind !== 'actorCreate') {
          //  An OK terminal whose reply lacks the actorCreate tail is a
          //  protocol violation, not a create failure.
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestProtocolError,
            `Remote Actor '${actorId}' create reply carried tail ` +
              `${diagnosticTextOrAbsent(remote.tail?.kind)} on an OK terminal.`
          );
        }
        if (remote.tail.createResult === 'rejected') {
          return {
            status: 'rejected',
            ...(remote.payload === undefined
              ? {}
              : {
                  reply:
                    this.options.decodeRemoteReply?.(remote.payload.payload) ??
                    Buffer.from(remote.payload.payload)
                })
          };
        }
        const actor = remote.tail.actor;
        if (actor === undefined) {
          //  A created/existing terminal without an ActorRef is a malformed
          //  reply (spec 32-framework-error-model:91-92).
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestProtocolError,
            'Remote Actor create terminal omitted ActorRef.'
          );
        }
        const ref = withActorAuthorityFence(
          {
            actorId: actor.actorId,
            objectGeneration: actor.generation,
            meshName: target.meshName,
            nodeRid: actor.nodeRid as RoutingId
          },
          reserved.creating
        );
        return {
          status: remote.tail.createResult,
          actor: ref,
          ...(remote.payload === undefined
            ? {}
            : {
                reply:
                  this.options.decodeRemoteReply?.(remote.payload.payload) ??
                  Buffer.from(remote.payload.payload)
              })
        };
      }
    } finally {
      deadline.close();
    }
  }

  async handleRemoteCreate(
    record: ServiceActorCreateRecord,
    materialize: (
      requestPayload: Uint8Array,
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<
      | {
          readonly result: 'created';
          readonly actor: ActorRef;
          readonly reply?: Uint8Array;
          readonly onPublished?: (authority: ZLinkAuthoritySnapshot) => void;
          readonly entrySpotId: string;
          readonly entrySpotGeneration: bigint;
        }
      | {
          readonly result: 'rejected';
          readonly reply?: Uint8Array;
          readonly onPublished?: (authority: ZLinkAuthoritySnapshot) => void;
        }
      | { readonly result: 'failed'; readonly error: unknown }
    >,
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult> {
    const key = { kind: 'actor' as const, globalId: record.actorId };
    const current = await readCreationAuthority(
      this.options.store,
      encodeAuthorityKey('actor', record.actorId),
      'Actor creation',
      signal
    );
    if (current.kind !== 'snapshot' || !matchesReservation(current, record)) {
      const retained = await this.options.store.readCreationTerminal(
        terminalPublicationIdentity(record),
        signal
      );
      if (retained.kind === 'found') {
        return remoteActorCreateResult(retained.terminalEnvelope, record.reservation.targetNodeRid);
      }
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        `Actor '${record.actorId}' reservation fence is stale.`,
        true
      );
    }
    const pending = current.pendingCreation!;
    let local: Awaited<ReturnType<typeof materialize>>;
    let completion: Awaited<ReturnType<ZLinkObjectCreationStore['completeCreation']>>;
    try {
      signal.throwIfAborted();
      const requestPayload = await readCreationRequest(this.options.store, pending, signal);
      local =
        requestPayload === undefined
          ? {
              result: 'failed',
              error: createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
                'Actor creation request failed integrity validation.'
              )
            }
          : await awaitWithAbort(materialize(requestPayload, current, signal), signal);
      signal.throwIfAborted();
      if (local.result === 'failed') {
        completion = await this.options.store.completeCreation(
          {
            key,
            reservationId: record.reservation.reservationId,
            expectedStoreVersion: current.storeVersion.value,
            target: creationTarget(current),
            completion: {
              kind: 'failed',
              terminal: terminalPublication(record, encodeActorTerminal({ result: 'failed' }))
            }
          },
          signal
        );
      } else {
        const terminal = encodeActorTerminal(
          local.result === 'created'
            ? { result: 'created', actor: local.actor, reply: local.reply }
            : { result: 'rejected', reply: local.reply }
        );
        completion = await this.options.store.completeCreation(
          {
            key,
            reservationId: record.reservation.reservationId,
            expectedStoreVersion: current.storeVersion.value,
            target: creationTarget(current),
            completion:
              local.result === 'created'
                ? {
                    kind: 'created',
                    readyPayload: encodeActorAuthorityIdentity({
                      actorType: record.stableType,
                      actor: local.actor,
                      meshName: current.allocation.descriptor.meshName,
                      ownerNodeGeneration: current.allocation.descriptorLifecycleGeneration,
                      owner: {
                        ownerId: current.ownerId,
                        leaseGeneration: current.ownerLeaseGeneration
                      },
                      spotId: local.entrySpotId,
                      spotGeneration: local.entrySpotGeneration,
                      spotKind: ZLinkSpotKind.Entry
                    }),
                    terminal: terminalPublication(record, terminal)
                  }
                : {
                    kind: 'rejected',
                    terminal: terminalPublication(record, terminal)
                  }
          },
          signal
        );
      }
    } catch (error) {
      const cleanup = createObjectOperationDeadline(
        DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
        'Actor creation'
      );
      try {
        await this.options.store.abort(
          {
            key,
            reservationId: record.reservation.reservationId,
            expectedStoreVersion: current.storeVersion.value,
            target: creationTarget(current)
          },
          cleanup.signal
        );
      } catch (cleanupError) {
        throw new AggregateError(
          [error, cleanupError],
          `Actor '${record.actorId}' creation and reservation rollback both failed.`
        );
      } finally {
        cleanup.close();
      }
      if (signal.aborted) throw signal.reason;
      throw error;
    }
    if (completion.kind === 'alreadyCompleted' && local.result !== 'created') {
      return remoteActorCreateResult(
        completion.terminal.terminalEnvelope,
        record.reservation.targetNodeRid
      );
    }
    if (local.result === 'failed') {
      if (completion.kind !== 'failed' && completion.kind !== 'alreadyCompleted') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
          `Actor '${record.actorId}' failed creation did not record its terminal.`
        );
      }
      throw local.error;
    }
    if (
      local.result === 'created'
        ? completion.kind !== 'created' && completion.kind !== 'alreadyCompleted'
        : completion.kind !== 'rejected' && completion.kind !== 'alreadyCompleted'
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
        `Actor '${record.actorId}' creation completion lost its reservation.`
      );
    }
    if (local.result === 'created') {
      if (local.onPublished !== undefined) {
        const ready =
          completion.kind === 'created'
            ? completion.ready
            : await this.options.store.readAuthority(
                encodeAuthorityKey(key.kind, key.globalId),
                signal
              );
        if (ready.kind !== 'snapshot' || !sameAuthorityIncarnation(ready, current))
          throw new Error(`Actor '${record.actorId}' completed authority changed incarnation.`);
        local.onPublished(ready);
      }
      return actorResult('created', local.actor, local.reply);
    }
    return actorResult('rejected', undefined, local.reply);
  }
}

function creationTarget(snapshot: ZLinkAuthoritySnapshot) {
  return {
    meshName: snapshot.allocation.descriptor.meshName,
    nodeRid: snapshot.allocation.descriptor.rid,
    nodeLifecycleGeneration: snapshot.allocation.descriptorLifecycleGeneration,
    owner: {
      ownerId: snapshot.ownerId,
      leaseGeneration: snapshot.ownerLeaseGeneration
    }
  };
}

function requireGetOrCreate(actorId: string, createOnly: boolean): void {
  if (createOnly) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ActorAlreadyExists,
      `Actor '${actorId}' already exists.`
    );
  }
}

function withActorAuthorityFence(actor: ActorRef, authority: ZLinkAuthoritySnapshot): ActorRef {
  Object.defineProperties(actor, {
    ownershipGeneration: {
      configurable: false,
      enumerable: false,
      value: authority.authorityOwnerGeneration
    },
    ownerLeaseGeneration: {
      configurable: false,
      enumerable: false,
      value: authority.ownerLeaseGeneration
    }
  });
  return actor;
}

function actorCreateRecord(
  actorId: string,
  stableType: string,
  snapshot: ZLinkAuthoritySnapshot,
  target: ZLinkActorPlacementTarget,
  deadlineUnixMs: number,
  operation: ZLinkCreationOperationIdentity
): Omit<ServiceActorCreateRecord, 'kind' | 'correlation'> {
  const pending = snapshot.pendingCreation;
  if (pending === undefined) throw new Error('Actor reservation omitted Pending creation.');
  return {
    sourceNodeRid: String(operation.sourceNodeRid),
    sourceNodeGeneration: operation.sourceNodeGeneration,
    operation: operation.operationId,
    actorId,
    stableType,
    reservation: reservationFence(snapshot, target, pending.reservationId),
    deadlineUnixMs: BigInt(deadlineUnixMs)
  };
}

function reservationFence(
  snapshot: ZLinkAuthoritySnapshot,
  target: ZLinkActorPlacementTarget,
  reservationId: string
): ServiceUserSpotReservationFence {
  return {
    reservationId,
    expectedStoreVersion: snapshot.storeVersion.value,
    objectGeneration: snapshot.objectGeneration,
    authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
    targetNodeRid: String(target.nodeRid),
    targetNodeGeneration: target.nodeGeneration,
    targetOwnerId: target.owner.ownerId,
    targetOwnerLeaseGeneration: target.owner.leaseGeneration,
    pendingCapacityDelta: 1
  };
}

function reservationTarget(target: ZLinkActorPlacementTarget) {
  return {
    meshName: target.meshName,
    nodeRid: target.nodeRid,
    nodeLifecycleGeneration: target.nodeGeneration,
    owner: target.owner
  };
}

function matchesReservation(
  current: ZLinkAuthoritySnapshot,
  record: ServiceActorCreateRecord
): boolean {
  return (
    current.allocation.state === 'reserved' &&
    current.allocation.objectKind === 'actor' &&
    current.allocation.stableType === record.stableType &&
    current.objectGeneration === record.reservation.objectGeneration &&
    current.authorityOwnerGeneration === record.reservation.authorityOwnerGeneration &&
    routingIdsEqual(current.allocation.descriptor.rid, record.reservation.targetNodeRid) &&
    current.allocation.descriptorLifecycleGeneration === record.reservation.targetNodeGeneration &&
    current.ownerId === record.reservation.targetOwnerId &&
    current.ownerLeaseGeneration === record.reservation.targetOwnerLeaseGeneration &&
    current.storeVersion.value === record.reservation.expectedStoreVersion &&
    current.pendingCreation?.reservationId === record.reservation.reservationId
  );
}

function actorResult(
  createResult: 'existing' | 'created' | 'rejected',
  actor?: ActorRef,
  reply?: Uint8Array
): ServiceUserSpotOperationResult {
  return {
    terminalResult: RequestResult.Ok,
    failureCode: 0,
    tail: {
      kind: 'actorCreate',
      createResult,
      ...(actor === undefined
        ? {}
        : {
            actor: {
              actorId: actor.actorId,
              generation: actor.objectGeneration,
              nodeRid: String(actor.nodeRid)
            }
          })
    },
    ...(reply === undefined
      ? {}
      : {
          payload: {
            packetName: 'ZLinkFrameworkActorCreateReply',
            contentType: 'application/octet-stream',
            payload: Buffer.from(reply)
          }
        })
  };
}

function isCompletedActorCreate(result: ServiceUserSpotOperationResult): boolean {
  return (
    result.terminalResult === RequestResult.Ok &&
    result.failureCode === 0 &&
    result.tail?.kind === 'actorCreate'
  );
}

type ActorTerminal =
  | { readonly result: 'created'; readonly actor: ActorRef; readonly reply?: Uint8Array }
  | { readonly result: 'rejected'; readonly reply?: Uint8Array }
  | { readonly result: 'failed' };

function encodeActorTerminal(terminal: ActorTerminal): Buffer {
  if (terminal.result === 'failed') {
    return Buffer.from(
      encodeCreationOperationTerminalV1(
        {
          terminalResult: 'internalError',
          failureCode: 'actorCreateFailed',
          hasCreation: 'false',
          hasApplicationPayload: 'false'
        },
        CREATION_TERMINAL_CODEC_CONTEXT
      )
    );
  }
  return Buffer.from(
    encodeCreationOperationTerminalV1(
      {
        terminalResult: 'ok',
        failureCode: 'none',
        hasCreation: 'true',
        creation:
          terminal.result === 'rejected'
            ? { createResult: 'rejected' }
            : {
                createResult: 'created',
                actor: {
                  actorId: terminal.actor.actorId,
                  objectGeneration: terminal.actor.objectGeneration
                }
              },
        hasApplicationPayload: terminal.reply === undefined ? 'false' : 'true',
        ...(terminal.reply === undefined
          ? {}
          : {
              applicationPayload: {
                packetName: 'ZLinkFrameworkActorCreateReply',
                contentType: 'application/octet-stream',
                payload: Buffer.from(terminal.reply)
              }
            })
      },
      CREATION_TERMINAL_CODEC_CONTEXT
    )
  );
}

function remoteActorCreateResult(
  terminalEnvelope: Uint8Array,
  targetNodeRid: string
): ServiceUserSpotOperationResult {
  const terminal = decodeCreationOperationTerminalV1(
    terminalEnvelope,
    CREATION_TERMINAL_CODEC_CONTEXT
  );
  const terminalResult = enumWireRequestTerminalResult(terminal.terminalResult);
  const failureCode = enumWireFrameworkErrorCode(terminal.failureCode);
  if (terminal.hasCreation === 'false' || terminal.creation === undefined) {
    return { terminalResult, failureCode };
  }
  const creation = terminal.creation;
  return {
    terminalResult,
    failureCode,
    tail: {
      kind: 'actorCreate',
      createResult: creation.createResult,
      ...(creation.createResult === 'rejected'
        ? {}
        : {
            actor: {
              actorId: creation.actor.actorId,
              generation: creation.actor.objectGeneration,
              nodeRid: targetNodeRid
            }
          })
    },
    ...(terminal.applicationPayload === undefined
      ? {}
      : {
          payload: {
            packetName: terminal.applicationPayload.packetName,
            contentType: terminal.applicationPayload.contentType,
            payload: Buffer.from(terminal.applicationPayload.payload)
          }
        })
  };
}

function terminalPublicationIdentity(
  record: ServiceActorCreateRecord
): ZLinkCreationOperationIdentity {
  return {
    sourceNodeRid: record.sourceNodeRid as RoutingId,
    sourceNodeGeneration: record.sourceNodeGeneration,
    operationId: record.operation
  };
}

function terminalPublication(record: ServiceActorCreateRecord, terminalEnvelope: Uint8Array) {
  return {
    operation: terminalPublicationIdentity(record),
    terminalEnvelope,
    operationDeadline: new Date(Number(record.deadlineUnixMs))
  };
}
