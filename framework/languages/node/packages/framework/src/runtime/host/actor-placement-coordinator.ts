import { awaitWithAbort } from '../abort';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import {
  DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
  createObjectOperationDeadline,
  readCreationAuthority
} from './object-operation-deadline';
import type { ZLinkOwnerLeaseTracker } from '../locations/lease-tracker';
import { waitForAuthorityChange } from '../locations/authority-observation';
import { sameAuthorityIncarnation } from '../locations/lifecycle-runtime';
import { routingIdsEqual } from '../routing-id';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKindFromWireReply,
  wireReplyFailureException
} from '../framework-errors-internal';
import { RequestResult } from '../backend/runtime-values';
import { isZLinkBackendResultError } from '../backend/runtime-values';
import type {
  ActorRef,
  RoutingId,
  ZLinkActorCreateResult,
  ZLinkFrameworkException
} from '../../contracts';
import { ZLinkSpotKind } from '../../contracts';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthorityReadResult,
  ZLinkAuthoritySnapshot,
  ZLinkCreationOperationIdentity,
  ZLinkLocationOwnerToken
} from '../locations/internal-location-contracts';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { settleCreationCommit } from '../locations/creation-commit-settlement';
import { ZLinkPlacementExclusions } from '../locations/placement-exclusions';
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
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} from '../foundation/creation-operation-terminal-codec';
import { ServiceWireFrameworkErrorCode } from '../foundation/service-wire-constants';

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
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly leaseTracker: Pick<ZLinkOwnerLeaseTracker, 'isOwnerTokenLive'>;
  readonly store: ZLinkObjectCreationStore & ZLinkAuthorityStore;
  readonly target: (
    meshName: string | undefined,
    stableType: string,
    signal?: AbortSignal,
    excluded?: ZLinkPlacementExclusions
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
    try {
      let sent = false;
      for (;;) {
        const authority = await this.options.store.readAuthority(key, deadline.signal);
        deadline.signal.throwIfAborted();
        const outcome = await this.destroyOutcome(actor, key, authority, sent, deadline.signal);
        if (typeof outcome === 'boolean') return outcome;
        if (sent) {
          await waitForAuthorityChange(deadline.signal);
          continue;
        }
        const { descriptor, descriptorLifecycleGeneration } = outcome.allocation;
        await awaitWithAbort(
          send(descriptor.meshName, {
            actor: {
              actorId: actor.actorId,
              generation: outcome.objectGeneration,
              nodeRid: String(descriptor.rid)
            },
            targetNodeGeneration: descriptorLifecycleGeneration,
            authorityOwnerGeneration: outcome.authorityOwnerGeneration,
            ownerLeaseGeneration: outcome.ownerLeaseGeneration
          }),
          deadline.signal
        );
        sent = true;
      }
    } catch (error) {
      deadline.signal.throwIfAborted();
      throw error;
    } finally {
      deadline.close();
    }
  }

  /**
   * The observation table of Actor model §6.8 for a destroy called outside the owner node,
   * row by row. Returns the observed authority while it decides nothing: the owner then gets
   * the command, or, once that is sent, the caller observes again.
   */
  private async destroyOutcome(
    actor: ActorRef,
    key: ZLinkAuthorityKey,
    authority: ZLinkAuthorityReadResult,
    sent: boolean,
    signal: AbortSignal
  ): Promise<boolean | ZLinkAuthoritySnapshot> {
    if (authority.kind === 'missing') return sent;
    const closing = (): boolean =>
      decodeActorAuthorityIdentity(authority.payload, authority.objectGeneration).state ===
      'closing';
    if (sent) {
      if (authority.objectGeneration > actor.objectGeneration) return true;
      return (authority.objectGeneration === actor.objectGeneration && closing()) || authority;
    }
    if (authority.objectGeneration !== actor.objectGeneration) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorGenerationStale,
        `Actor '${actor.actorId}' generation is stale.`
      );
    }
    if (authority.relocation !== undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorMoving,
        `Actor '${actor.actorId}' is sealed for relocation.`
      );
    }
    if (closing()) {
      // Location runtime §6.1 releases the record only when its owner lease has ended. The
      // destroy was accepted before, so a failed release does not change its result.
      await this.options.store
        .releaseEndedReservation?.(key, authority.storeVersion.value, signal)
        .catch(() => undefined);
      return true;
    }
    const owner = { ownerId: authority.ownerId, leaseGeneration: authority.ownerLeaseGeneration };
    if (
      authority.allocation.state !== 'active' ||
      !(await this.options.leaseTracker.isOwnerTokenLive(owner, signal))
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Actor '${actor.actorId}' has no active owner route.`
      );
    }
    return authority;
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
    const remainingMs = Math.max(0, timeoutMs);
    const deadline = createObjectOperationDeadline(remainingMs, 'Actor creation', signal);
    const deadlineMs = performance.now() + remainingMs;
    const excluded = new ZLinkPlacementExclusions();
    const operationId = randomOperationId();
    const creationTerm = this.options.admission?.captureExecutionTerm();
    let reselect = false;
    try {
      for (;;) {
        if (reselect) {
          const decision = this.options.admission?.checkExecutionTerm(creationTerm);
          if (decision === 'paused' || decision === 'lost')
            await this.options.admission?.waitForExecutionTerm(creationTerm, deadline.signal);
          deadline.signal.throwIfAborted();
          reselect = false;
        }
        const key = encodeAuthorityKey('actor', actorId);
        const current = await this.options.store.readAuthority(key, deadline.signal);
        if (current.kind === 'snapshot' && current.allocation.stableType !== stableType)
          throw actorTypeMismatch(actorId);
        if (current.kind === 'snapshot' && current.allocation.state === 'active') {
          const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
          if (
            identity.actor.actorId === actorId &&
            (identity.state === 'closing' || identity.state === 'ready') &&
            (await this.options.leaseTracker.isOwnerTokenLive(
              { ownerId: current.ownerId, leaseGeneration: current.ownerLeaseGeneration },
              deadline.signal
            ))
          ) {
            if (identity.state === 'ready') {
              if (createOnly) {
                throw createInternalFrameworkException(
                  ZLinkFrameworkInternalErrorKind.ActorAlreadyExists,
                  `Actor '${actorId}' already exists.`
                );
              }
              return {
                status: 'existing',
                actor: withActorAuthorityFence(identity.actor, current)
              };
            }
            if (createOnly) {
              throw createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.ActorAlreadyExists,
                `Actor '${actorId}' already exists.`
              );
            }
            await waitForAuthorityChange(deadline.signal);
            reselect = true;
            continue;
          }
        }
        if (current.kind === 'snapshot') {
          // Location runtime §6.1: the release of an ended record needs no placement target.
          const released = await this.options.store.releaseEndedReservation?.(
            key,
            current.storeVersion.value,
            deadline.signal,
            { key: { kind: 'actor', globalId: actorId }, intent: { stableType } }
          );
          if (released === false) await waitForAuthorityChange(deadline.signal);
          if (released !== undefined) {
            reselect = true;
            continue;
          }
        }
        const target = await this.options.target(meshName, stableType, deadline.signal, excluded);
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
        const executionDecision = this.options.admission?.checkExecutionTerm(creationTerm);
        if (executionDecision === 'paused' || executionDecision === 'lost')
          await this.options.admission?.waitForExecutionTerm(creationTerm, deadline.signal);
        deadline.signal.throwIfAborted();
        const reservationDeadline = createObjectOperationDeadline(
          Math.max(0, deadlineMs - performance.now()),
          'Actor creation'
        );
        let reserved;
        const reservation = this.options.store.reserve(
          {
            key: { kind: 'actor', globalId: actorId },
            intent: { stableType, requestBytes: requestPayload },
            target: reservationTarget(target),
            creatingPayload,
            capacity: { actors: 1, spots: 0 }
          },
          reservationDeadline.signal,
          BigInt(deadlineUnixMs)
        );
        try {
          reserved = await awaitWithAbort(reservation, deadline.signal);
        } catch (error) {
          if (deadline.signal.aborted) {
            void reservation
              .then(async (late) => {
                if (late.kind !== 'reserved') return;
                const cleanup = createObjectOperationDeadline(
                  DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
                  'Actor creation'
                );
                try {
                  await this.options.store.abort(
                    {
                      key: { kind: 'actor', globalId: actorId },
                      reservationId: late.creating.pendingCreation!.reservationId,
                      expectedStoreVersion: late.creating.storeVersion.value,
                      target: reservationTarget(target)
                    },
                    cleanup.signal
                  );
                } finally {
                  cleanup.close();
                }
              })
              .catch(() => undefined);
            deadline.signal.throwIfAborted();
          }
          throw error;
        } finally {
          reservationDeadline.close();
        }
        if (reserved.kind === 'typeMismatch') throw actorTypeMismatch(actorId);
        if (reserved.kind === 'placementCapacityExhausted') {
          excluded.excludeNode(target);
          reselect = true;
          continue;
        }
        if (reserved.kind === 'alreadyExists' || reserved.kind === 'conflict') {
          await waitForAuthorityChange(deadline.signal);
          reselect = true;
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
        let targetDispatched = false;
        try {
          deadline.signal.throwIfAborted();
          targetDispatched = true;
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
          if (!targetDispatched || (isZLinkBackendResultError(error) && error.phase === 'submit')) {
            const cleanup = createObjectOperationDeadline(
              DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
              'Actor creation'
            );
            try {
              await this.options.store.abort(
                {
                  key: { kind: 'actor', globalId: actorId },
                  reservationId: reserved.creating.pendingCreation!.reservationId,
                  expectedStoreVersion: reserved.creating.storeVersion.value,
                  target: reservationTarget(target)
                },
                cleanup.signal
              );
            } finally {
              cleanup.close();
            }
          }
          if (deadline.signal.aborted) throw deadline.signal.reason ?? error;
          throw error;
        }
        if (
          internalFrameworkErrorKindFromWireReply(remote.terminalResult, remote.failureCode) ===
          ZLinkFrameworkInternalErrorKind.RouteNotConnected
        ) {
          //  The target refused before the callback and cancelled its reservation
          //  (Actor model §6.3); exclude this host run like a Reserve failure.
          excluded.excludeNode(target);
          reselect = true;
          continue;
        }
        if (
          remote.terminalResult !== RequestResult.Ok ||
          remote.failureCode !== ServiceWireFrameworkErrorCode.none
        ) {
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

  async handleNonServingRemoteCreate(
    record: ServiceActorCreateRecord,
    signal: AbortSignal,
    refusalKind: ZLinkFrameworkInternalErrorKind = ZLinkFrameworkInternalErrorKind.RouteNotConnected
  ): Promise<ServiceUserSpotOperationResult> {
    const key = { kind: 'actor' as const, globalId: record.actorId };
    const current = await readCreationAuthority(
      this.options.store,
      encodeAuthorityKey('actor', record.actorId),
      'Actor creation',
      signal
    );
    const retained = await this.options.store.readCreationTerminal(
      terminalPublicationIdentity(record),
      signal
    );
    if (retained.kind === 'found') {
      return remoteActorCreateResult(retained.terminalEnvelope, record.reservation.targetNodeRid);
    }
    if (current.kind === 'snapshot' && matchesReservation(current, record)) {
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
      } finally {
        cleanup.close();
      }
    }
    const isShutdown = refusalKind === ZLinkFrameworkInternalErrorKind.RuntimeShutdown;
    throw createInternalFrameworkException(
      isShutdown
        ? ZLinkFrameworkInternalErrorKind.RuntimeShutdown
        : ZLinkFrameworkInternalErrorKind.RouteNotConnected,
      `Actor '${record.actorId}' creation target is not accepting new assignments.`,
      !isShutdown
    );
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
          readonly onDiscarded?: () => void | Promise<void>;
          readonly entrySpotId: string;
          readonly entrySpotGeneration: bigint;
        }
      | {
          readonly result: 'rejected';
          readonly reply?: Uint8Array;
          readonly onPublished?: (authority: ZLinkAuthoritySnapshot) => void;
          readonly onDiscarded?: () => void | Promise<void>;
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
    if (current.allocation.state === 'active') {
      const identity = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
      if (identity.state !== 'ready') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
          `Actor '${record.actorId}' authority is not Ready.`
        );
      }
      return actorResult('existing', identity.actor);
    }
    const pending = current.pendingCreation!;
    let local!: Awaited<ReturnType<typeof materialize>>;
    let hasLocal = false;
    let localDiscarded = false;
    const discardLocal = async (
      candidate?: Awaited<ReturnType<typeof materialize>>
    ): Promise<void> => {
      const target = candidate ?? (hasLocal ? local : undefined);
      if (target === undefined || target.result === 'failed' || localDiscarded) return;
      localDiscarded = true;
      await target.onDiscarded?.();
    };
    let completion: Awaited<ReturnType<ZLinkObjectCreationStore['completeCreation']>>;
    let readyCommitSubmitted = false;
    try {
      signal.throwIfAborted();
      const requestPayload = await readCreationRequest(this.options.store, pending, signal);
      if (requestPayload === undefined) {
        local = {
          result: 'failed',
          error: createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
            'Actor creation request failed integrity validation.'
          )
        };
        hasLocal = true;
      } else {
        const materializing = materialize(requestPayload, current, signal);
        const observed = materializing.then(async (materialized) => {
          if (signal.aborted && !readyCommitSubmitted) await discardLocal(materialized);
          return materialized;
        });
        local = await awaitWithAbort(observed, signal);
        hasLocal = true;
      }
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
        signal.throwIfAborted();
        if (Date.now() >= Number(record.deadlineUnixMs)) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
            `Actor '${record.actorId}' creation deadline elapsed before Ready commit.`,
            true
          );
        }
        readyCommitSubmitted = true;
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
          undefined
        );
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
      }
    } catch (error) {
      if (!readyCommitSubmitted) await discardLocal();
      if (readyCommitSubmitted) {
        const shutdownSignal = this.options.shutdownSignal?.();
        const settled = await settleCreationCommit<
          | {
              readonly kind: 'terminal';
              readonly terminal: Uint8Array;
              readonly authority: ZLinkAuthorityReadResult;
            }
          | { readonly kind: 'committed'; readonly authority: ZLinkAuthoritySnapshot }
        >(
          async () => {
            const retained = await this.options.store.readCreationTerminal(
              terminalPublicationIdentity(record),
              shutdownSignal
            );
            const authority = await this.options.store.readAuthority(
              encodeAuthorityKey(key.kind, key.globalId),
              shutdownSignal
            );
            if (retained.kind === 'found')
              return {
                kind: 'settled' as const,
                value: { kind: 'terminal' as const, terminal: retained.terminalEnvelope, authority }
              };
            if (
              authority.kind === 'snapshot' &&
              authority.allocation.state === 'active' &&
              sameAuthorityIncarnation(authority, current)
            )
              return {
                kind: 'settled' as const,
                value: { kind: 'committed' as const, authority }
              };
            if (
              authority.kind === 'snapshot' &&
              authority.allocation.state === 'reserved' &&
              authority.pendingCreation?.reservationId === pending.reservationId
            )
              return { kind: 'reservation' as const };
            const confirmed = await this.options.store.readCreationTerminal(
              terminalPublicationIdentity(record),
              shutdownSignal
            );
            return confirmed.kind === 'found'
              ? {
                  kind: 'settled' as const,
                  value: {
                    kind: 'terminal' as const,
                    terminal: confirmed.terminalEnvelope,
                    authority
                  }
                }
              : { kind: 'lost' as const };
          },
          async () => {
            const aborted = await this.options.store.abort(
              {
                key,
                reservationId: record.reservation.reservationId,
                expectedStoreVersion: current.storeVersion.value,
                target: creationTarget(current)
              },
              shutdownSignal
            );
            return aborted.kind === 'aborted' || aborted.kind === 'alreadyAborted';
          },
          shutdownSignal
        );
        if (settled.kind === 'settled' && settled.value.kind === 'terminal') {
          if (
            local.result === 'created' &&
            settled.value.authority.kind === 'snapshot' &&
            settled.value.authority.allocation.state === 'active' &&
            sameAuthorityIncarnation(settled.value.authority, current)
          )
            local.onPublished?.(settled.value.authority);
          else if (local.result !== 'failed') await discardLocal();
          return remoteActorCreateResult(settled.value.terminal, record.reservation.targetNodeRid);
        }
        if (settled.kind === 'settled' && settled.value.kind === 'committed') {
          if (local.result === 'created') {
            local.onPublished?.(settled.value.authority);
            return actorResult('created', local.actor, local.reply);
          }
          if (local.result !== 'failed') await discardLocal();
        }
        if (settled.kind === 'settled') throw error;
        if (local.result !== 'failed') await discardLocal();
        readyCommitSubmitted = false;
      }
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

function actorTypeMismatch(actorId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorTypeMismatch,
    `Actor '${actorId}' is registered with another stable type.`
  );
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
    failureCode: ServiceWireFrameworkErrorCode.none,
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
    result.failureCode === ServiceWireFrameworkErrorCode.none &&
    result.tail?.kind === 'actorCreate'
  );
}

type ActorTerminal =
  | { readonly result: 'created'; readonly actor: ActorRef; readonly reply?: Uint8Array }
  | { readonly result: 'rejected'; readonly reply?: Uint8Array }
  | { readonly result: 'failed' };

function encodeActorTerminal(terminal: ActorTerminal): Buffer {
  if (terminal.result === 'failed') {
    return encodeCreationOperationTerminal({
      terminalResult: RequestResult.InternalError,
      failureCode: ServiceWireFrameworkErrorCode.actorCreateFailed
    });
  }
  return encodeCreationOperationTerminal({
    terminalResult: RequestResult.Ok,
    failureCode: ServiceWireFrameworkErrorCode.none,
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
    ...(terminal.reply === undefined
      ? {}
      : {
          applicationPayload: {
            packetName: 'ZLinkFrameworkActorCreateReply',
            contentType: 'application/octet-stream',
            payload: terminal.reply
          }
        })
  });
}

function remoteActorCreateResult(
  terminalEnvelope: Uint8Array,
  targetNodeRid: string
): ServiceUserSpotOperationResult {
  const { terminalResult, failureCode, creation, applicationPayload } =
    decodeCreationOperationTerminal(terminalEnvelope);
  if (creation === undefined) return { terminalResult, failureCode };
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
    ...(applicationPayload === undefined ? {} : { payload: applicationPayload })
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
