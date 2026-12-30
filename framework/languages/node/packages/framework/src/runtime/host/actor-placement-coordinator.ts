import { awaitWithAbort } from '../abort';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import { createObjectOperationDeadline } from './object-operation-deadline';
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
import { CREATION_TERMINAL_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import {
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkSpotKind,
  type ActorRef,
  type RoutingId,
  type ZLinkActorCreateResult
} from '../../contracts';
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
import { ZLinkPlacementExclusions } from '../locations/placement-exclusions';
import { randomOperationId } from '../locations/creation-operation-id';
import { diagnosticTextOrAbsent } from '../diagnostics/diagnostic-text';
import { wasRequestNotSubmitted } from '../foundation/durable-service-request';
import { isCreationPreparationError } from '../creation-preparation-error';
import {
  CREATION_REQUEST_PACKET_NAME,
  type ServiceActorCreateRecord,
  type ServiceActorRouteFence
} from '../foundation/service-stateful-wire-codec';
import type { ServiceUserSpotOperationResult } from '../foundation/service-stateful-runtime';
import type { ServiceApplicationPayload } from '../foundation/service-wire-m6a-codec';
import {
  decodeActorAuthorityIdentity,
  encodeActorAuthorityIdentity
} from '../actors/actor-authority-publication';
import {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} from '../foundation/creation-operation-terminal-codec';
import { ServiceWireFrameworkErrorCode } from '../foundation/service-wire-constants';
import {
  TargetOutcomeUnconfirmedError,
  ZLinkUnconfirmedReservationTracker,
  createTargetSettlementStopSignal,
  decodeTerminalOrDataLost,
  readStoredCreationTerminalOnce,
  reserveTargetCreation,
  runTargetCreationAdmission,
  settleTargetCreationWithKey
} from '../locations/target-creation-settlement';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';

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

export interface ZLinkActorPlacementTargetHost {
  readonly meshName: string;
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
  readonly entrySpotId: string;
  readonly owner: () => ZLinkLocationOwnerToken | undefined;
  readonly state: () => ZLinkFrameworkRuntimeState | undefined;
  readonly canHostActor: (stableType: string) => boolean;
  readonly subscribeLeaseEnded?: (onEnded: () => void) => () => void;
  readonly shutdownSignal?: AbortSignal;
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
    payload: ServiceApplicationPayload,
    timeoutMs: number
  ) => Promise<ServiceUserSpotOperationResult>;
  readonly decodeRemoteReply?: (payload: Uint8Array) => unknown;
  readonly targetHost?: (meshName: string) => ZLinkActorPlacementTargetHost | undefined;
  readonly reservationTracker?: ZLinkUnconfirmedReservationTracker;
  readonly ownerLeaseRenewTimeoutMs?: number;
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

  /**
   * Source-side Actor creation (§7): reads current authority and sends command 49 to a chosen
   * candidate only when authority is Missing. Source never reserves authority or capacity.
   */
  async create(
    actorId: string,
    stableType: string,
    createOnly: boolean,
    meshName: string | undefined,
    requestPayload: Uint8Array,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<ZLinkActorCreateResult> {
    if (requestPayload.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
      throw new RangeError('Creation request exceeds the Location Store value limit.');
    }
    const deadlineUnixMs = Date.now() + timeoutMs;
    const remainingMs = Math.max(0, timeoutMs);
    const deadline = createObjectOperationDeadline(remainingMs, 'Actor creation', signal);
    const deadlineMs = performance.now() + remainingMs;
    const excluded = new ZLinkPlacementExclusions();
    const operationId = randomOperationId();
    const payloadDescriptor = {
      packetName: CREATION_REQUEST_PACKET_NAME,
      contentType: 'application/octet-stream'
    };
    const appPayload: ServiceApplicationPayload = {
      ...payloadDescriptor,
      payload: Buffer.from(requestPayload)
    };
    const creationTerm = this.options.admission?.captureExecutionTerm();
    let reselect = false;
    let lastUnavailable: unknown;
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
        if (current.kind === 'snapshot' && current.allocation.stableType !== stableType) {
          throw actorTypeMismatch(actorId);
        }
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
        if (
          current.kind === 'snapshot' &&
          current.allocation.state === 'reserved' &&
          (await this.options.leaseTracker.isOwnerTokenLive(
            { ownerId: current.ownerId, leaseGeneration: current.ownerLeaseGeneration },
            deadline.signal
          ))
        ) {
          await waitForAuthorityChange(deadline.signal);
          reselect = true;
          continue;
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
          if (lastUnavailable !== undefined) throw lastUnavailable;
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
            `No eligible Actor placement target is ready for '${stableType}'.`,
            true
          );
        }
        const executionDecision = this.options.admission?.checkExecutionTerm(creationTerm);
        if (executionDecision === 'paused' || executionDecision === 'lost') {
          await this.options.admission?.waitForExecutionTerm(creationTerm, deadline.signal);
        }
        deadline.signal.throwIfAborted();
        const operation: ZLinkCreationOperationIdentity = {
          sourceNodeRid: target.sourceNodeRid,
          sourceNodeGeneration: target.sourceNodeGeneration,
          operationId
        };
        let remote: ServiceUserSpotOperationResult;
        try {
          deadline.signal.throwIfAborted();
          remote = await awaitWithAbort(
            this.sendAndRecover(
              actorId,
              stableType,
              target,
              operation,
              payloadDescriptor,
              appPayload,
              deadlineUnixMs,
              deadlineMs
            ),
            deadline.signal
          );
        } catch (error) {
          if (isNotSubmittedError(error)) {
            lastUnavailable = error;
            excluded.excludeNode(target);
            reselect = true;
            continue;
          }
          // §7: never resend or try another target; never exceed caller deadline.
          // If caller cancelled or deadline expired, do NOT start the stored terminal read.
          if (isSignalAborted(signal)) throw signal!.reason ?? error;
          if (isSignalAborted(deadline.signal)) throw deadline.signal.reason ?? error;
          const retained = await readStoredCreationTerminalOnce(
            this.options.store,
            operation,
            deadline.signal,
            deadlineMs - performance.now(),
            this.options.ownerLeaseRenewTimeoutMs ??
              zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs,
            signal
          );
          if (retained?.kind === 'found') {
            remote = decodeTerminalOrDataLost(() =>
              remoteActorCreateResult(retained.terminalEnvelope, String(target.nodeRid))
            );
          } else {
            if (isSignalAborted(signal)) throw signal!.reason ?? error;
            if (isSignalAborted(deadline.signal)) throw deadline.signal.reason ?? error;
            throw error;
          }
        }
        if (isUncertainRemoteTerminal(remote)) {
          // §7: indeterminate transport terminal (e.g. TimedOut with no failureCode).
          if (!isSignalAborted(signal) && !isSignalAborted(deadline.signal)) {
            const retained = await readStoredCreationTerminalOnce(
              this.options.store,
              operation,
              deadline.signal,
              deadlineMs - performance.now(),
              this.options.ownerLeaseRenewTimeoutMs ??
                zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs,
              signal
            );
            if (retained?.kind === 'found') {
              remote = decodeTerminalOrDataLost(() =>
                remoteActorCreateResult(retained.terminalEnvelope, String(target.nodeRid))
              );
            }
          }
        }
        const failureKind = internalFrameworkErrorKindFromWireReply(
          remote.terminalResult,
          remote.failureCode
        );
        if (failureKind === ZLinkFrameworkInternalErrorKind.RouteNotConnected) {
          // §7: target confirmed no reservation exists and cannot host on this node.
          lastUnavailable = wireReplyFailureException(
            remote.terminalResult,
            remote.failureCode,
            `Remote Actor '${actorId}' target cannot host this Actor.`
          );
          excluded.excludeNode(target);
          reselect = true;
          continue;
        }
        if (failureKind === ZLinkFrameworkInternalErrorKind.ActorLocationStale) {
          // §7: do not exclude candidate; re-read authority and apply result table.
          await waitForAuthorityChange(deadline.signal);
          reselect = true;
          continue;
        }
        if (
          remote.terminalResult !== RequestResult.Ok ||
          remote.failureCode !== ServiceWireFrameworkErrorCode.none
        ) {
          throw wireReplyFailureException(
            remote.terminalResult,
            remote.failureCode,
            `Remote Actor '${actorId}' creation failed with result ${remote.terminalResult}, ` +
              `failure code ${remote.failureCode}, and tail ${diagnosticTextOrAbsent(remote.tail?.kind)}.`
          );
        }
        if (remote.tail?.kind !== 'actorCreate') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestProtocolError,
            `Remote Actor '${actorId}' create reply carried tail ` +
              `${diagnosticTextOrAbsent(remote.tail?.kind)} on an OK terminal.`
          );
        }
        if (remote.tail.createResult === 'rejected') {
          // §7: public Actor result omits the rejected ActorRef; never retry another target.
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
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestProtocolError,
            'Remote Actor create terminal omitted ActorRef.'
          );
        }
        const currentAuthority = await this.options.store
          .readAuthority(key, deadline.signal)
          .catch(() => undefined);
        const ref: ActorRef = {
          actorId: actor.actorId,
          objectGeneration: actor.generation,
          meshName: target.meshName,
          nodeRid: actor.nodeRid as RoutingId
        };
        if (
          currentAuthority?.kind === 'snapshot' &&
          currentAuthority.objectGeneration === actor.generation
        ) {
          withActorAuthorityFence(ref, currentAuthority);
        }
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

  private async sendAndRecover(
    actorId: string,
    stableType: string,
    target: ZLinkActorPlacementTarget,
    operation: ZLinkCreationOperationIdentity,
    payloadDescriptor: { readonly packetName: string; readonly contentType: string },
    appPayload: ServiceApplicationPayload,
    deadlineUnixMs: number,
    deadlineMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    const result = await this.options.remoteCreate(
      target.meshName,
      String(target.nodeRid),
      {
        sourceNodeRid: String(operation.sourceNodeRid),
        sourceNodeGeneration: operation.sourceNodeGeneration,
        operation: operation.operationId,
        actorId,
        stableType,
        deadlineUnixMs: BigInt(deadlineUnixMs),
        targetNodeRid: String(target.nodeRid),
        targetNodeGeneration: target.nodeGeneration,
        payloadDescriptor
      },
      appPayload,
      Math.max(1, Math.ceil(deadlineMs - performance.now()))
    );
    return result;
  }

  /**
   * Target-owned Actor creation (§7): verifies target eligibility, reserves authority with self
   * as owner, invokes callback using the in-memory request payload, and settles terminal or
   * cancellation until confirmed or owner lease / lifecycle ends.
   */
  async handleRemoteCreate(
    record: ServiceActorCreateRecord,
    requestPayload: Uint8Array,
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
          readonly discard?: () => void | Promise<void>;
          readonly onDiscarded?: () => void | Promise<void>;
          readonly entrySpotId: string;
          readonly entrySpotGeneration: bigint;
        }
      | {
          readonly result: 'rejected';
          readonly reply?: Uint8Array;
          readonly onPublished?: (authority: ZLinkAuthoritySnapshot) => void;
          readonly discard?: () => void | Promise<void>;
          readonly onDiscarded?: () => void | Promise<void>;
        }
      | { readonly result: 'failed'; readonly error: unknown }
    >,
    signal: AbortSignal,
    meshName?: string
  ): Promise<ServiceUserSpotOperationResult> {
    return await runTargetCreationAdmission(this.options.admission, 'Actor create', async () =>
      this.executeRemoteCreate(record, requestPayload, materialize, signal, meshName)
    );
  }

  private async executeRemoteCreate(
    record: ServiceActorCreateRecord,
    requestPayload: Uint8Array,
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
          readonly discard?: () => void | Promise<void>;
          readonly onDiscarded?: () => void | Promise<void>;
          readonly entrySpotId: string;
          readonly entrySpotGeneration: bigint;
        }
      | {
          readonly result: 'rejected';
          readonly reply?: Uint8Array;
          readonly onPublished?: (authority: ZLinkAuthoritySnapshot) => void;
          readonly discard?: () => void | Promise<void>;
          readonly onDiscarded?: () => void | Promise<void>;
        }
      | { readonly result: 'failed'; readonly error: unknown }
    >,
    signal: AbortSignal,
    meshName?: string
  ): Promise<ServiceUserSpotOperationResult> {
    const operation = terminalPublicationIdentity(record);
    const key = { kind: 'actor' as const, globalId: record.actorId };
    const authorityKey = encodeAuthorityKey('actor', record.actorId);
    const expired = () => signal.aborted || BigInt(Date.now()) >= record.deadlineUnixMs;
    const host = meshName === undefined ? undefined : this.options.targetHost?.(meshName);
    if (host === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Actor placement host '${meshName ?? ''}' is not configured.`
      );
    }
    const owner = host.owner();
    if (
      owner === undefined ||
      host.state() !== ZLinkFrameworkRuntimeState.Serving ||
      !routingIdsEqual(host.nodeRid, record.targetNodeRid) ||
      host.nodeGeneration !== record.targetNodeGeneration ||
      !host.canHostActor(record.stableType)
    ) {
      // §7: confirmed no reservation exists on this target -> routeNotConnected.
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node cannot host Actor '${record.actorId}' of type '${record.stableType}'.`,
        true
      );
    }
    if (expired()) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        `Actor '${record.actorId}' creation exceeded its deadline.`
      );
    }
    const creationTerm = this.options.admission?.captureExecutionTerm();
    const reserveDecision = this.options.admission?.checkExecutionTerm(creationTerm);
    if (reserveDecision === 'paused' || reserveDecision === 'lost') {
      // §5 / §7: a creation command arriving while target admission is closed is not held;
      // reply routeNotConnected immediately so the caller can pick another candidate.
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node cannot host Actor '${record.actorId}' because target admission is closed.`,
        true
      );
    }
    const ownsLive = () => {
      const currentOwner = host.owner();
      return (
        currentOwner !== undefined &&
        currentOwner.ownerId === owner.ownerId &&
        currentOwner.leaseGeneration === owner.leaseGeneration &&
        routingIdsEqual(host.nodeRid, record.targetNodeRid) &&
        host.nodeGeneration === record.targetNodeGeneration &&
        host.state() !== undefined &&
        host.state() !== ZLinkFrameworkRuntimeState.Stopped &&
        host.state() !== ZLinkFrameworkRuntimeState.Error
      );
    };
    const target = {
      meshName: host.meshName,
      nodeRid: host.nodeRid,
      nodeLifecycleGeneration: host.nodeGeneration,
      owner
    };
    const creatingPayload = encodeActorAuthorityIdentity({
      actorType: record.stableType,
      actor: {
        actorId: record.actorId,
        objectGeneration: 1n,
        meshName: host.meshName,
        nodeRid: host.nodeRid
      },
      meshName: host.meshName,
      ownerNodeGeneration: host.nodeGeneration,
      owner,
      state: 'creating',
      spotId: host.entrySpotId,
      spotGeneration: host.nodeGeneration,
      spotKind: ZLinkSpotKind.Entry
    });

    const tracker = this.options.reservationTracker;
    const reserved = await reserveTargetCreation({
      store: this.options.store,
      tracker,
      request: {
        key,
        intent: { stableType: record.stableType },
        target,
        creatingPayload,
        capacity: { actors: 1, spots: 0 },
        operation
      },
      deadlineUnixMs: record.deadlineUnixMs,
      expired,
      ownsLive,
      signal
    });

    if (reserved.kind === 'alreadyCompleted') {
      return remoteActorCreateResult(reserved.terminalEnvelope, record.targetNodeRid);
    }
    if (reserved.kind === 'placementCapacityExhausted') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node has no capacity for Actor '${record.actorId}'.`,
        true
      );
    }
    if (reserved.kind === 'conflict' && reserved.current.kind === 'missing') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node cannot reserve Actor '${record.actorId}'.`,
        true
      );
    }
    if (reserved.kind === 'typeMismatch') {
      throw actorTypeMismatch(record.actorId);
    }
    if (reserved.kind !== 'reserved') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        `Actor '${record.actorId}' authority cannot be reserved (${reserved.kind}).`,
        true
      );
    }

    const creating = reserved.creating;
    const reservationId = reserved.reservationId;
    const leaseSignal = createTargetSettlementStopSignal(
      ownsLive,
      host.subscribeLeaseEnded,
      signal,
      host.shutdownSignal
    );
    let local: Awaited<ReturnType<typeof materialize>> | undefined;
    let localDiscarded = false;
    let materializing: Promise<Awaited<ReturnType<typeof materialize>>> | undefined;
    const materializeState = { settled: false };
    const discardOnce = async (
      candidate?: Awaited<ReturnType<typeof materialize>>
    ): Promise<void> => {
      const item = candidate ?? local;
      if (item === undefined || item.result === 'failed' || localDiscarded) return;
      localDiscarded = true;
      const fn = item.discard ?? item.onDiscarded;
      if (fn !== undefined) {
        await Promise.resolve(fn()).catch(() => undefined);
      }
    };
    const abortReservation = () =>
      settleTargetCreationWithKey({
        store: this.options.store,
        authorityKey,
        initialAuthority: creating,
        reservationId,
        operation,
        ownsLive,
        leaseLost: leaseSignal.signal,
        submit: (authority) =>
          this.options.store.abort({
            key,
            reservationId,
            expectedStoreVersion: authority.storeVersion.value,
            target
          }),
        isApplied: (res) => res.kind !== 'stale'
      }).finally(() => leaseSignal.dispose());
    try {
      signal.throwIfAborted();
      const callbackDecision = this.options.admission?.checkExecutionTerm(creationTerm);
      if (callbackDecision === 'paused' || callbackDecision === 'lost') {
        await this.options.admission?.waitForExecutionTerm(creationTerm, signal);
      }
      signal.throwIfAborted();
      materializing = materialize(requestPayload, creating, signal);
      const observed = materializing.then(
        (materialized) => {
          local = materialized;
          materializeState.settled = true;
          return materialized;
        },
        (err) => {
          materializeState.settled = true;
          throw err;
        }
      );
      local = await awaitWithAbort(observed, signal);
      signal.throwIfAborted();
      if (local.result !== 'failed' && BigInt(Date.now()) >= record.deadlineUnixMs) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
          `Actor '${record.actorId}' creation deadline elapsed before Ready commit.`,
          true
        );
      }
    } catch (error) {
      if (materializing !== undefined && !materializeState.settled) {
        // Detached settlement: wait for in-flight materialize and local discard BEFORE
        // aborting the Store reservation so a subsequent creation of the same ID never
        // observes a leftover local object.
        void materializing
          .then(
            async (materialized) => {
              await discardOnce(materialized);
            },
            () => undefined
          )
          .then(async () => {
            const aborted = await abortReservation().catch(() => undefined);
            if (aborted?.kind === 'applied' || aborted?.kind === 'terminalFound') {
              tracker?.finishReservation(reservationId);
            }
          });
        if (signal.aborted) throw signal.reason ?? error;
        throw error;
      }
      // Local discard MUST complete before reservation abort so the next creation of the same ID
      // never observes a leftover local object.
      await discardOnce();
      // Rule 3: failure before callback OR cancellation during callback ONLY aborts reservation;
      // NEVER write terminal Failed.
      const aborted = await abortReservation();
      if (aborted.kind === 'applied') {
        tracker?.finishReservation(reservationId);
      } else if (aborted.kind === 'terminalFound') {
        tracker?.finishReservation(reservationId);
        return remoteActorCreateResult(aborted.terminalEnvelope, record.targetNodeRid);
      } else if (aborted.kind === 'leaseEnded') {
        throw new TargetOutcomeUnconfirmedError();
      }
      if (signal.aborted) throw signal.reason ?? error;
      if (isCreationPreparationError(error)) throw error;
      throw error;
    }

    const rejectedRef: ActorRef = {
      actorId: record.actorId,
      objectGeneration: creating.objectGeneration,
      meshName: host.meshName,
      nodeRid: host.nodeRid
    };
    let terminalEnvelope: Buffer;
    let completionKind: 'created' | 'rejected' | 'failed' = local.result;
    let completionError: unknown = local.result === 'failed' ? local.error : undefined;
    let settled;
    try {
      try {
        terminalEnvelope = encodeActorTerminal(
          local.result === 'created'
            ? {
                result: 'created',
                actor: { ...local.actor, objectGeneration: creating.objectGeneration },
                reply: local.reply
              }
            : local.result === 'rejected'
              ? { result: 'rejected', actor: rejectedRef, reply: local.reply }
              : { result: 'failed' }
        );
        if (terminalEnvelope.byteLength > CREATION_TERMINAL_ENVELOPE_MAX_BYTES) {
          throw new RangeError(
            `Creation terminal envelope must not exceed ${CREATION_TERMINAL_ENVELOPE_MAX_BYTES} bytes.`
          );
        }
      } catch (error) {
        completionKind = 'failed';
        completionError = createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
          `Actor creation reply could not be encoded: ${error instanceof Error ? error.message : String(error)}`,
          false,
          error
        );
        terminalEnvelope = ACTOR_CREATE_FAILED_TERMINAL;
      }
      if (completionKind === 'failed') {
        await discardOnce();
      }
      const completionPayload =
        completionKind === 'created' && local.result === 'created'
          ? {
              kind: 'created' as const,
              readyPayload: encodeActorAuthorityIdentity({
                actorType: record.stableType,
                actor: { ...local.actor, objectGeneration: creating.objectGeneration },
                meshName: creating.allocation.descriptor.meshName,
                ownerNodeGeneration: creating.allocation.descriptorLifecycleGeneration,
                owner: {
                  ownerId: creating.ownerId,
                  leaseGeneration: creating.ownerLeaseGeneration
                },
                spotId: local.entrySpotId,
                spotGeneration: local.entrySpotGeneration,
                spotKind: ZLinkSpotKind.Entry
              }),
              terminal: terminalPublication(record, terminalEnvelope)
            }
          : completionKind === 'rejected'
            ? {
                kind: 'rejected' as const,
                terminal: terminalPublication(record, terminalEnvelope)
              }
            : {
                kind: 'failed' as const,
                terminal: terminalPublication(record, terminalEnvelope)
              };

      settled = await settleTargetCreationWithKey({
        store: this.options.store,
        authorityKey,
        initialAuthority: creating,
        reservationId,
        operation,
        ownsLive,
        leaseLost: leaseSignal.signal,
        submit: (authority) =>
          this.options.store.completeCreation({
            key,
            reservationId,
            expectedStoreVersion: authority.storeVersion.value,
            target,
            completion: completionPayload
          }),
        isApplied: (res) => res.kind === completionKind
      });
    } catch (error) {
      await discardOnce();
      throw error;
    } finally {
      leaseSignal.dispose();
    }
    if (settled.kind === 'leaseEnded') {
      await discardOnce();
      throw new TargetOutcomeUnconfirmedError();
    }
    if (settled.kind === 'reservationEnded') {
      await discardOnce();
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        `Actor '${record.actorId}' creation reservation ended before settlement.`,
        true
      );
    }
    tracker?.finishReservation(reservationId);
    if (settled.kind === 'terminalFound') {
      const matchesOwnCreated =
        completionKind === 'created' &&
        local.result === 'created' &&
        Buffer.compare(settled.terminalEnvelope, terminalEnvelope) === 0;
      if (matchesOwnCreated && local.result === 'created') {
        const ready = settled.authority;
        if (ready.kind === 'snapshot' && sameAuthorityIncarnation(ready, creating)) {
          local.onPublished?.(ready);
          return actorResult(
            'created',
            { ...local.actor, objectGeneration: creating.objectGeneration },
            local.reply
          );
        }
      }
      await discardOnce();
      return remoteActorCreateResult(settled.terminalEnvelope, record.targetNodeRid);
    }

    // settled.kind === 'applied'
    if (completionKind === 'failed') {
      throw completionError;
    }
    if (completionKind === 'created' && local.result === 'created') {
      const value = settled.value;
      if (value.kind === 'created' && local.onPublished !== undefined) {
        local.onPublished(value.ready);
      }
      return actorResult(
        'created',
        { ...local.actor, objectGeneration: creating.objectGeneration },
        local.reply
      );
    }
    return actorResult(
      'rejected',
      rejectedRef,
      local.result === 'rejected' ? local.reply : undefined
    );
  }
}

function isUncertainRemoteTerminal(result: ServiceUserSpotOperationResult): boolean {
  return (
    result.terminalResult !== RequestResult.Ok &&
    result.failureCode === ServiceWireFrameworkErrorCode.none &&
    result.tail === undefined
  );
}

function isSignalAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true;
}

function isNotSubmittedError(error: unknown): boolean {
  return wasRequestNotSubmitted(error);
}

function actorTypeMismatch(actorId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorTypeMismatch,
    `Actor '${actorId}' is registered with another stable type.`
  );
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

type ActorTerminal =
  | { readonly result: 'created'; readonly actor: ActorRef; readonly reply?: Uint8Array }
  | { readonly result: 'rejected'; readonly actor: ActorRef; readonly reply?: Uint8Array }
  | { readonly result: 'failed' };

function encodeActorTerminal(terminal: ActorTerminal): Buffer {
  if (terminal.result === 'failed') {
    return encodeCreationOperationTerminal({
      terminalResult: RequestResult.InternalError,
      failureCode: ServiceWireFrameworkErrorCode.actorCreateFailed
    });
  }
  if (terminal.reply !== undefined && !(terminal.reply instanceof Uint8Array)) {
    throw new TypeError('Actor creation reply must be bytes.');
  }
  return encodeCreationOperationTerminal({
    terminalResult: RequestResult.Ok,
    failureCode: ServiceWireFrameworkErrorCode.none,
    creation: {
      createResult: terminal.result,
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

const ACTOR_CREATE_FAILED_TERMINAL = encodeActorTerminal({ result: 'failed' });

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
      actor: {
        actorId: creation.actor.actorId,
        generation: creation.actor.objectGeneration,
        nodeRid: targetNodeRid
      }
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
