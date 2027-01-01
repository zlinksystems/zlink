import type { ZLinkDiagnosticLease } from '../diagnostics/diagnostic-log';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { encodeActorReply } from '../actors/actor-reply';
import { ZLinkStreamMessageKind } from '../streams/protocol';
import {
  type ActorRef,
  type RoutingId,
  type ZLinkActor,
  type ZLinkMeshNodeDescriptor,
  type ZLinkActorJoinOperationId,
  type ZLinkMessage,
  type ZLinkMessageSerializer,
  type ZLinkSpot
} from '../../contracts';

import type { Message } from '../../contracts/Common/Message';
import {
  createDeferredJoinCompletion,
  toFrameworkActorRef,
  type ZLinkActorHandoffCoordinator,
  type ZLinkActorHandoffPrefixAdmission,
  type ZLinkActorHandoffReplayPreparation,
  type ZLinkActorRoutedJoinTransport,
  type ZLinkDeferredJoinCompletion,
  type ZLinkRemoteBoundSessionTarget
} from '../actors';
import {
  RELOCATED_REQUEST_OWNED_BY_REQUESTER,
  type ZLinkActorHandoffPacket,
  type ZLinkActorHandoffResult,
  type ZLinkActorHandoffTerminalAck
} from '../actors/actor-handoff';
import {
  ownerFence,
  type ZLinkActorMessageFollowOwnerFence
} from '../actors/actor-message-follow-context';
import { DefaultZLinkActorContext } from '../actors/actor-context';
import type { ZLinkActorRuntimeState } from '../actors/actor-runtime-state';
import type { ZLinkBackendActorRef, ZLinkBackendMeshNode } from '../backend';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import { isRelocationDebugEnabled, relocationDebug } from '../diagnostics';
import { operationIdentityKey } from '../foundation/operation-identity';
import {
  type ServiceSessionRelocationRoute,
  type ServiceSessionRelocationSeal,
  type ServiceSessionRelocationSealed,
  type ServiceWireOperationId,
  serviceSessionRelocationIdentityKey
} from '../foundation/service-stateful-wire-codec';

import type { ZLinkLocationLifecycle } from '../locations';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import type {
  ZLinkAuthoritySnapshot,
  ZLinkLocationOwnerToken
} from '../locations/internal-location-contracts';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore,
  ZLinkOwnerLeaseStore
} from '../locations/internal-store-contracts';
import { wrapFrameworkPayloadMessage } from '../messaging/payload-codec';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import type { DefaultZLinkSpotManager } from '../spots';
import type { ZLinkSpotRouteResolver, ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import { BoundedReplayMap } from './bounded-replay-map';
const TRANSFER_RESOLUTION_TIMEOUT_MS = 5_000;
const TRANSFER_POLL_INTERVAL_MS = 10;

const DEFERRED_JOIN_TERMINAL_CAPACITY = 4096;

/** Structural/configuration failure before post-commit Session route lookup or send. */
export class SessionRoutePreSendError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'SessionRoutePreSendError';
  }
}

/** Post-commit authority lookup or fence mismatch before command 44 is submitted. */
export class SessionRouteAuthorityCheckError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'SessionRouteAuthorityCheckError';
  }
}

interface ZLinkSessionRelocationWirePort {
  requestSessionRelocationSeal(
    meshName: string,
    targetNodeRid: RoutingId,
    request: ServiceSessionRelocationSeal,
    signal?: AbortSignal
  ): Promise<ServiceSessionRelocationSealed>;
  sendSessionRelocationRoute(
    meshName: string,
    targetNodeRid: RoutingId,
    request: ServiceSessionRelocationRoute,
    signal?: AbortSignal
  ): Promise<void>;
}

type ZLinkCommittedActorAuthority = Pick<
  ZLinkAuthoritySnapshot,
  | 'objectGeneration'
  | 'authorityOwnerGeneration'
  | 'ownerId'
  | 'ownerLeaseGeneration'
  | 'allocation'
>;

/** Converts only committed actor authority evidence into a Message Follow fence. */
export function committedActorOwnerFence(
  actorId: string,
  targetActorRef: ActorRef,
  authority: ZLinkCommittedActorAuthority
): ZLinkActorMessageFollowOwnerFence {
  if (
    targetActorRef.actorId !== actorId ||
    targetActorRef.objectGeneration <= 0n ||
    authority.objectGeneration !== targetActorRef.objectGeneration ||
    authority.allocation.state !== 'active' ||
    authority.allocation.objectKind !== 'actor' ||
    authority.allocation.descriptor.meshName !== targetActorRef.meshName ||
    !routingIdsEqual(authority.allocation.descriptor.rid, targetActorRef.nodeRid) ||
    authority.ownerId.length === 0 ||
    authority.ownerLeaseGeneration <= 0n ||
    authority.allocation.descriptorLifecycleGeneration <= 0n ||
    authority.authorityOwnerGeneration <= 0n
  ) {
    throw new Error(
      `Actor '${actorId}' handoff target does not match the committed authority snapshot.`
    );
  }
  return ownerFence({
    meshName: authority.allocation.descriptor.meshName,
    ownerId: authority.ownerId,
    ownerLeaseGeneration: authority.ownerLeaseGeneration,
    nodeRid: String(authority.allocation.descriptor.rid),
    nodeRidHex: encodeRoutingIdStorageHex(authority.allocation.descriptor.rid),
    nodeGeneration: authority.allocation.descriptorLifecycleGeneration,
    authorityOwnerGeneration: authority.authorityOwnerGeneration
  });
}

function requireSourceObjectGeneration(actorId: string, state: ZLinkActorRuntimeState): bigint {
  const generation = state.nativeActorRef?.generation;
  if (generation === undefined || generation <= 0n) {
    throw new Error(`Actor '${actorId}' handoff requires a positive source ObjectGeneration.`);
  }
  return generation;
}

function createHandoffReplayGate(): {
  readonly start: Promise<void>;
  open(): void;
} {
  let open!: () => void;
  const start = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { start, open };
}

export interface ZLinkActorTransferRuntimeActorManager {
  getState(actorId: string): ZLinkActorRuntimeState | undefined;
  getOrCreateActor(actorId: string, actorType: string, signal?: AbortSignal): Promise<ZLinkActor>;
  getOrCreateWithNativeRef(
    actorId: string,
    actorType: string,
    actorRef: ZLinkBackendActorRef,
    actorCreateRequest?: unknown,
    signal?: AbortSignal
  ): Promise<ZLinkActor>;
  prepareRelocationActor(
    actorId: string,
    actorType: string,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    spotId: RoutingId | undefined,
    spotGeneration: bigint,
    membershipEpoch: bigint,
    signal?: AbortSignal,
    transfer?: {
      readonly adapterKey: string;
      readonly state: ZLinkMessage;
    }
  ): Promise<ZLinkActor>;
  publishRelocationActor(actorId: string): void;
}

export interface ZLinkActorTransferRuntimeOptions {
  readonly diagnosticLease?: ZLinkDiagnosticLease;
  readonly routeTransport: ZLinkActorRoutedJoinTransport;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly flowCreationEnabled?: () => boolean;
  readonly spotManager: () => DefaultZLinkSpotManager | undefined;
  readonly actorManager: () => ZLinkActorTransferRuntimeActorManager | undefined;
  readonly requireMeshNode: (meshName: string | undefined) => ZLinkBackendMeshNode;
  readonly notifyEntrySpotActorLeft: (actor: ZLinkActor, signal?: AbortSignal) => Promise<void>;
  readonly locationLifecycle: () => ZLinkLocationLifecycle | undefined;
  /** Resolves the authoritative Ready route for a target User/Instance Spot. */
  readonly spotRouteResolver?: () => ZLinkSpotRouteResolver | undefined;
  readonly actorHandoff: ZLinkActorHandoffCoordinator;
  readonly authorityStore: () =>
    (ZLinkAuthorityStore & ZLinkObjectCreationStore & ZLinkOwnerLeaseStore) | undefined;
  readonly currentOwner: () => ZLinkLocationOwnerToken | undefined;
  /** Service-wire command 42/43/44 bridge, installed after the host runtime is assembled. */
  readonly sessionRelocationWire?: () => ZLinkSessionRelocationWirePort | undefined;
  readonly clearRemoteActorPacketTarget: (actorId: string) => void;
  /** Acquires that permit before the Actor FIFO claims the runnable child. */
  readonly prepareApplicationJob?: ZLinkActorHandoffReplayPreparation;
  readonly reportPostCommitError?: (error: unknown) => void;
  readonly shutdownSignal?: () => AbortSignal | undefined;
}

export class ZLinkActorTransferRuntime {
  //  Spot Actor membership sections 4-5: Join completion idempotency is
  //  process-local. These maps end with the process; nothing is replayed.
  private readonly activeDeferredJoinTerminals = new Map<string, Promise<void>>();
  private readonly deferredJoinTerminals = new BoundedReplayMap<string, true>(
    DEFERRED_JOIN_TERMINAL_CAPACITY
  );

  constructor(private readonly options: ZLinkActorTransferRuntimeOptions) {}

  beginDeferredActorHandoff(actor: ZLinkActor, state: ZLinkActorRuntimeState): void {
    const actorId = actor.context.actorId;
    this.options.actorHandoff.beginProvisional(
      actorId,
      requireSourceObjectGeneration(actorId, state)
    );
    this.options.spotManager()?.captureSourceActorPacketPrefix(actor);
  }

  beginRelocationTargetIngress(
    actorId: string,
    objectGeneration: bigint
  ): (reason?: unknown) => void {
    this.options.actorHandoff.beginProvisional(actorId, objectGeneration);
    return (reason) => this.options.actorHandoff.cancel(actorId, reason);
  }

  captureTargetRequest(
    meshName: string,
    confirm: (
      signal?: AbortSignal
    ) => Promise<import('../foundation/service-stateful-runtime').ServiceRelocationConfirmation>,
    ...[
      origin,
      message,
      buffers,
      reply,
      reject,
      prepareSource,
      onAdmitted,
      localSignal
    ]: Parameters<
      import('../foundation/service-stateful-runtime').ServiceRelocationActorIngressRouter
    >
  ): boolean {
    if (buffers.length < 2) return false;
    const { actorId, nodeRid, generation } = message.target.actor;
    const signal = localSignal ?? this.options.shutdownSignal?.() ?? new AbortController().signal;
    const rejected = (cause?: unknown) =>
      createInternalFrameworkException(
        origin === 'local'
          ? ZLinkFrameworkInternalErrorKind.ActorRouteNotFound
          : ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        `Actor '${actorId}' has no matching target authority.`,
        cause
      );
    const parts = buffers.map((part) => RuntimeMessage.fromOwned(part));
    const captured = this.options.actorHandoff.capture(
      origin,
      actorId,
      parts,
      reply !== undefined,
      undefined,
      { actorId, nodeRid, objectGeneration: generation, meshName },
      undefined,
      message,
      undefined,
      onAdmitted,
      undefined,
      async () => {
        try {
          if (typeof (await confirm(signal)) === 'bigint') {
            await prepareSource(signal);
            signal.throwIfAborted();
            return;
          }
        } catch (error) {
          throw rejected(error);
        }
        throw rejected();
      }
    );
    if (captured === undefined) return false;
    void captured
      .then((response) => {
        if (reply !== undefined && response !== RELOCATED_REQUEST_OWNED_BY_REQUESTER) {
          reply(
            encodeActorReply(
              buffers[0]!,
              ZLinkStreamMessageKind.Response,
              response,
              this.options.messageSerializers,
              this.options.flowCreationEnabled?.() ?? true
            )
          );
        }
      })
      .catch(reject);
    return true;
  }

  /** Relocation activation owns admission; handler terminals are observed independently. */
  admitRelocationPrefix(
    actor: ZLinkActor,
    objectGeneration: bigint,
    packets: readonly ZLinkActorHandoffPacket[],
    start: Promise<void>,
    onResult: (packet: ZLinkActorHandoffPacket, result: ZLinkActorHandoffResult) => Promise<void>
  ): Promise<void> {
    const manager = this.options.spotManager();
    if (manager === undefined) throw new Error('Relocated Actor has no local FIFO owner.');
    const admitted = this.options.actorHandoff.admitTransferredPrefix(
      actor.context.actorId,
      objectGeneration,
      packets,
      (records) => manager.admitSourceActorPacketPrefix(actor.context.actorId, records),
      this.options.prepareApplicationJob,
      start,
      (packet, result) => {
        const delivery = onResult(packet, result);
        void this.observeHandoffReplay(delivery);
        return delivery;
      }
    );
    return admitted.terminal;
  }

  async completeDeferredActorHandoff(
    actor: ZLinkActor,
    _target: ZLinkSpotRouteTarget,
    _targetActorRef: ActorRef
  ): Promise<void> {
    const actorId = actor.context.actorId;
    if (!this.options.actorHandoff.isProvisional(actorId)) return;
    const manager = this.options.spotManager();
    if (manager === undefined) {
      throw new Error(`Actor '${actorId}' same-node Join has no local Spot manager.`);
    }
    const admitted = this.options.actorHandoff.admitDeferredPrefix(
      actorId,
      (drain) => manager.admitSourceActorPacketPrefix(actorId, drain),
      this.options.prepareApplicationJob
    );
    void this.observeHandoffReplay(admitted.terminal);
  }

  async cancelDeferredActorHandoff(
    actor: ZLinkActor,
    _state: ZLinkActorRuntimeState
  ): Promise<void> {
    const admitted = this.admitDeferredSourcePrefix(actor);
    void this.observeHandoffReplay(admitted.terminal);
  }

  prepareDeferredJoinAccepted(
    actorId: string,
    operationId: ZLinkActorJoinOperationId,
    actorRef: ActorRef,
    rawReply: Uint8Array,
    replyContentType?: string
  ): ZLinkDeferredJoinCompletion {
    return createDeferredJoinCompletion(actorId, operationId, actorRef, rawReply, replyContentType);
  }

  /**
   * Runs the completion callback once in the target Actor mailbox.
   * A repeated delivery of the same OperationId in this process observes the
   * first terminal (completion idempotency only).
   */
  async deliverDeferredJoinCompletion(
    completion: ZLinkDeferredJoinCompletion,
    actor: ZLinkActor,
    actorRef: ActorRef,
    submitMailbox: (operation: () => Promise<void>) => Promise<void>,
    signal?: AbortSignal
  ): Promise<void> {
    const terminalKey = deferredJoinTerminalKey(completion);
    if (this.deferredJoinTerminals.get(terminalKey) !== undefined) {
      this.deferredJoinTerminals.touch(terminalKey);
      return;
    }
    const active = this.activeDeferredJoinTerminals.get(terminalKey);
    if (active !== undefined) return await waitForOperation(active, signal);
    const delivery = this.deliverDeferredJoinCompletionCore(
      completion,
      actor,
      actorRef,
      submitMailbox
    );
    this.activeDeferredJoinTerminals.set(terminalKey, delivery);
    void delivery.then(
      () => {
        this.deferredJoinTerminals.remember(terminalKey, true);
        if (this.activeDeferredJoinTerminals.get(terminalKey) === delivery) {
          this.activeDeferredJoinTerminals.delete(terminalKey);
        }
      },
      () => {
        if (this.activeDeferredJoinTerminals.get(terminalKey) === delivery) {
          this.activeDeferredJoinTerminals.delete(terminalKey);
        }
      }
    );
    return await waitForOperation(delivery, signal);
  }

  private async deliverDeferredJoinCompletionCore(
    completion: ZLinkDeferredJoinCompletion,
    actor: ZLinkActor,
    actorRef: ActorRef,
    submitMailbox: (operation: () => Promise<void>) => Promise<void>
  ): Promise<void> {
    const canDeliver = (): boolean =>
      actor.context instanceof DefaultZLinkActorContext &&
      actor.context.canDeliverJoinCompletion(actor);
    if (!canDeliver()) return;
    const targetActorRef = this.options
      .actorManager()
      ?.getState(actor.context.actorId)?.nativeActorRef;
    const currentActorRef =
      targetActorRef === undefined
        ? actorRef
        : toFrameworkActorRef(targetActorRef, actor.context.meshName);
    if (
      completion.actor.actorId !== currentActorRef.actorId ||
      completion.actor.objectGeneration !== currentActorRef.objectGeneration
    ) {
      throw new Error(
        'Deferred Join completion generation fence is stale ' +
          `(completion ${completion.actor.actorId}/${completion.actor.objectGeneration}, ` +
          `actor ${currentActorRef.actorId}/${currentActorRef.objectGeneration}).`
      );
    }
    await submitMailbox(async () => {
      if (!canDeliver()) return;
      if (completion.status === 'failed') {
        await actor.onJoinCompleted?.({
          status: 'failed',
          operationId: completion.operationId,
          kind: completion.kind
        });
        return;
      }
      await actor.onJoinCompleted?.({
        status: 'accepted',
        operationId: completion.operationId,
        actor: currentActorRef,
        reply:
          completion.replyContentType === undefined
            ? undefined
            : wrapFrameworkPayloadMessage(
                RuntimeMessage.from(completion.rawReply),
                this.options.messageSerializers,
                completion.replyContentType,
                undefined,
                'reply'
              )
      });
    });
  }

  private async prepareSourceActorLeave(
    actor: ZLinkActor,
    sourceSpotId: RoutingId | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    if (sourceSpotId !== undefined) {
      const manager = this.options.spotManager();
      if (manager !== undefined) {
        await manager.prepareActorLeaveForTransfer(sourceSpotId, actor, signal);
        return;
      }
    }
    await this.options.notifyEntrySpotActorLeft(actor, signal);
  }

  private async beginSourceActorMove(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    joinId?: ZLinkActorJoinOperationId
  ): Promise<void> {
    state.beginMove(joinId);
    if (!this.options.actorHandoff.isActive(actor.context.actorId)) {
      this.options.actorHandoff.begin(
        actor.context.actorId,
        requireSourceObjectGeneration(actor.context.actorId, state)
      );
    }
    try {
      if (state.spotId !== undefined) {
        if (isRelocationDebugEnabled()) {
          relocationDebug(
            'source_actor_move.await_spot_transfer',
            {
              actorId: actor.context.actorId,
              spotId: String(state.spotId)
            },
            this.options.diagnosticLease?.()
          );
        }
        await this.options.spotManager()?.beginActorTransfer(state.spotId, actor.context.actorId);
        if (isRelocationDebugEnabled()) {
          relocationDebug(
            'source_actor_move.spot_transfer_complete',
            {
              actorId: actor.context.actorId,
              spotId: String(state.spotId)
            },
            this.options.diagnosticLease?.()
          );
        }
      }
    } catch (error) {
      this.options.actorHandoff.cancel(actor.context.actorId);
      state.endMove();
      throw error;
    }
  }

  private async cancelSourceActorMove(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    replayStart: Promise<void> = Promise.resolve()
  ): Promise<void> {
    try {
      if (state.spotId !== undefined) {
        await this.options.spotManager()?.cancelActorTransfer(state.spotId, actor.context.actorId);
      }
    } finally {
      try {
        const admitted = this.admitCanceledSourcePrefix(actor, replayStart);
        void this.observeHandoffReplay(admitted.terminal);
      } finally {
        state.endMove();
      }
    }
  }

  private admitCanceledSourcePrefix(
    actor: ZLinkActor,
    replayStart: Promise<void> = Promise.resolve()
  ): ZLinkActorHandoffPrefixAdmission {
    // The seal-era ingress hold returns to the source queue on a precommit
    // abort. Rejection stays reserved for a source Actor whose dispatch is
    // gone, because held packets then have no queue left to return to.
    const manager = this.options.spotManager();
    if (manager === undefined) {
      this.options.actorHandoff.cancel(actor.context.actorId);
      return { terminal: Promise.resolve() };
    }
    return this.options.actorHandoff.admitCanceledPrefix(
      actor.context.actorId,
      (records) => manager.admitSourceActorPacketPrefix(actor.context.actorId, records),
      this.options.prepareApplicationJob,
      replayStart
    );
  }

  private admitDeferredSourcePrefix(
    actor: ZLinkActor,
    replayStart: Promise<void> = Promise.resolve()
  ): ZLinkActorHandoffPrefixAdmission {
    const manager = this.options.spotManager();
    if (manager === undefined) {
      this.options.actorHandoff.cancel(actor.context.actorId);
      return { terminal: Promise.resolve() };
    }
    return this.options.actorHandoff.admitDeferredPrefix(
      actor.context.actorId,
      (records) => manager.admitSourceActorPacketPrefix(actor.context.actorId, records),
      this.options.prepareApplicationJob,
      replayStart
    );
  }

  private async observeHandoffReplay(release: Promise<void>): Promise<void> {
    try {
      await release;
    } catch (error) {
      // Release drains every held record before rejecting. Lifecycle cleanup
      // must continue, while the existing runtime task boundary retains the
      // one-way/invariant failure for diagnostics.
      try {
        this.options.reportPostCommitError?.(error);
      } catch {
        // Diagnostics cannot interrupt the relocation terminal lifecycle.
      }
    }
  }

  async prepareMaintenanceSession(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    signal?: AbortSignal,
    manageMembership = true,
    relocation?: ServiceWireOperationId,
    relocationTarget?: Pick<ZLinkMeshNodeDescriptor, 'rid' | 'lifecycleGeneration'>,
    joinId?: ZLinkActorJoinOperationId
  ): Promise<{
    readonly target?: ZLinkRemoteBoundSessionTarget;
    readonly handoffBacklog: readonly import('../actors').ZLinkActorHandoffPacket[];
    takeRelocationRelay(): readonly import('../actors').ZLinkActorHandoffPacket[];
    setReplayResults(results: readonly import('../actors').ZLinkActorHandoffResult[]): void;
    commit(
      target: ZLinkSpotRouteTarget,
      targetActorRef: ActorRef,
      targetOwnerFence: ZLinkActorMessageFollowOwnerFence | null
    ): Promise<void>;
    rollback(): Promise<void>;
    discard(reason: unknown, retireSource?: () => Promise<void>): Promise<void>;
  }> {
    if (isRelocationDebugEnabled()) {
      relocationDebug(
        'maintenance_session.begin',
        {
          actorId: actor.context.actorId,
          spotId: state.spotId === undefined ? undefined : String(state.spotId)
        },
        this.options.diagnosticLease?.()
      );
    }
    // Relocation 04 §4.1: the Session owner seals a bound Actor's binding
    // (command 42/43) before the source stops that Actor's application
    // dispatch, so Session messages that arrive after the seal wait at the
    // Session owner and never enter the source handoff backlog. A failed seal
    // leaves the source dispatching; a dispatch stop that fails after the seal
    // releases the matching seal with command 44 abort. The relocation
    // operation owns this seal; the Actor keeps only its current binding
    // (Session–Actor binding §8.1).
    const bound = state.boundSession !== undefined;
    const sealedSession = bound
      ? await this.sealBoundSessionRoute(actor, state, signal, relocation, relocationTarget)
      : undefined;
    try {
      if (manageMembership) {
        await this.beginSourceActorMove(actor, state, joinId);
      } else {
        state.beginMove();
        this.options.actorHandoff.begin(
          actor.context.actorId,
          requireSourceObjectGeneration(actor.context.actorId, state)
        );
      }
    } catch (error) {
      if (sealedSession !== undefined) {
        await this.observeBoundSessionSealAbort(actor, state, sealedSession);
      }
      throw error;
    }
    if (bound) this.options.actorHandoff.sealConnectionBoundIngress(actor.context.actorId);
    relocationDebug(
      'maintenance_session.source_move_complete',
      {
        actorId: actor.context.actorId
      },
      this.options.diagnosticLease?.()
    );
    try {
      const handoffBacklog = this.options.actorHandoff.snapshot(actor.context.actorId);
      let terminal: 'prepared' | 'committed' | 'rolledBack' = 'prepared';
      let replayResults: readonly import('../actors').ZLinkActorHandoffResult[] = [];
      const leaveSourceMembership = async () => {
        if (manageMembership && state.spotId !== undefined) {
          await this.options
            .spotManager()
            ?.commitActorLeaveAfterTransfer(state.spotId, actor.context.actorId);
        }
      };
      return {
        target: sealedSession,
        handoffBacklog,
        takeRelocationRelay: () =>
          this.options.actorHandoff.takeRelocationRelay(actor.context.actorId),
        setReplayResults: (results) => {
          if (terminal === 'prepared') replayResults = [...results];
        },
        commit: async (target, targetActorRef, targetOwnerFence) => {
          if (terminal !== 'prepared') return;
          terminal = 'committed';
          const failures: unknown[] = [];
          try {
            this.options.actorHandoff.complete(
              actor.context.actorId,
              target,
              targetActorRef,
              replayResults,
              targetOwnerFence
            );
          } catch (error) {
            failures.push(error);
          }
          try {
            await leaveSourceMembership();
          } catch (error) {
            failures.push(error);
          }
          try {
            state.endMove();
          } catch (error) {
            failures.push(error);
          }
          if (failures.length > 0) {
            throw failures.length === 1
              ? failures[0]
              : new AggregateError(failures, 'Actor source retirement failed.');
          }
        },
        discard: async (reason, retireSource) => {
          if (terminal !== 'prepared') return;
          terminal = 'rolledBack';
          if (retireSource === undefined) {
            this.options.actorHandoff.failPending(actor.context.actorId, reason);
            return;
          }
          const failures: unknown[] = [];
          try {
            await leaveSourceMembership();
          } catch (error) {
            failures.push(error);
          }
          const retirement = retireSource();
          this.options.actorHandoff.cancel(actor.context.actorId, reason);
          try {
            await retirement;
          } catch (error) {
            failures.push(error);
          }
          if (failures.length > 0) {
            throw failures.length === 1
              ? failures[0]
              : new AggregateError(failures, 'Actor source retirement failed.');
          }
        },
        rollback: async () => {
          if (terminal !== 'prepared') return;
          terminal = 'rolledBack';
          const replayGate = createHandoffReplayGate();
          try {
            if (manageMembership) {
              await this.cancelSourceActorMove(actor, state, replayGate.start);
            } else {
              try {
                const admitted = this.admitCanceledSourcePrefix(actor, replayGate.start);
                void this.observeHandoffReplay(admitted.terminal);
              } finally {
                state.endMove();
              }
            }
            if (sealedSession !== undefined) {
              await this.observeBoundSessionSealAbort(actor, state, sealedSession);
            }
          } finally {
            replayGate.open();
          }
        }
      };
    } catch (error) {
      let sourceRestored = false;
      const replayGate = createHandoffReplayGate();
      try {
        if (manageMembership) {
          try {
            await this.cancelSourceActorMove(actor, state, replayGate.start);
            sourceRestored = true;
          } catch {}
        } else {
          try {
            const admitted = this.admitCanceledSourcePrefix(actor, replayGate.start);
            void this.observeHandoffReplay(admitted.terminal);
            sourceRestored = true;
          } catch {
            // The Session owner keeps the seal until timeout when the source
            // queue could not be restored.
          } finally {
            state.endMove();
          }
        }
        if (sourceRestored && sealedSession !== undefined) {
          await this.observeBoundSessionSealAbort(actor, state, sealedSession);
        }
      } finally {
        replayGate.open();
      }
      throw error;
    }
  }

  async completeRelocationSourceLeave(
    actor: ZLinkActor,
    sourceSpotId: RoutingId | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    await this.prepareSourceActorLeave(actor, sourceSpotId, signal);
  }

  relayMaintenanceTerminal(
    actorId: string,
    packet: ZLinkActorHandoffPacket,
    result: ZLinkActorHandoffResult,
    sourceNodeRid: RoutingId,
    targetAuthorityOwnerGeneration?: bigint
  ): ZLinkActorHandoffTerminalAck {
    return this.options.actorHandoff.acceptRelocatedTerminal(
      actorId,
      packet,
      result,
      sourceNodeRid,
      targetAuthorityOwnerGeneration
    );
  }

  relayCanonicalMaintenanceTerminal(
    operationId: string,
    replyRouteId: string,
    result: () => ZLinkActorHandoffResult,
    sourceNodeRid: RoutingId,
    targetAuthorityOwnerGeneration?: bigint
  ): ZLinkActorHandoffTerminalAck {
    return this.options.actorHandoff.acceptRelocatedTerminalRelay(
      operationId,
      replyRouteId,
      undefined,
      result,
      sourceNodeRid,
      targetAuthorityOwnerGeneration
    );
  }

  async sealBoundSessionRoute(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    signal?: AbortSignal,
    relocation?: ServiceWireOperationId,
    relocationTarget?: Pick<ZLinkMeshNodeDescriptor, 'rid' | 'lifecycleGeneration'>
  ): Promise<ZLinkRemoteBoundSessionTarget | undefined> {
    const target = state.boundSession;
    const actorRef = state.nativeActorRef;
    const owner = this.options.currentOwner();
    if (
      target === undefined ||
      actorRef === undefined ||
      target.bindingGeneration === undefined ||
      target.bindingGeneration <= 0n ||
      target.sessionOwnerNodeGeneration === undefined ||
      target.sessionOwnerId === undefined ||
      target.sessionOwnerLeaseGeneration === undefined ||
      state.locationGeneration === undefined ||
      state.locationGeneration < 0n ||
      owner === undefined
    ) {
      throw new Error(
        `Actor '${actor.context.actorId}' Session route cannot be sealed without its exact source fence.`
      );
    }
    const serviceWire = this.options.sessionRelocationWire?.();
    const authorityStore = this.options.authorityStore();
    if (
      relocation === undefined ||
      relocationTarget === undefined ||
      serviceWire === undefined ||
      authorityStore === undefined ||
      target.sessionRid === undefined
    ) {
      throw new Error(
        `Actor '${actor.context.actorId}' Session relocation requires the command 42/43 service-wire path.`
      );
    }
    const authority = await authorityStore.readAuthority(
      encodeAuthorityKey('actor', actor.context.actorId),
      signal
    );
    const local = this.resolveMeshNode(actor.context.meshName).status();
    if (
      authority.kind !== 'snapshot' ||
      authority.allocation.descriptor.meshName !== actor.context.meshName ||
      !routingIdsEqual(local.routingId, actorRef.nodeRid) ||
      authority.objectGeneration !== actorRef.generation ||
      authority.authorityOwnerGeneration !== state.locationGeneration ||
      authority.ownerId !== owner.ownerId ||
      authority.ownerLeaseGeneration !== owner.leaseGeneration ||
      !routingIdsEqual(authority.allocation.descriptor.rid, actorRef.nodeRid) ||
      authority.allocation.descriptorLifecycleGeneration !== local.lifecycleGeneration ||
      (target.sessionNodeRid !== undefined &&
        !routingIdsEqual(target.sessionNodeRid, target.targetNodeRid))
    ) {
      throw new Error(
        `Actor '${actor.context.actorId}' Session route service-wire source fence is stale.`
      );
    }
    const sourceNodeRid = local.routingId;
    const coordinator = {
      ownerId: authority.ownerId,
      leaseGeneration: authority.ownerLeaseGeneration,
      nodeRid: sourceNodeRid,
      nodeGeneration: local.lifecycleGeneration,
      expectedAuthorityStoreVersion: authority.storeVersion.value
    };
    // Session-Actor binding §4: command 42 carries the Session owner identity
    // stored at bind unchanged.
    const session = {
      sessionOwnerNodeRid: target.targetNodeRid,
      sessionOwnerNodeGeneration: target.sessionOwnerNodeGeneration,
      sessionOwnerId: target.sessionOwnerId,
      sessionOwnerLeaseGeneration: target.sessionOwnerLeaseGeneration,
      sessionRid: target.sessionRid,
      bindingGeneration: target.bindingGeneration
    };
    const request: ServiceSessionRelocationSeal = {
      targetNodeRid: relocationTarget.rid as string,
      targetNodeGeneration: relocationTarget.lifecycleGeneration,
      relocation,
      coordinator,
      senderRole: 'source',
      actor: {
        actor: {
          actorId: actor.context.actorId,
          generation: actorRef.generation,
          nodeRid: sourceNodeRid
        },
        targetNodeGeneration: local.lifecycleGeneration,
        authorityOwnerGeneration: authority.authorityOwnerGeneration,
        ownerLeaseGeneration: authority.ownerLeaseGeneration
      },
      session
    };
    const sealed = {
      ...target,
      previousAuthorityOwnerGeneration: authority.authorityOwnerGeneration,
      previousOwnerLeaseGeneration: authority.ownerLeaseGeneration,
      relocationSealId: serviceSessionRelocationIdentityKey(request),
      serviceWireRelocation: { relocation, coordinator, session, seal: request }
    };
    try {
      const response = await serviceWire.requestSessionRelocationSeal(
        target.routerChannelId,
        target.targetNodeRid,
        request,
        signal
      );
      return response.sealResult === 'bindingAbsent' ? undefined : sealed;
    } catch (error) {
      await this.observeBoundSessionSealAbort(actor, state, sealed);
      throw error;
    }
  }

  async abortBoundSessionRouteSeal(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    target: ZLinkRemoteBoundSessionTarget
  ): Promise<void> {
    const actorRef = state.nativeActorRef;
    if (
      actorRef === undefined ||
      target.bindingGeneration === undefined ||
      target.previousAuthorityOwnerGeneration === undefined ||
      target.previousOwnerLeaseGeneration === undefined
    ) {
      throw new Error(
        `Actor '${actor.context.actorId}' Session route seal cannot be released without its exact fence.`
      );
    }
    const serviceFence = target.serviceWireRelocation;
    const serviceWire = this.options.sessionRelocationWire?.();
    if (serviceFence === undefined || serviceWire === undefined) {
      throw new Error(
        `Actor '${actor.context.actorId}' Session route service-wire release is unavailable.`
      );
    }
    const route: ServiceSessionRelocationRoute = {
      relocation: serviceFence.relocation,
      coordinator: serviceFence.coordinator,
      senderRole: 'source',
      actor: {
        actorId: actor.context.actorId,
        generation: actorRef.generation,
        nodeRid: actorRef.nodeRid
      },
      session: serviceFence.session,
      route: {
        action: 'abort',
        currentAuthorityOwnerGeneration: target.previousAuthorityOwnerGeneration
      }
    };
    if (target.relocationSealId !== serviceSessionRelocationIdentityKey(route)) {
      throw new Error(
        `Actor '${actor.context.actorId}' Session route seal release changed its seal identity.`
      );
    }
    await serviceWire.sendSessionRelocationRoute(
      target.routerChannelId,
      target.targetNodeRid,
      route,
      this.options.shutdownSignal?.()
    );
  }

  private async observeBoundSessionSealAbort(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    sealedSession: ZLinkRemoteBoundSessionTarget
  ): Promise<void> {
    try {
      await this.abortBoundSessionRouteSeal(actor, state, sealedSession);
    } catch (error) {
      try {
        this.options.reportPostCommitError?.(error);
      } catch {
        // Diagnostics cannot replace the relocation failure terminal.
      }
    }
  }

  async getOrCreateRoutedActor(
    actorId: string,
    actorType: string,
    actorRef?: ActorRef,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    actorCreateRequest?: Message,
    signal?: AbortSignal
  ): Promise<{ readonly actor: ZLinkActor; readonly actorRef: ZLinkBackendActorRef }> {
    const actorManager = this.requireActorManager(
      'Routed actor join requires ZLINK_ACTOR_MANAGER.'
    );
    const actor =
      actorRef === undefined
        ? await actorManager.getOrCreateActor(actorId, actorType, signal)
        : await actorManager.getOrCreateWithNativeRef(
            actorId,
            actorType,
            actorRef as unknown as ZLinkBackendActorRef,
            actorCreateRequest === undefined
              ? undefined
              : wrapFrameworkPayloadMessage(actorCreateRequest, this.options.messageSerializers),
            signal
          );
    const state = actorManager.getState(actorId);
    if (state === undefined) {
      throw new Error(`Actor '${actorId}' state was not created.`);
    }
    if (actorRef !== undefined) {
      state.setNativeActorRef(actorRef as unknown as ZLinkBackendActorRef);
      if (remoteBoundSessionTarget !== undefined) {
        state.installBoundSessionBinding(remoteBoundSessionTarget);
      }
      return { actor, actorRef: actorRef as unknown as ZLinkBackendActorRef };
    }
    return {
      actor,
      actorRef: state.ensureNativeActorRef(this.resolveMeshNode(actor.context.meshName))
    };
  }

  commitRoutedActor(actor: ZLinkActor, spotId: RoutingId, spot: ZLinkSpot): void {
    const state = this.options.actorManager()?.getState(actor.context.actorId);
    state?.setJoinedSpot(spotId, spot);
    const actorRef = state?.nativeActorRef;
    const binding = state?.boundSessionValue;
    if (
      actorRef !== undefined &&
      binding?.sessionNodeRid !== undefined &&
      binding.sessionRid !== undefined &&
      binding.bindingGeneration !== undefined
    ) {
      this.resolveMeshNode(actor.context.meshName).restoreActorSessionBinding?.(
        actorRef,
        binding.sessionNodeRid,
        binding.sessionRid,
        binding.bindingGeneration,
        binding
      );
    }
  }

  bindRoutedActorRef(actor: ZLinkActor, actorRef: ActorRef): void {
    const node = this.resolveMeshNode(
      actorRef.meshName.length > 0 ? actorRef.meshName : actor.context.meshName
    );
    const localActorRef = node.actorLookup(actor.context.actorId).actor;
    const targetActorRef = {
      actorId: actorRef.actorId,
      nodeRid: node.status().routingId,
      generation:
        localActorRef.generation > 0n ? localActorRef.generation : actorRef.objectGeneration
    };
    this.options.actorManager()?.getState(actor.context.actorId)?.setNativeActorRef(targetActorRef);
  }

  async claimRoutedActorLocation(
    actor: ZLinkActor,
    spotId: RoutingId,
    spotMeshName: string,
    joinedLocation?: {
      readonly spotGeneration: bigint;
      readonly membershipEpoch: bigint;
    }
  ): Promise<void> {
    const state = this.options.actorManager()?.getState(actor.context.actorId);
    const actorType = state?.actorType;
    const lifecycle = this.options.locationLifecycle();
    if (state === undefined || actorType === undefined || lifecycle === undefined) {
      return;
    }
    const node = this.resolveMeshNode(
      spotMeshName.length > 0 ? spotMeshName : actor.context.meshName
    );
    const location = node.actorLookup(actor.context.actorId);
    const spotGeneration = joinedLocation?.spotGeneration ?? location.spotGeneration;
    const membershipEpoch = joinedLocation?.membershipEpoch ?? location.membershipEpoch;
    if (spotGeneration <= 0n || membershipEpoch <= 0n) {
      throw new Error(
        `Actor '${actor.context.actorId}' committed target location has invalid lifecycle generations.`
      );
    }
    // RoutingId is an opaque byte value, so the committed target is compared by
    // value. Reference equality would reject a matching SPOT read back from the
    // Core lookup.
    if (
      joinedLocation === undefined &&
      (location.spotId === null ||
        location.spotId === undefined ||
        encodeRoutingIdStorageHex(location.spotId as RoutingId) !==
          encodeRoutingIdStorageHex(spotId))
    ) {
      throw new Error(
        `Actor '${actor.context.actorId}' Core location does not match the committed target SPOT.`
      );
    }
    const deadline = performance.now() + TRANSFER_RESOLUTION_TIMEOUT_MS;
    const ownerNodeGeneration = node.status().lifecycleGeneration;
    if (ownerNodeGeneration <= 0n) {
      throw new Error(
        `Actor '${actor.context.actorId}' owner MeshNode has no valid lifecycle generation.`
      );
    }
    const authority = await this.options
      .authorityStore()
      ?.readAuthority(encodeAuthorityKey('actor', actor.context.actorId));
    if (
      authority?.kind === 'snapshot' &&
      authority.allocation.state === 'active' &&
      routingIdsEqual(authority.allocation.descriptor.rid, node.status().routingId) &&
      authority.allocation.descriptorLifecycleGeneration === ownerNodeGeneration
    ) {
      state.setLocationGeneration(authority.authorityOwnerGeneration);
      state.setJoinedSpot(spotId, state.spot, membershipEpoch, spotGeneration);
      await this.installNativeActorPacketTarget(state, spotId, spotGeneration, node);
      return;
    }
    let claim;
    for (;;) {
      claim = await lifecycle.takeoverActorJoinedSpot(
        actorType,
        actor.context.actorId,
        toFrameworkActorRef(state.nativeActorRef ?? (location.actor as never), spotMeshName),
        spotMeshName,
        spotId,
        spotGeneration,
        membershipEpoch,
        ownerNodeGeneration,
        async () => state.clearAfterDestroy()
      );
      if (claim.status !== 'conflict' || performance.now() >= deadline) {
        break;
      }
      await new Promise<void>((resolve) => setTimeout(resolve, TRANSFER_POLL_INTERVAL_MS));
    }
    if (claim.status === 'conflict') {
      throw new Error(`Actor '${actor.context.actorId}' target location takeover was rejected.`);
    }
    if (claim.generation !== undefined) {
      state.setLocationGeneration(claim.generation);
    }
    state.setJoinedSpot(spotId, state.spot, membershipEpoch, spotGeneration);
    state.markLocationOwned();
    await this.installNativeActorPacketTarget(state, spotId, spotGeneration, node);
  }

  private async installNativeActorPacketTarget(
    state: ZLinkActorRuntimeState,
    spotId: RoutingId,
    spotGeneration: bigint,
    node: ZLinkBackendMeshNode
  ): Promise<void> {
    const target = await this.options.spotRouteResolver?.()?.resolve(spotId);
    if (target === undefined || target.spotKind === 'entry') return;
    if (
      !routingIdsEqual(target.spotId, spotId) ||
      !routingIdsEqual(target.targetNodeRid, node.status().routingId) ||
      target.targetSpotGeneration !== spotGeneration
    ) {
      throw new Error('Committed native Actor target does not match its Ready Spot route.');
    }
    state.setRemoteActorPacketTarget(target);
  }

  /**
   * Publishes the committed route of the Session seal that the relocation
   * operation carried to this target (command 44, Session–Actor binding §8.2).
   */
  async publishRoutedActorOwnership(
    actor: ZLinkActor,
    sealedSession: ZLinkRemoteBoundSessionTarget | undefined
  ): Promise<void> {
    const state = this.options.actorManager()?.getState(actor.context.actorId);
    const actorRef = state?.nativeActorRef;
    const generation = state?.locationGeneration;
    // Non-relocation callers pass undefined; a destroyed Actor has no live native target.
    if (state === undefined || actorRef === undefined || generation === undefined) return;
    if (sealedSession?.serviceWireRelocation === undefined) return;
    await this.publishBoundSessionOwnership(
      actor.context.actorId,
      actorRef,
      generation,
      sealedSession,
      this.options.currentOwner()?.leaseGeneration
    );
  }

  async openRoutedActorSession(_actor: ZLinkActor): Promise<void> {}

  private requireActorManager(message: string): ZLinkActorTransferRuntimeActorManager {
    const actorManager = this.options.actorManager();
    if (actorManager === undefined) {
      throw new Error(message);
    }
    return actorManager;
  }

  async publishBoundSessionOwnership(
    actorId: string,
    actorRef: ZLinkBackendActorRef,
    ownershipGeneration: bigint,
    target: ZLinkRemoteBoundSessionTarget | undefined,
    targetOwnerLeaseGeneration: bigint | undefined
  ): Promise<void> {
    if (target === undefined) {
      return;
    }
    const serviceFence = target.serviceWireRelocation;
    const serviceWire =
      serviceFence === undefined ? undefined : this.options.sessionRelocationWire?.();
    if (serviceFence === undefined) {
      throw new SessionRoutePreSendError(
        `Actor '${actorId}' command 44 has no service-wire relocation fence.`
      );
    }
    {
      if (
        target.bindingGeneration === undefined ||
        target.previousAuthorityOwnerGeneration === undefined ||
        target.bindingGeneration <= 0n ||
        target.previousAuthorityOwnerGeneration < 0n ||
        ownershipGeneration <= target.previousAuthorityOwnerGeneration
      ) {
        throw new SessionRoutePreSendError(
          `Actor '${actorId}' command 44 Session route fence is incomplete.`
        );
      }
      if (serviceWire === undefined) {
        throw new SessionRoutePreSendError(
          `Actor '${actorId}' command 44 service-wire bridge is unavailable.`
        );
      }
      let authority: Awaited<ReturnType<ZLinkAuthorityStore['readAuthority']>> | undefined;
      try {
        authority = await this.options
          .authorityStore()
          ?.readAuthority(encodeAuthorityKey('actor', actorId), this.options.shutdownSignal?.());
      } catch (error) {
        throw new SessionRouteAuthorityCheckError(
          `Actor '${actorId}' command 44 authority lookup failed.`,
          { cause: error }
        );
      }
      if (
        authority?.kind !== 'snapshot' ||
        authority.objectGeneration !== actorRef.generation ||
        authority.authorityOwnerGeneration !== ownershipGeneration ||
        authority.ownerLeaseGeneration !== targetOwnerLeaseGeneration ||
        !routingIdsEqual(authority.allocation.descriptor.rid, actorRef.nodeRid)
      ) {
        throw new SessionRouteAuthorityCheckError(
          `Actor '${actorId}' command 44 target authority fence is stale.`
        );
      }
      const targetNodeRid = actorRef.nodeRid;
      await serviceWire.sendSessionRelocationRoute(
        target.routerChannelId,
        target.targetNodeRid,
        {
          relocation: serviceFence.relocation,
          coordinator: serviceFence.coordinator,
          senderRole: 'target',
          actor: {
            actorId,
            generation: actorRef.generation,
            nodeRid: targetNodeRid
          },
          session: serviceFence.session,
          route: {
            action: 'commit',
            previousAuthorityOwnerGeneration: target.previousAuthorityOwnerGeneration,
            targetAuthorityOwnerGeneration: ownershipGeneration,
            targetNodeRid,
            targetNodeGeneration: authority.allocation.descriptorLifecycleGeneration,
            targetOwnerLeaseGeneration: authority.ownerLeaseGeneration
          }
        },
        this.options.shutdownSignal?.()
      );
      return;
    }
  }

  private resolveMeshNode(meshName: string | undefined): ZLinkBackendMeshNode {
    return this.options.requireMeshNode(meshName);
  }
}

function deferredJoinTerminalKey(completion: ZLinkDeferredJoinCompletion): string {
  return (
    `${completion.actor.actorId}:${completion.actor.objectGeneration.toString()}:` +
    operationIdentityKey(completion.operationId)
  );
}

function waitForOperation<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return operation;
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener('abort', abort, { once: true });
    operation.then(
      (value) => {
        signal.removeEventListener('abort', abort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      }
    );
  });
}
