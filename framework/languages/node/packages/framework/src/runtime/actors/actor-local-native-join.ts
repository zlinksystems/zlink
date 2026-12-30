import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { randomUUID } from 'node:crypto';
import {
  type RoutingId,
  type ZLinkActor,
  type ZLinkActorJoinOperationId,
  type ZLinkMessageSerializer,
  type ZLinkSpot,
  type ZLinkSpotActorJoinResult,
  ZLinkSpotKind
} from '../../contracts';

import type { Message } from '../../contracts/Common/Message';
import { createAbortError, throwIfAborted } from '../abort';
import type { ZLinkBackendActorRef, ZLinkBackendMeshNode } from '../backend/contracts';
import {
  closeMeshCompletion,
  type ZLinkMeshCompletion,
  type ZLinkMeshCompletionTable
} from '../backend/mesh-completion-table';
import { isBackendNotConnectedError } from '../backend/runtime-values';
import { createRandomOperationIdentity } from '../foundation/operation-identity';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKindFromWireReply,
  wireReplyFailureException
} from '../framework-errors-internal';
import type { ZLinkLocationLifecycle } from '../locations';
import { frameworkPayloadContentType } from '../messaging/payload-codec';
import { remainingActorRequestTimeout } from './actor-request-deadline';
import { routingIdsEqual, toBackendRoutingId } from '../routing-id';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import { ZLinkSpotSerialTurnExecutor } from '../spots/spot-serial-turn-executor';
import type { ZLinkActorJoinRelocation } from './actor-join-relocation';
import { ZLINK_REMOTE_ACTOR_JOIN_PACKET } from './actor-remote-wire';
import type { ZLinkActorLeave, ZLinkActorJoinRuntimeResult } from './actor-runtime-contracts';
import {
  ZLinkActorRuntimeState,
  toFrameworkActorRef,
  toFrameworkRoutingId
} from './actor-runtime-state';
import type { ZLinkPostCommitActorBinder } from './post-commit-actor-binder';
const LOCAL_JOIN_RESOLUTION_TIMEOUT_MS = 5_000;
const LOCAL_JOIN_POLL_INTERVAL_MS = 10;

const ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME = 'ZLinkFrameworkActorJoinRequest';

export interface ZLinkLocalNativeActorJoinOptions {
  readonly locationLifecycle?: ZLinkLocationLifecycle;
  readonly invalidateSpotRouteIfMatches?: (used: ZLinkSpotRouteTarget) => void;
  readonly localSpotJoin?: (
    spotId: RoutingId,
    actor: ZLinkActor,
    request: Message,
    commit: (spot: ZLinkSpot) => Promise<void>,
    signal?: AbortSignal,
    leaveSource?: () => Promise<void>,
    contentType?: string
  ) => Promise<ZLinkSpotActorJoinResult>;
  readonly localEntryJoin?: (actor: ZLinkActor, signal?: AbortSignal) => Promise<void>;
  readonly localSourceLeave?: (
    actor: ZLinkActor,
    spotId: RoutingId | undefined,
    signal?: AbortSignal,
    joined?: Promise<void>
  ) => Promise<void>;
  readonly reportSourceLeaveError: (error: unknown) => void;
  readonly postCommitBinder?: ZLinkPostCommitActorBinder;
  readonly completionTableProvider: (
    meshName: string | undefined
  ) => ZLinkMeshCompletionTable | undefined;
  readonly actorJoinRelocation?: ZLinkActorJoinRelocation;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
}

/** Selects local membership commits or remote Actor relocation. */
export class ZLinkLocalNativeActorJoin {
  constructor(private readonly options: ZLinkLocalNativeActorJoinOptions) {}

  async joinSpot(
    node: ZLinkBackendMeshNode,
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    actorRef: ZLinkBackendActorRef,
    spotId: RoutingId,
    spotRouteTarget: ZLinkSpotRouteTarget | undefined,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId?: ZLinkActorJoinOperationId,
    deadlineAtMs?: number,
    releaseClaim?: () => void
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    if (signal?.aborted === true) throw createAbortError();
    const target = requireUserSpotRoute(spotRouteTarget, spotId);
    if (target.authorityState === 'closing') {
      throw ZLinkSpotSerialTurnExecutor.closingAdmissionError();
    }
    const remote = !routingIdsEqual(
      toFrameworkRoutingId(node.status().routingId),
      target.targetNodeRid
    );
    if (remote) {
      return await this.relocateRemoteActorJoin(
        node,
        actor,
        state,
        actorRef,
        target,
        request,
        timeoutMs,
        signal,
        completionOperationId,
        false,
        deadlineAtMs,
        releaseClaim
      );
    }
    return await this.joinLocal(
      node,
      actor,
      state,
      actorRef,
      target,
      target.spotId,
      request,
      signal
    );
  }

  async joinEntrySpot(
    node: ZLinkBackendMeshNode,
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    actorRef: ZLinkBackendActorRef,
    nodeRid: RoutingId,
    spotRouteTarget: ZLinkSpotRouteTarget | undefined,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId?: ZLinkActorJoinOperationId,
    deadlineAtMs?: number,
    releaseClaim?: () => void
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    if (signal?.aborted === true) throw createAbortError();
    const targetNodeRid = spotRouteTarget?.targetNodeRid ?? nodeRid;
    const remote =
      spotRouteTarget !== undefined &&
      (!routingIdsEqual(
        toFrameworkRoutingId(node.status().routingId),
        spotRouteTarget.targetNodeRid
      ) ||
        !routingIdsEqual(toFrameworkRoutingId(actorRef.nodeRid), spotRouteTarget.targetNodeRid));
    if (remote) {
      return await this.relocateRemoteActorJoin(
        node,
        actor,
        state,
        actorRef,
        spotRouteTarget!,
        request,
        timeoutMs,
        signal,
        completionOperationId,
        true,
        deadlineAtMs,
        releaseClaim
      );
    }
    return await this.joinLocalEntry(
      node,
      actor,
      state,
      actorRef,
      request,
      signal,
      targetNodeRid,
      spotRouteTarget?.spotId,
      spotRouteTarget?.routerChannelId
    );
  }

  async joinLocalEntry(
    node: ZLinkBackendMeshNode,
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    actorRef: ZLinkBackendActorRef,
    request: Message,
    signal: AbortSignal | undefined,
    targetNodeRid: RoutingId,
    storeSpotId?: RoutingId,
    routerChannelId?: string,
    leave?: ZLinkActorLeave
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    const target = {
      routerChannelId: routerChannelId ?? runtimeActorMeshName(actor, state, ''),
      targetNodeRid,
      spotId: toFrameworkRoutingId(node.entrySpot().routingId),
      spotKind: ZLinkSpotKind.Entry,
      targetSpotGeneration: node.entrySpot().status().lifecycleGeneration
    };
    return await this.joinLocal(
      node,
      actor,
      state,
      actorRef,
      target,
      storeSpotId ?? target.spotId,
      request,
      signal,
      leave
    );
  }

  private async joinLocal(
    node: ZLinkBackendMeshNode,
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    actorRef: ZLinkBackendActorRef,
    target: ZLinkSpotRouteTarget,
    storeSpotId: RoutingId,
    request: Message,
    signal: AbortSignal | undefined,
    leave?: ZLinkActorLeave
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    const meshName = runtimeActorMeshName(actor, state, target.routerChannelId);
    const activeExemptRelocationId =
      leave?.insideJoin !== undefined
        ? () =>
            leave.insideJoin!()
              ? this.options.actorJoinRelocation?.activeJoinedActorRelocationId?.(
                  actor.context.actorId
                )
              : undefined
        : undefined;
    // The previous relocation's target flow may still write this Actor's authority row and
    // location (Relocation Flow §9); commit only after it ends, as a cross-node Join does.
    await this.options.actorJoinRelocation?.awaitPreviousActorRelocation?.(
      actor.context.actorId,
      signal,
      activeExemptRelocationId?.()
    );
    // The preceding relocation may have changed the source.
    leave?.ensureSource();
    const locationAfterPrevious = node.actorLookup(actor.context.actorId);
    if (routingIdsEqual(toFrameworkRoutingId(locationAfterPrevious.spotId), target.spotId)) {
      return { accepted: true, actor: toFrameworkActorRef(actorRef, meshName) };
    }
    if (state.actorType === undefined)
      throw new Error('Local Actor Join requires a registered Actor type.');
    const actorType = state.actorType;
    const previousSpotId = state.spotId;
    const spotGeneration = target.targetSpotGeneration;
    if (
      spotGeneration === undefined ||
      spotGeneration <= 0n ||
      node.restoreActorAuthority === undefined
    ) {
      throw new Error(
        'Local Actor Join requires a valid target generation and stateful membership runtime.'
      );
    }
    const membershipEpoch = locationAfterPrevious.membershipEpoch + 1n;
    const currentActor = toFrameworkActorRef(actorRef, meshName);
    const authorityOwnerGeneration = state.locationGeneration ?? actorRef.generation;
    const commit = async (spot?: ZLinkSpot): Promise<void> => {
      throwIfAborted(signal);
      await this.options.locationLifecycle?.commitActorMembership(
        actorType,
        currentActor,
        authorityOwnerGeneration,
        storeSpotId,
        spotGeneration,
        target.spotKind === ZLinkSpotKind.Entry ? ZLinkSpotKind.Entry : ZLinkSpotKind.User,
        node.status().lifecycleGeneration,
        signal,
        activeExemptRelocationId
      );
      const committedActor = node.restoreActorAuthority!(
        actor.context.actorId,
        actorType,
        actorRef.generation,
        authorityOwnerGeneration,
        target.spotKind === ZLinkSpotKind.Entry ? undefined : String(target.spotId),
        spotGeneration,
        membershipEpoch
      );
      state.setNativeActorRef(committedActor);
      if (target.spotKind === ZLinkSpotKind.Entry) state.clearJoinedSpot();
      else state.setJoinedSpot(target.spotId, spot, membershipEpoch, spotGeneration);
      state.setRemoteActorPacketTarget(
        target.spotKind === ZLinkSpotKind.Entry ? undefined : target
      );
    };
    const leaveSource = async (): Promise<void> => {
      void this.options.localSourceLeave?.(actor, previousSpotId, signal).catch((error) => {
        this.options.reportSourceLeaveError(error);
      });
    };
    let response: ZLinkSpotActorJoinResult;
    if (target.spotKind === ZLinkSpotKind.Entry) {
      if (this.options.localEntryJoin === undefined)
        throw new Error('Local Entry Actor Join runtime is not configured.');
      await commit();
      if (leave !== undefined) {
        // Reserve the source lifecycle position before the caller can Close.
        // A synchronous shutdown refusal after the commit cannot undo it.
        const notify = async () => this.options.localEntryJoin!(actor);
        const joined = notify().catch((error) => this.options.reportSourceLeaveError(error));
        try {
          void this.options
            .localSourceLeave?.(actor, previousSpotId, undefined, joined)
            .catch((error) => this.options.reportSourceLeaveError(error));
        } catch (error) {
          this.options.reportSourceLeaveError(error);
        } finally {
          leave.committed();
        }
        await joined;
      } else {
        try {
          await this.options.localEntryJoin(actor, signal);
        } finally {
          await leaveSource();
        }
      }
      response = { accepted: true };
    } else {
      if (this.options.localSpotJoin === undefined)
        throw new Error('Local Spot Actor Join runtime is not configured.');
      response = await this.options.localSpotJoin(
        target.spotId,
        actor,
        request,
        commit,
        signal,
        leaveSource,
        frameworkPayloadContentType(request)
      );
    }
    return {
      accepted: response.accepted,
      actor: toFrameworkActorRef(state.nativeActorRef ?? actorRef, meshName),
      reply: response.reply as Message | undefined
    };
  }

  private async waitForJoinCompletion(
    submit: () => { readonly high: bigint; readonly low: bigint },
    completions: ZLinkMeshCompletionTable,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    deadlineAtMs?: number
  ): Promise<ZLinkMeshCompletion> {
    // The operation ID identifies one Core request. Once it is submitted, a
    // NotConnected completion is terminal for that request; resubmitting it
    // could execute the target lifecycle twice after a delayed reply.
    return submitJoinWhenConnected(
      () => completions.submit(submit, signal),
      timeoutMs,
      signal,
      deadlineAtMs
    );
  }

  private async relocateRemoteActorJoin(
    node: ZLinkBackendMeshNode,
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    actorRef: ZLinkBackendActorRef,
    target: ZLinkSpotRouteTarget,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId: ZLinkActorJoinOperationId | undefined,
    entrySpot: boolean,
    deadlineAtMs?: number,
    releaseClaim?: () => void
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    deadlineAtMs ??= timeoutMs === undefined ? undefined : performance.now() + timeoutMs;
    const actorType = state.actorType;
    if (actorType === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        `Actor '${actor.context.actorId}' canonical remote Join identity is not configured.`
      );
    }
    const meshName = runtimeActorMeshName(actor, state, target.routerChannelId);
    this.options.actorJoinRelocation?.requireRelocatableActor?.(
      state.meshName ?? meshName,
      actorType
    );
    const completions = this.requireCompletions(state.meshName ?? meshName);
    let relocationId: string = randomUUID();
    const operationId = completionOperationId ?? createRandomOperationIdentity();
    const completionRequested = completionOperationId !== undefined;
    const actorAuthorityFence = remoteJoinAuthorityFence(
      node,
      state,
      this.options.locationLifecycle?.currentOwnerToken?.leaseGeneration
    );
    // Command 28 is usable only when both the source Actor authority fence
    // and the backend's canonical entry point are present.  Until then keep
    // the existing internal admission route (wire protocol §10); fabricating
    // an Actor fence from the destination Spot would let a stale source pass
    // receiver-side Authority-row equality.
    const canonicalAdmission =
      actorAuthorityFence === undefined || !supportsCanonicalActorJoin(node, entrySpot)
        ? undefined
        : {
            request: actorJoinApplicationPayload(request),
            actorFence: {
              targetNodeGeneration: actorAuthorityFence.nodeGeneration,
              authorityOwnerGeneration: actorAuthorityFence.authorityOwnerGeneration,
              ownerLeaseGeneration: actorAuthorityFence.ownerLeaseGeneration
            },
            local: { phase: 'admission', transferId: relocationId } as const
          };
    const entryFence =
      entrySpot &&
      target.targetSpotGeneration !== undefined &&
      target.targetNodeGeneration !== undefined &&
      target.authorityOwnerGeneration !== undefined &&
      target.ownerLeaseGeneration !== undefined
        ? {
            spot: { spotId: String(target.spotId), generation: target.targetSpotGeneration },
            targetNodeRid: String(target.targetNodeRid),
            targetNodeGeneration: target.targetNodeGeneration,
            authorityOwnerGeneration: target.authorityOwnerGeneration,
            ownerLeaseGeneration: target.ownerLeaseGeneration
          }
        : undefined;
    const admission = await this.waitForJoinCompletion(
      () => {
        const remainingTimeoutMs = remainingActorRequestTimeout(
          actor.context.actorId,
          deadlineAtMs
        );
        const legacyAdmission =
          canonicalAdmission === undefined
            ? legacyRemoteActorJoinPayload(actor, state, actorRef, target, request, relocationId)
            : undefined;
        return canonicalAdmission === undefined
          ? entrySpot
            ? node.joinActorEntrySpot(
                actorRef,
                toBackendRoutingId(target.targetNodeRid),
                legacyAdmission!,
                remainingTimeoutMs,
                entryFence
              )
            : node.joinActorSpot(
                actorRef,
                toBackendRoutingId(target.targetNodeRid),
                toBackendRoutingId(target.spotId),
                target.targetSpotGeneration!,
                legacyAdmission!,
                remainingTimeoutMs
              )
          : entrySpot
            ? node.joinActorEntrySpotCanonical!(
                actorRef,
                toBackendRoutingId(target.targetNodeRid),
                canonicalAdmission.request,
                canonicalAdmission.actorFence,
                canonicalAdmission.local,
                remainingTimeoutMs,
                entryFence
              )
            : node.joinActorSpotCanonical!(
                actorRef,
                toBackendRoutingId(target.targetNodeRid),
                toBackendRoutingId(target.spotId),
                target.targetSpotGeneration!,
                canonicalAdmission.request,
                canonicalAdmission.actorFence,
                canonicalAdmission.local,
                remainingTimeoutMs
              );
      },
      completions,
      timeoutMs,
      signal,
      deadlineAtMs
    );
    const failureKind = internalFrameworkErrorKindFromWireReply(
      admission.terminalResult,
      admission.failureCode
    );
    if (
      failureKind === ZLinkFrameworkInternalErrorKind.ActorLocationStale ||
      failureKind === ZLinkFrameworkInternalErrorKind.SpotGenerationStale ||
      failureKind === ZLinkFrameworkInternalErrorKind.SpotMoving
    ) {
      this.options.invalidateSpotRouteIfMatches?.(target);
    }
    const control = admission.kindData;
    if (control?.kind !== 'actorJoinCompletion' || control.actor === null) {
      closeMeshCompletion(admission);
      const message = `Actor admission failed for '${actor.context.actorId}' with result '${admission.terminalResult}' and failure code '${admission.failureCode}'.`;
      //  Classify the (terminal, fine) pair instead of collapsing to NotFound
      //  (spec 32-framework-error-model:83-118); an OK terminal with no join
      //  control is a protocol violation.
      throw admission.terminalResult !== 0 || admission.failureCode !== 0
        ? wireReplyFailureException(admission.terminalResult, admission.failureCode, message)
        : createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestProtocolError,
            message
          );
    }
    if (control.joinResult !== 0) {
      try {
        return {
          accepted: false,
          actor: toFrameworkActorRef(
            control.actor as never,
            runtimeActorMeshName(actor, state, target.routerChannelId)
          ),
          reply: admission.parts[0]
        };
      } finally {
        disposeParts(admission.parts.slice(1));
      }
    }
    if (admission.terminalResult !== 0 || admission.failureCode !== 0) {
      closeMeshCompletion(admission);
      throw wireReplyFailureException(
        admission.terminalResult,
        admission.failureCode,
        `Actor admission failed for '${actor.context.actorId}' with result '${admission.terminalResult}' and failure code '${admission.failureCode}'.`
      );
    }
    disposeParts(admission.parts.slice(1));
    if (control.canonicalHandoffId !== undefined) {
      // Command 28 derives the canonical handoff identity from its authenticated
      // source fence and correlation. Direct recovery requires that exact value
      // to own the relocation aggregate as well; the public OperationId remains
      // a separate request-completion identity.
      relocationId = canonicalHandoffRelocationId(control.canonicalHandoffId);
    }
    const relocation = this.options.actorJoinRelocation;
    if (relocation === undefined) {
      admission.parts[0]?.close();
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        `Actor '${actor.context.actorId}' canonical remote Join relocation is not configured.`
      );
    }
    let relocated;
    try {
      if (
        operationId.high.toString(16).padStart(16, '0') +
          operationId.low.toString(16).padStart(16, '0') ===
        relocationId.replaceAll('-', '')
      ) {
        throw new Error('Actor Join OperationId must be distinct from RelocationId.');
      }
      relocated = await relocation.relocateActorJoin({
        meshName,
        actor,
        state,
        target,
        relocationId,
        operationId,
        completionRequested,
        releaseClaim,
        ...(signal === undefined
          ? { signal: undefined, deadlineAtMs: undefined }
          : { signal, deadlineAtMs }),
        ...(control.canonicalHandoffId === undefined || canonicalAdmission === undefined
          ? {}
          : {
              canonicalRecovery: {
                handoffId: control.canonicalHandoffId,
                requestContentType: canonicalAdmission.request.contentType,
                request: Buffer.from(canonicalAdmission.request.payload),
                replyContentType: control.replyContentType,
                reply: Buffer.from(admission.parts[0]?.data() ?? []),
                actorNodeGeneration: actorAuthorityFence!.nodeGeneration,
                expectedOwnerLeaseGeneration: actorAuthorityFence!.ownerLeaseGeneration,
                targetNodeGeneration: target.targetNodeGeneration!,
                targetSpotGeneration: control.location.spotGeneration,
                targetAuthorityOwnerGeneration: actorAuthorityFence!.authorityOwnerGeneration,
                targetSpotAuthorityOwnerGeneration: target.authorityOwnerGeneration ?? 1n
              }
            }),
        advertisedReceiveChunkLimitBytes: control.receiveChunkLimitBytes
      });
    } catch (error) {
      admission.parts[0]?.close();
      throw error;
    }
    if (relocated.sourceCleanup !== undefined) {
      admission.parts[0]?.close();
      return { accepted: false, sourceCleanup: relocated.sourceCleanup };
    }
    state.setNativeActorRef(relocated.actorRef);
    if (entrySpot) {
      state.clearJoinedSpot();
      state.setRemoteActorPacketTarget(undefined);
    } else {
      state.setJoinedSpot(
        target.spotId,
        undefined,
        relocated.membershipEpoch,
        relocated.spotGeneration
      );
      state.setRemoteActorPacketTarget(target);
    }
    const targetActorRef = toFrameworkActorRef(
      relocated.actorRef,
      runtimeActorMeshName(actor, state, target.routerChannelId)
    );
    await this.options.postCommitBinder?.bind(targetActorRef);
    return {
      accepted: true,
      actor: targetActorRef,
      reply: admission.parts[0]
    };
  }

  private requireCompletions(meshName: string | undefined): ZLinkMeshCompletionTable {
    const completions = this.options.completionTableProvider(meshName);
    if (completions === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        'Actor join runtime is not started.'
      );
    }
    return completions;
  }
}

function remoteJoinAuthorityFence(
  node: ZLinkBackendMeshNode,
  state: ZLinkActorRuntimeState,
  ownerLeaseGeneration: bigint | undefined
):
  | {
      readonly nodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    }
  | undefined {
  if (state.locationGeneration === undefined || ownerLeaseGeneration === undefined) {
    return undefined;
  }
  return {
    nodeGeneration: node.status().lifecycleGeneration,
    authorityOwnerGeneration: state.locationGeneration,
    ownerLeaseGeneration
  };
}

function supportsCanonicalActorJoin(node: ZLinkBackendMeshNode, entrySpot: boolean): boolean {
  return entrySpot
    ? typeof node.joinActorEntrySpotCanonical === 'function'
    : typeof node.joinActorSpotCanonical === 'function';
}

function actorJoinApplicationPayload(request: Message) {
  return {
    packetName: ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME,
    contentType: frameworkPayloadContentType(request),
    payload: Buffer.from(request.data())
  };
}

function legacyRemoteActorJoinPayload(
  actor: ZLinkActor,
  state: ZLinkActorRuntimeState,
  actorRef: ZLinkBackendActorRef,
  target: ZLinkSpotRouteTarget,
  request: Message,
  transferId: string
) {
  // The pre-command-28 route keeps its own JSON envelope.  It is selected
  // only when this backend cannot prove the source Actor fence needed for
  // canonical admission; it never substitutes target-Spot values as an Actor
  // authority fence.
  const payload = Buffer.from(
    JSON.stringify({
      packetName: ZLINK_REMOTE_ACTOR_JOIN_PACKET,
      phase: 'admission',
      transferId,
      spotId: String(target.spotId),
      actorId: actor.context.actorId,
      actorType: state.actorType,
      actorNodeRid: String(actorRef.nodeRid),
      actorGeneration: actorRef.generation.toString(),
      ...(state.spotId === undefined ? {} : { sourceSpotId: String(state.spotId) }),
      ...(target.routerChannelId.length === 0 ? {} : { routerChannelId: target.routerChannelId }),
      request: Buffer.from(request.data()).toString('base64'),
      requestContentType: frameworkPayloadContentType(request)
    })
  );
  return {
    packetName: ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME,
    contentType: ZlinkStreamContentType.Json,
    payload,
    // Older in-process MeshNode adapters consume the fallback as a Message.
    // Keep that structural view without changing the typed service payload.
    data: () => payload,
    getString: (encoding?: BufferEncoding) => payload.toString(encoding)
  };
}

function canonicalHandoffRelocationId(handoffId: string): string {
  const hex = handoffId.replaceAll('-', '').toLowerCase();
  if (!/^[0-9a-f]{32}$/u.test(hex) || /^0+$/u.test(hex)) {
    throw new TypeError('Canonical Actor Join handoff id is not a non-zero 128-bit identity.');
  }
  return (
    `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}` +
    `-${hex.slice(16, 20)}-${hex.slice(20)}`
  );
}

function runtimeActorMeshName(
  actor: ZLinkActor,
  state: ZLinkActorRuntimeState,
  fallback: string
): string {
  const context = (
    actor as unknown as {
      readonly context?: { readonly meshName?: string };
    }
  ).context;
  const stateMeshName = (state as unknown as { readonly meshName?: string } | undefined)?.meshName;
  return context?.meshName ?? stateMeshName ?? fallback;
}

async function submitJoinWhenConnected<T>(
  submit: () => T,
  timeoutMs: number | undefined,
  signal: AbortSignal | undefined,
  deadlineAtMs?: number
): Promise<T> {
  const deadline = Math.min(
    deadlineAtMs ?? Infinity,
    performance.now() +
      Math.min(timeoutMs ?? LOCAL_JOIN_RESOLUTION_TIMEOUT_MS, LOCAL_JOIN_RESOLUTION_TIMEOUT_MS)
  );
  for (;;) {
    throwIfAborted(signal);
    try {
      return submit();
    } catch (error) {
      if (!isBackendNotConnectedError(error) || performance.now() >= deadline) {
        throw error;
      }
      await new Promise<void>((resolve) => setTimeout(resolve, LOCAL_JOIN_POLL_INTERVAL_MS));
    }
  }
}

function requireUserSpotRoute(
  target: ZLinkSpotRouteTarget | undefined,
  spotId: RoutingId
): ZLinkSpotRouteTarget & { readonly targetSpotGeneration: bigint } {
  if (target?.targetSpotGeneration === undefined || target.targetSpotGeneration <= 0n) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
      `SPOT '${spotId}' has no valid Core lifecycle generation.`
    );
  }
  return target as ZLinkSpotRouteTarget & { readonly targetSpotGeneration: bigint };
}

function disposeParts(parts: readonly Message[]): void {
  for (const part of parts) {
    part.close();
  }
}
