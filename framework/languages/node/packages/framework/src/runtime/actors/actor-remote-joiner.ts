import { createJoinDeadline } from './actor-context';
import type { ActorRef, RoutingId, ZLinkActor, ZLinkMessageSerializer } from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Rows';
import type { ZLinkBackendMeshNode, ZLinkMeshCompletionTable } from '../backend';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import type { ZLinkLocationLifecycle } from '../locations';
import { throwIfAborted } from '../abort';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkSpotRouteResolver } from '../spots/spot-routing-internal';
import type {
  ZLinkActorJoinCoordinator,
  ZLinkActorLeave,
  ZLinkActorJoinRuntimeResult
} from './actor-runtime-contracts';
import type { ZLinkActorSourceTransfer } from './actor-source-transfer';
import { ZLinkActorRuntimeState, toFrameworkRoutingId } from './actor-runtime-state';
import { lookupNativeActorRef } from './actor-native-lookup';
import { ZLinkLocalNativeActorJoin } from './actor-local-native-join';
import { ZLinkPostCommitActorBinder } from './post-commit-actor-binder';
import type { ZLinkActorJoinRelocation } from './actor-join-relocation';

export interface ZLinkActorNativeJoinCoordinatorOptions extends Pick<
  import('./actor-local-native-join').ZLinkLocalNativeActorJoinOptions,
  'localSpotJoin' | 'localEntryJoin' | 'localSourceLeave' | 'reportSourceLeaveError'
> {
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly messageFlow?: () =>
    import('../diagnostics/message-flow').ZLinkMessageFlowTracer | undefined;
  readonly dispatchErrors?: ZLinkActorJoinCoordinator['dispatchErrors'];
  readonly node: ZLinkBackendMeshNode | ((meshName: string | undefined) => ZLinkBackendMeshNode);
  readonly completionTableProvider: (
    meshName: string | undefined
  ) => ZLinkMeshCompletionTable | undefined;
  readonly spotRouteResolver?: ZLinkSpotRouteResolver;
  readonly locationLifecycle?: ZLinkLocationLifecycle;
  readonly remoteActorBinder?: (
    actorRef: ActorRef,
    signal?: AbortSignal,
    force?: boolean
  ) => Promise<void>;
  readonly postCommitErrorReporter?: (error: unknown) => void;
  readonly onAcceptedJoinCompletionFailure?: (actor: ZLinkActor, error: unknown) => void;
  readonly sourceTransfer?: ZLinkActorSourceTransfer;
  readonly actorJoinRelocation?: ZLinkActorJoinRelocation;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly shutdownSignal?: AbortSignal;
  readonly actorTransferTimeoutMs?: number;
  readonly selectEntrySpot?: (
    meshName: string,
    actorType: string,
    signal?: AbortSignal
  ) => Promise<ZLinkMeshNodeDescriptor | undefined>;
  readonly entrySpotIdProvider?: (meshName: string | undefined) => string | undefined;
}

/** Selects local native join or remote two-phase transfer for each destination. */
export class ZLinkActorNativeJoinCoordinator implements ZLinkActorJoinCoordinator {
  private readonly localJoin: ZLinkLocalNativeActorJoin;
  readonly onAcceptedJoinCompletionFailure: ZLinkActorJoinCoordinator['onAcceptedJoinCompletionFailure'];

  messageFlow(): import('../diagnostics/message-flow').ZLinkMessageFlowTracer | undefined {
    return this.options.messageFlow?.();
  }

  dispatchErrors(): ReturnType<NonNullable<ZLinkActorJoinCoordinator['dispatchErrors']>> {
    return this.options.dispatchErrors?.();
  }

  constructor(private readonly options: ZLinkActorNativeJoinCoordinatorOptions) {
    this.onAcceptedJoinCompletionFailure = options.onAcceptedJoinCompletionFailure;
    this.localJoin = new ZLinkLocalNativeActorJoin({
      locationLifecycle: options.locationLifecycle,
      invalidateSpotRouteIfMatches: (used) =>
        options.spotRouteResolver?.invalidateIfMatches?.(used),
      localSpotJoin: options.localSpotJoin,
      localEntryJoin: options.localEntryJoin,
      localSourceLeave: options.localSourceLeave,
      reportSourceLeaveError: options.reportSourceLeaveError,
      postCommitBinder:
        options.remoteActorBinder === undefined
          ? undefined
          : new ZLinkPostCommitActorBinder({
              bind: (actorRef, force) => options.remoteActorBinder!(actorRef, undefined, force),
              reportError: options.postCommitErrorReporter,
              signal: options.shutdownSignal
            }),
      completionTableProvider: options.completionTableProvider,
      actorJoinRelocation: options.actorJoinRelocation,
      messageSerializers: options.messageSerializers
    });
  }

  beginDeferredJoin(actor: ZLinkActor, state: ZLinkActorRuntimeState): void {
    this.options.sourceTransfer?.beginDeferredActorHandoff?.(actor, state);
  }

  async abortDeferredJoin(actor: ZLinkActor, state: ZLinkActorRuntimeState): Promise<void> {
    await this.options.sourceTransfer?.cancelDeferredActorHandoff?.(actor, state);
  }

  async joinSpot(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    spotId: RoutingId,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId?: import('../../contracts').ZLinkActorJoinOperationId,
    deadlineAtMs?: number,
    releaseClaim?: () => void
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    throwIfAborted(signal);
    const release = this.options.admission?.claimMembershipOperation('Actor JoinSpot');
    let retained = false;
    try {
      const meshName = state.meshName ?? actor.context.meshName;
      const node = this.node(meshName);
      const actorRef =
        state.nativeActorRef ??
        lookupNativeActorRef(node, actor.context.actorId) ??
        node.createActor(actor.context.actorId);
      state.setNativeActorRef(actorRef as never);
      let target: Awaited<ReturnType<ZLinkSpotRouteResolver['resolve']>> | undefined;
      target = await this.options.spotRouteResolver?.resolve(spotId, signal);
      installResolvedSpotRoute(node, target);
      const result = await this.localJoin.joinSpot(
        node,
        actor,
        state,
        actorRef,
        spotId,
        target,
        request,
        timeoutMs ?? this.options.actorTransferTimeoutMs,
        signal,
        completionOperationId,
        deadlineAtMs,
        releaseClaim
      );
      const wrapped = this.withDeferredJoinFinalizer(
        actor,
        state,
        target,
        result,
        completionOperationId
      );
      if (release !== undefined && wrapped.sourceCleanup !== undefined) {
        retained = true;
        const originalCleanup = wrapped.sourceCleanup;
        return {
          ...wrapped,
          sourceCleanup: async () => {
            try {
              await originalCleanup();
            } finally {
              release();
            }
          }
        };
      }
      return wrapped;
    } finally {
      if (!retained) release?.();
    }
  }

  async joinEntrySpot(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    nodeRid: RoutingId | undefined,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId?: import('../../contracts').ZLinkActorJoinOperationId,
    deadlineAtMs?: number,
    releaseClaim?: () => void,
    leave?: ZLinkActorLeave
  ): Promise<ZLinkActorJoinRuntimeResult<Message>> {
    throwIfAborted(signal);
    const release = this.options.admission?.claimMembershipOperation('Actor JoinEntrySpot');
    timeoutMs ??= this.options.actorTransferTimeoutMs;
    const deadline =
      deadlineAtMs === undefined && timeoutMs !== undefined
        ? createJoinDeadline(timeoutMs)
        : undefined;
    if (deadline !== undefined) {
      signal = signal === undefined ? deadline.signal : AbortSignal.any([signal, deadline.signal]);
      deadlineAtMs = deadline.atMs;
    }
    let retained = false;
    try {
      const meshName = state.meshName ?? actor.context.meshName;
      const node = this.node(meshName);
      const actorRef =
        state.nativeActorRef ??
        lookupNativeActorRef(node, actor.context.actorId) ??
        node.createActor(actor.context.actorId);
      state.setNativeActorRef(actorRef as never);
      if (leave !== undefined) {
        // Leave always returns to this node. The Store uses the registered Entry
        // id even when the native Entry routing id differs.
        return await this.localJoin.joinLocalEntry(
          node,
          actor,
          state,
          actorRef,
          request,
          signal,
          nodeRid ?? toFrameworkRoutingId(node.status().routingId),
          this.options.entrySpotIdProvider?.(meshName),
          meshName,
          leave
        );
      }
      let entrySpotId: string | undefined;
      if (
        nodeRid === undefined &&
        state.spotId !== undefined &&
        this.options.selectEntrySpot !== undefined
      ) {
        const selected =
          state.actorType === undefined
            ? undefined
            : await this.options.selectEntrySpot(meshName, state.actorType, signal);
        entrySpotId = selected?.entrySpotId;
        if (entrySpotId === undefined) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RouteNotConnected,
            'No compatible Entry Spot target is available.'
          );
        }
      } else {
        entrySpotId = this.options.entrySpotIdProvider?.(meshName);
      }
      const target =
        entrySpotId === undefined
          ? undefined
          : await this.options.spotRouteResolver?.resolve(entrySpotId, signal);
      const selectedNodeRid =
        target?.targetNodeRid ??
        nodeRid ??
        state.entryNodeRid ??
        toFrameworkRoutingId(node.status().routingId);
      const result = await this.localJoin.joinEntrySpot(
        node,
        actor,
        state,
        actorRef,
        selectedNodeRid,
        target,
        request,
        timeoutMs,
        signal,
        completionOperationId,
        deadlineAtMs,
        releaseClaim
      );
      const wrapped = this.withDeferredJoinFinalizer(
        actor,
        state,
        target,
        result,
        completionOperationId
      );
      if (release !== undefined && wrapped.sourceCleanup !== undefined) {
        retained = true;
        const originalCleanup = wrapped.sourceCleanup;
        return {
          ...wrapped,
          sourceCleanup: async () => {
            try {
              await originalCleanup();
            } finally {
              release();
            }
          }
        };
      }
      return wrapped;
    } finally {
      deadline?.close();
      if (!retained) release?.();
    }
  }

  private withDeferredJoinFinalizer(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    target: Awaited<ReturnType<ZLinkSpotRouteResolver['resolve']>> | undefined,
    result: ZLinkActorJoinRuntimeResult<Message>,
    operationId: import('../../contracts').ZLinkActorJoinOperationId | undefined
  ): ZLinkActorJoinRuntimeResult<Message> {
    if (
      result.sourceCleanup !== undefined ||
      operationId === undefined ||
      this.options.sourceTransfer === undefined
    )
      return result;
    return {
      ...result,
      finalizeDeferredJoin: async () => {
        if (result.accepted && result.actor !== undefined && target !== undefined) {
          await this.options.sourceTransfer!.completeDeferredActorHandoff?.(
            actor,
            target,
            result.actor
          );
        } else {
          await this.options.sourceTransfer!.cancelDeferredActorHandoff?.(actor, state);
        }
      }
    };
  }

  private node(meshName?: string): ZLinkBackendMeshNode {
    return typeof this.options.node === 'function'
      ? this.options.node(meshName)
      : this.options.node;
  }
}

function installResolvedSpotRoute(
  node: ZLinkBackendMeshNode,
  target: Awaited<ReturnType<ZLinkSpotRouteResolver['resolve']>> | undefined
): void {
  if (
    target?.targetSpotGeneration === undefined ||
    target.targetNodeGeneration === undefined ||
    target.authorityOwnerGeneration === undefined ||
    target.ownerLeaseGeneration === undefined ||
    target.authorityStoreVersion === undefined
  ) {
    return;
  }
  node.rememberSpotRoute?.({
    spot: {
      spotId: String(target.spotId),
      generation: target.targetSpotGeneration
    },
    targetNodeRid: String(target.targetNodeRid),
    targetNodeGeneration: target.targetNodeGeneration,
    authorityOwnerGeneration: target.authorityOwnerGeneration,
    ownerLeaseGeneration: target.ownerLeaseGeneration,
    storeVersion: target.authorityStoreVersion
  });
}
