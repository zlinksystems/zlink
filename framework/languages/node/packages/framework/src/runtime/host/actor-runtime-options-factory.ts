import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import type { RequestRuntime } from '../foundation/request-runtime';
import type { ActorRef, RoutingId, ZLinkActor, ZLinkMessage } from '../../contracts';
import {
  meshActorSessionNodeAdapter,
  type ZLinkBackendActorRef,
  type ZLinkBackendMeshNode,
  type ZLinkMeshCompletionTable
} from '../backend';
import { ZLinkConfigurationException, type ZLinkFrameworkRegistration } from '../configuration';
import type { DefaultZLinkActorManager } from '../actors';
import type { DefaultZLinkSpotManager } from '../spots';
import type { ZLinkSpotRouteResolver } from '../spots/spot-routing-internal';
import {
  DefaultZLinkActorClient,
  ZLinkActorNativeJoinCoordinator,
  type ZLinkActorTransferRegistry,
  type ZLinkActorNativeJoinCoordinatorOptions,
  type ZLinkActorManagerOptions
} from '../actors';
import type { ZLinkActorHandoffCoordinator } from '../actors';
import { type ZLinkActorRoutedJoinTransport } from '../actors';
import type { ZLinkLocationLifecycle, ZLinkStoreLocationResolvers } from '../locations';
import type {
  ZLinkNativeFallbackBoundSessionPort,
  ZLinkStreamActorLifecyclePort
} from '../streams/stream-binding-runtime-ports';
import { ZLinkNativeFallbackBoundSession } from '../streams/native-fallback-bound-session';
import { requireBoundSessionPushOwner } from '../streams/bound-session-service';
import type { ZLinkActorTransferRuntime } from './actor-transfer-runtime';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkRemoteActorPacketTarget, ZLinkRemoteBoundSessionTarget } from '../actors';
import type { ServiceSessionBinding } from '../foundation/service-stateful-registry';
import type { ZLinkActorJoinRelocation } from '../actors/actor-join-relocation';
import { routingIdsEqual } from '../routing-id';

const unresolvedSessionRoute = Symbol('unresolved Session route');

export interface ZLinkActorRuntimeOptionsFactoryOptions {
  readonly requests?: RequestRuntime;
  readonly transportDeliveryGate?: ConstructorParameters<
    typeof DefaultZLinkActorClient
  >[0]['transportDeliveryGate'];
  readonly discardActorActivation?: (actor: ZLinkActor, error: unknown) => void;
  readonly terminateActorActivation: NonNullable<
    ZLinkActorManagerOptions['terminateActorActivation']
  >;
  readonly currentEntrySpotTurn: NonNullable<ZLinkActorManagerOptions['currentEntrySpotTurn']>;
  readonly registration: ZLinkFrameworkRegistration;
  /** Message flow tracer, so a failed deferred Join records its cause on the flow. */
  readonly messageFlow?: () =>
    import('../diagnostics/message-flow').ZLinkMessageFlowTracer | undefined;
  readonly dispatchErrors?: ZLinkActorNativeJoinCoordinatorOptions['dispatchErrors'];
  readonly routeTransport: ZLinkActorRoutedJoinTransport;
  readonly streamBindingRuntime: ZLinkStreamActorLifecyclePort &
    ZLinkNativeFallbackBoundSessionPort;
  readonly spotManager: () => DefaultZLinkSpotManager | undefined;
  readonly actorManager: () => DefaultZLinkActorManager | undefined;
  readonly primaryMeshNode: () => ZLinkBackendMeshNode;
  readonly primaryMeshNodeOrUndefined: () => ZLinkBackendMeshNode | undefined;
  readonly primaryMeshCompletions: () => ZLinkMeshCompletionTable | undefined;
  readonly meshNode: (meshName: string) => ZLinkBackendMeshNode | undefined;
  readonly boundSessionRoute: (
    sessionNodeRid: RoutingId,
    previousRoute?: ZLinkRemoteBoundSessionTarget
  ) => ZLinkRemoteBoundSessionTarget | undefined;
  readonly meshCompletions: (meshName: string) => ZLinkMeshCompletionTable | undefined;
  readonly notifyEntrySpotActorCreated: (
    meshName: string,
    nodeRid: RoutingId,
    actor: ZLinkActor,
    createRequest: ZLinkMessage,
    signal?: AbortSignal
  ) => Promise<import('../../contracts').ZLinkActorCreateResponse | undefined>;
  readonly notifyEntrySpotActorJoined: (actor: ZLinkActor, signal?: AbortSignal) => Promise<void>;
  readonly notifyEntrySpotActorLeft: (actor: ZLinkActor, signal?: AbortSignal) => Promise<void>;
  readonly locationLifecycle: () => ZLinkLocationLifecycle | undefined;
  readonly primaryMeshName: () => string | undefined;
  readonly selectEntrySpot: NonNullable<ZLinkActorNativeJoinCoordinatorOptions['selectEntrySpot']>;
  readonly actorMeshName: (actorType: string) => string | undefined;
  readonly createLocationSpotRouteResolver: () => ZLinkSpotRouteResolver | undefined;
  readonly createActorLocationResolver: () => ZLinkStoreLocationResolvers | undefined;
  readonly forgetDestroyedActorRef: (actorId: string) => void;
  readonly rememberDestroyedActorRef: (actorId: string, actorRef: ActorRef) => void;
  /**
   * Drops a cached direct route when the local Actor incarnation changes.
   * Authority deletion and recreation are separate store mutations, so a
   * positive route cache must not bridge the two incarnations.
   */
  readonly invalidateActorRoute: (actorId: string) => void;
  readonly publishActorAuthority: NonNullable<ZLinkActorManagerOptions['publishActorAuthority']>;
  readonly reportPostCommitError: (error: unknown) => void;
  readonly reportBoundSessionSendError: (error: unknown) => void;
  readonly actorHandoff: ZLinkActorHandoffCoordinator;
  readonly actorTransferRuntime: ZLinkActorTransferRuntime;
  readonly actorJoinRelocation: ZLinkActorJoinRelocation;
  readonly actorTransferRegistry: ZLinkActorTransferRegistry;
  readonly shutdownSignal: () => AbortSignal | undefined;
  readonly metrics: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly traceBoundSessionSend?: (actorId: string, packetName: string) => void;
  readonly flowCreationEnabled?: () => boolean;
  readonly admission: ZLinkRuntimeAdmissionGate;
  readonly actorPacketTargetForState: (actorId: string) => ZLinkRemoteActorPacketTarget | undefined;
}

export class ZLinkActorRuntimeOptionsFactory {
  constructor(private readonly options: ZLinkActorRuntimeOptionsFactoryOptions) {}

  createActorManagerOptions(): Pick<
    ZLinkActorManagerOptions,
    | 'joinCoordinator'
    | 'actorMeshNameProvider'
    | 'actorLeaveSpot'
    | 'messageSerializers'
    | 'nativeActorNode'
    | 'nativeActorNodeProvider'
    | 'sessionBindingNode'
    | 'projectBoundSession'
    | 'nativeActorCompletionTableProvider'
    | 'actorCreatedNodeRidProvider'
    | 'actorRefResolver'
    | 'actorCreatedNotifier'
    | 'discardActorActivation'
    | 'actorDestroyedCleanup'
    | 'terminateActorActivation'
    | 'currentEntrySpotTurn'
    | 'publishActorAuthority'
    | 'locationLifecycle'
    | 'boundSessionFactory'
    | 'actorTransferRegistry'
    | 'shutdownSignal'
    | 'metrics'
    | 'admission'
  > {
    const actorTransferRegistry = this.options.actorTransferRegistry;
    const spotRouteResolver = this.options.createLocationSpotRouteResolver();
    const boundSessionProjections = new WeakMap<
      ServiceSessionBinding,
      {
        readonly route: ZLinkRemoteBoundSessionTarget;
        readonly projection: ZLinkRemoteBoundSessionTarget;
      }
    >();
    const sessionBindingNode = (meshName?: string) =>
      meshName === undefined
        ? this.options.primaryMeshNodeOrUndefined()
        : this.options.meshNode(meshName);
    const projectBoundSession = (
      actor: ZLinkBackendActorRef,
      meshName: string | undefined
    ): ZLinkRemoteBoundSessionTarget | null | undefined | typeof unresolvedSessionRoute => {
      const node = sessionBindingNode(meshName);
      // An absent port identifies a backend without the native Session registry.
      if (node?.actorSessionBinding === undefined) return undefined;
      const binding = node.actorSessionBinding(actor);
      if (binding === undefined) return null;
      const previous = boundSessionProjections.get(binding);
      const route = this.options.boundSessionRoute(binding.sessionOwnerNodeRid, previous?.route);
      if (route === undefined) {
        // A local Session has its own STREAM route and needs no Spot router.
        return routingIdsEqual(actor.nodeRid, binding.sessionOwnerNodeRid)
          ? null
          : unresolvedSessionRoute;
      }
      if (route === previous?.route) return previous.projection;
      const projection = Object.freeze({
        ...route,
        sessionNodeRid: binding.sessionOwnerNodeRid,
        sessionRid: binding.sessionRid,
        sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
        sessionOwnerId: binding.sessionOwnerId,
        sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
        bindingGeneration: binding.bindingGeneration
      });
      boundSessionProjections.set(binding, { route, projection });
      return projection;
    };
    return {
      terminateActorActivation: this.options.terminateActorActivation,
      currentEntrySpotTurn: this.options.currentEntrySpotTurn,
      actorMeshNameProvider: this.options.actorMeshName,
      actorLeaveSpot: (meshName, spotId, actor, signal) => {
        const spotManager = this.options.spotManager();
        if (spotManager === undefined) {
          throw new Error('Actor Spot lifecycle runtime is not started.');
        }
        return spotManager.leaveActorInMesh(meshName, spotId, actor, signal);
      },
      joinCoordinator: new ZLinkActorNativeJoinCoordinator({
        admission: this.options.admission,
        messageFlow: () => this.options.messageFlow?.(),
        dispatchErrors: this.options.dispatchErrors,
        node: (meshName?: string) => {
          const trimmed = meshName?.trim();
          if (trimmed !== undefined && trimmed.length > 0) {
            const node = this.options.meshNode(trimmed);
            if (node === undefined) {
              throw new ZLinkConfigurationException(
                `MeshNode '${trimmed}' is not registered on this host.`
              );
            }
            return node;
          }
          return this.options.primaryMeshNode();
        },
        completionTableProvider: (meshName?: string) => {
          const trimmed = meshName?.trim();
          return trimmed !== undefined && trimmed.length > 0
            ? this.options.meshCompletions(trimmed)
            : this.options.primaryMeshCompletions();
        },
        spotRouteResolver,
        selectEntrySpot: spotRouteResolver === undefined ? undefined : this.options.selectEntrySpot,
        locationLifecycle: this.options.locationLifecycle(),
        localSpotJoin: (spotId, actor, request, commit, signal, leaveSource, contentType) => {
          const manager = this.options.spotManager();
          if (manager === undefined)
            throw new Error('Actor Spot membership runtime is not started.');
          return manager.admitActorJoin(
            spotId,
            actor,
            request,
            commit,
            signal,
            leaveSource,
            contentType
          );
        },
        localEntryJoin: this.options.notifyEntrySpotActorJoined,
        reportSourceLeaveError: this.options.reportPostCommitError,
        localSourceLeave: async (actor, spotId, signal, joined) => {
          if (spotId === undefined) return this.options.notifyEntrySpotActorLeft(actor, signal);
          const manager = this.options.spotManager();
          if (manager === undefined)
            throw new Error('Actor Spot membership runtime is not started.');
          return manager.notifyActorLeftAfterTransfer(spotId, actor, signal, joined);
        },
        postCommitErrorReporter: this.options.reportPostCommitError,
        onAcceptedJoinCompletionFailure: (actor, error) => {
          const manager = this.options.spotManager();
          if (manager === undefined)
            throw new Error('Actor Spot membership runtime is not started.');
          manager.onAcceptedJoinCompletionFailure(actor, error);
        },
        sourceTransfer: this.options.actorTransferRuntime,
        actorJoinRelocation: this.options.actorJoinRelocation,
        entrySpotIdProvider: (meshName) => {
          const resolvedMeshName = meshName ?? this.options.primaryMeshName();
          return resolvedMeshName === undefined
            ? undefined
            : this.options.spotManager()?.entrySpotIdForMesh(resolvedMeshName);
        },
        remoteActorBinder: (actorRef, signal) =>
          this.options.streamBindingRuntime.commitActorRoute(actorRef, signal),
        messageSerializers: this.options.registration.messageSerializers,
        actorTransferTimeoutMs: this.options.registration.actorTransferTimeoutMs,
        shutdownSignal: this.options.shutdownSignal()
      }),
      messageSerializers: this.options.registration.messageSerializers,
      actorTransferRegistry,
      shutdownSignal: this.options.shutdownSignal(),
      metrics: this.options.metrics,
      admission: this.options.admission,
      nativeActorNodeProvider: (meshName?: string) => {
        const trimmed = meshName?.trim();
        return trimmed !== undefined && trimmed.length > 0
          ? this.options.meshNode(trimmed)
          : this.options.primaryMeshNodeOrUndefined();
      },
      sessionBindingNode,
      projectBoundSession: (actor, meshName) => {
        const projection = projectBoundSession(actor, meshName);
        return projection === unresolvedSessionRoute ? null : projection;
      },
      nativeActorCompletionTableProvider: (meshName?: string) => {
        const trimmed = meshName?.trim();
        return trimmed !== undefined && trimmed.length > 0
          ? this.options.meshCompletions(trimmed)
          : this.options.primaryMeshCompletions();
      },
      locationLifecycle: this.options.locationLifecycle(),
      boundSessionFactory: (actorId, owner) =>
        new ZLinkNativeFallbackBoundSession({
          runtime: this.options.streamBindingRuntime,
          routedTransport: this.options.routeTransport,
          targetProvider: () => {
            const state = this.options.actorManager()?.getState(actorId);
            requireBoundSessionPushOwner(actorId, state, owner);
            const actorRef = state?.nativeActorRef;
            const meshName =
              state?.meshName ??
              (state?.actorType === undefined
                ? undefined
                : this.options.actorMeshName(state.actorType));
            const objectGeneration =
              actorRef?.generation ??
              (actorRef as unknown as { readonly objectGeneration?: bigint } | undefined)
                ?.objectGeneration;
            const projection =
              actorRef === undefined ? undefined : projectBoundSession(actorRef, state?.meshName);
            if (projection === unresolvedSessionRoute) {
              throw createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.RouteNotConnected,
                `Actor '${actorId}' has no route to its bound Session owner.`,
                true
              );
            }
            const binding =
              projection === undefined ? state?.boundSession : (projection ?? undefined);
            return {
              remoteTarget: state?.remoteBoundSessionTargetFor(binding),
              actorRef:
                actorRef === undefined || objectGeneration === undefined
                  ? undefined
                  : ({
                      actorId: actorRef.actorId,
                      objectGeneration,
                      meshName: meshName ?? this.options.primaryMeshName() ?? '',
                      nodeRid: actorRef.nodeRid,
                      ownershipGeneration: state?.locationGeneration,
                      ownerLeaseGeneration:
                        this.options.locationLifecycle()?.currentOwnerToken?.leaseGeneration,
                      bindingGeneration: binding?.bindingGeneration ?? 0n
                    } as ActorRef)
            };
          },
          nativeActorNodeProvider: () => {
            const state = this.options.actorManager()?.getState(actorId);
            const meshName =
              state?.meshName ??
              (state?.actorType === undefined
                ? undefined
                : this.options.actorMeshName(state.actorType));
            const node =
              meshName === undefined
                ? this.options.primaryMeshNodeOrUndefined()
                : this.options.meshNode(meshName);
            const completions =
              meshName === undefined
                ? this.options.primaryMeshCompletions()
                : this.options.meshCompletions(meshName);
            return node === undefined ? undefined : meshActorSessionNodeAdapter(node, completions);
          },
          localActorProvider: () =>
            this.options.actorManager()?.getState(actorId)?.actor !== undefined,
          remoteActorPacketTargetProvider: () => this.options.actorPacketTargetForState(actorId),
          requestTimeoutMs: this.options.registration.requestTimeoutMs,
          actorId,
          onSend: this.options.traceBoundSessionSend,
          reportError: this.options.reportBoundSessionSendError,
          flowCreationEnabled: this.options.flowCreationEnabled
        }),
      actorCreatedNodeRidProvider: (meshName?: string) => {
        const trimmed = meshName?.trim();
        const node =
          trimmed !== undefined && trimmed.length > 0
            ? this.options.meshNode(trimmed)
            : this.options.primaryMeshNodeOrUndefined();
        return node === undefined ? undefined : String(node.status().routingId);
      },
      actorRefResolver: {
        resolveActorRef: async (actorId, signal) =>
          await this.options.createActorLocationResolver()?.resolveActorRef(actorId, signal)
      },
      actorCreatedNotifier: (nodeRid, actor, createRequest, signal) => {
        this.options.forgetDestroyedActorRef(actor.context.actorId);
        return this.options.notifyEntrySpotActorCreated(
          actor.context.meshName,
          nodeRid,
          actor,
          createRequest,
          signal
        );
      },
      discardActorActivation: this.options.discardActorActivation,
      actorDestroyedCleanup: async (actorId) => {
        this.options.invalidateActorRoute(actorId);
        const actorRef = this.options.actorManager()?.getState(actorId)?.nativeActorRef as
          ActorRef | undefined;
        if (actorRef !== undefined) {
          this.options.rememberDestroyedActorRef(actorId, actorRef);
        }
        await this.options.streamBindingRuntime.unbindActor(actorId);
      },
      publishActorAuthority: this.options.publishActorAuthority
    };
  }

  createActorClientOptions(): ConstructorParameters<typeof DefaultZLinkActorClient>[0] {
    const locationResolver = this.options.createActorLocationResolver();
    return {
      admission: this.options.admission,
      requests: this.options.requests,
      nodeProvider: this.options.meshNode,
      completionTableProvider: this.options.meshCompletions,
      locationResolver: () => locationResolver,
      transportDeliveryGate: this.options.transportDeliveryGate,
      messageSerializers: this.options.registration.messageSerializers,
      defaultRequestTimeoutMs: this.options.registration.requestTimeoutMs,
      staleActorRefReporter: (_meshName, actorId) =>
        this.options.actorHandoff.recordStaleFailure(actorId),
      staleActorRefPredicate: (meshName, actor) =>
        this.actorBelongsToMesh(meshName, actor.actorId) &&
        this.options.actorHandoff.isKnownStale(actor),
      handoffCapture: (
        meshName,
        actorId,
        parts,
        returnResponse,
        actor,
        deadlineUnixMs,
        onAdmitted,
        requestOperation
      ) =>
        this.actorBelongsToMesh(meshName, actorId) &&
        !this.options.actorHandoff.isProvisional(actorId)
          ? this.options.actorHandoff.capture(
              'local',
              actorId,
              parts,
              returnResponse,
              undefined,
              actor,
              deadlineUnixMs,
              undefined,
              undefined,
              onAdmitted,
              requestOperation
            )
          : undefined,
      sendErrorReporter: this.options.reportPostCommitError
    };
  }

  private actorBelongsToMesh(meshName: string, actorId: string): boolean {
    const actorType = this.options.actorManager()?.getState(actorId)?.actorType;
    if (actorType !== undefined) {
      return this.options.actorMeshName(actorType) === meshName;
    }
    const actorMeshes = [...this.options.registration.spotNodes.entries()]
      .filter(([, node]) =>
        node.actorFactories instanceof Map
          ? node.actorFactories.size > 0
          : Object.keys(node.actorFactories ?? {}).length > 0
      )
      .map(([name]) => name);
    return actorMeshes.length === 1 && actorMeshes[0] === meshName;
  }
}
