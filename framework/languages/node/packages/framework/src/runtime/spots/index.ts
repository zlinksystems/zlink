import { ZLinkUserSpotExecutionMode } from '../../contracts';
import { type ExplicitCloseDeadlineSpec, type SpotClosingDeadline } from './spot-closing';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { scheduleDeadline } from '../execution/deadline-timer';
import { actorRelayFailure } from '../actors/actor-client';
import { currentZLinkActorExecution } from '../actors/actor-execution-context';
import { inspectRuntime } from '../internal-observation';
import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../contracts/Configuration/Registration';
import { encodeActorReply } from '../actors/actor-reply';
import { boundSessionErrorPayload } from '../streams/bound-session-response-target';
import { RELOCATED_REQUEST_OWNED_BY_REQUESTER } from '../actors/actor-handoff';
import { routingIdsEqual } from '../routing-id';
import type { ZLinkActorPacketDelivery } from './spot-actor-packet-dispatch';
import type {
  ZLinkActorDispatchOwner,
  ZLinkActorIngressMembership
} from './spot-actor-ingress-admission';
import type { ApplicationJobOrigin } from '../application-jobs/contracts';
import { toFrameworkActorRef } from '../actors';
import { dispatchReasonFromError } from '../diagnostics/dispatch-error-details';
import type {
  ActorRef,
  RoutingId,
  Type,
  ZLinkMessageSerializer,
  ZLinkInstanceSpot,
  ZLinkActor,
  ZLinkChannelClient,
  ZLinkFanoutClient,
  ZLinkSpot,
  ZLinkSpotActorJoinResult,
  ZLinkSpotInfo,
  ZLinkSpotPublisherClient
} from '../../contracts';
import { hasRuntimeMessageDecoder } from '../../contracts/Common/ZLinkMessage';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type {
  ZLinkSpotActorRequestHandlerRegistration,
  ZLinkSpotActorSendHandlerRegistration,
  ZLinkSpotPacketHandlerRegistration,
  ZLinkSpotSubscriptionHandlerRegistration,
  ZLinkSpotTimerHandlerRegistration
} from '../../contracts/Configuration/RegistrationTypes';
export { createSpotHandle, resolveSpotHandle } from './spot-handle';
export { requestToSpotHandle, sendToSpotHandle } from './spot-outbound';
export { ZLinkSpotRoutedBoundSessionDispatch } from './spot-routed-bound-session-dispatch';
export { ZLinkSpotActorAdmissionCoordinator } from './spot-actor-admission-coordinator';
import type { ZLinkSpotRouteResolver, ZLinkSpotRouteTarget } from './spot-routing-internal';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkMessageFollowOrigin } from '../foundation/service-runtime-contracts';
import { awaitWithAbort, throwIfAborted } from '../abort';
import {
  ZLinkMessage,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCloseReason,
  ZLinkSpotKind
} from '../../contracts';
import {
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import {
  createInboundFlow,
  flowIfEnabled,
  runWithFlow,
  type ZLinkRuntimeEventPublisher
} from '../diagnostics';

import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import { SubmitResult } from '../backend/runtime-values';
import {
  ActorLifecycleKind,
  OperationKind,
  ReceiveKind,
  type ReadyRecord,
  type ReceiveRecord
} from '../foundation/service-runtime-contracts';
import { ZLinkConfigurationException } from '../configuration';
import {
  releaseApplicationJobPermitBeforeHandler,
  writeApplicationJobErrorReply
} from '../application-jobs/application-job-queue-scope';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkWireReply
} from '../framework-errors-internal';
import type { ZLinkBackendSpot, ZLinkBackendSpotNode } from '../backend/contracts';

import { ZLinkDispatchErrorReporter } from '../channels';
import { ZLinkWorkerRuntime } from '../workers';
import {
  type ZLinkActorHandoffPrefixAdmission,
  type ZLinkActorHandoffPrefixRecord,
  type ZLinkDeferredJoinCompletion,
  type ZLinkRemoteBoundSessionTarget
} from '../actors';
import type { ZLinkLocationLifecycle } from '../locations';
import {
  encodeFrameworkPayloadMessage,
  frameworkPayloadContentType,
  wrapFrameworkPayloadMessage
} from '../messaging/payload-codec';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  encodeChannelErrorReplyParts,
  encodeChannelReplyParts
} from '../channels/channel-envelope';
import { ZLinkStreamMessageKind } from '../streams/protocol';
import {
  REMOTE_ACTOR_JOIN_PACKET,
  REMOTE_ACTOR_JOIN_ABORT,
  REMOTE_ACTOR_JOIN_ADMISSION,
  type ZLinkRemoteActorJoinWirePayload
} from '../actors/actor-remote-wire';
import type { ZLinkActorHandoffPacket } from '../actors/actor-handoff';
import { decodeRemoteActorRef } from './spot-remote-codec';
import { encodeRoutingIdStorageHex } from '../routing-id';
import type { CanonicalActorJoinRecovery } from '../foundation/actor-join-recovery-codec';
import {
  JSON_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
} from '../foundation/service-wire-constants';

export { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
export { ZLinkSpotSerialExecutor } from './spot-serial-executor';
export { ZLinkManagedTimer, ZLinkSpotTimerRegistry } from './spot-timer';
export {
  DefaultZLinkSpotOutbound,
  type ZLinkSpotAddressCallOptions,
  type ZLinkSpotAddressTransport,
  type ZLinkSpotRoutedRequestOptions,
  type ZLinkSpotRoutedSendOptions,
  type ZLinkSpotRoutedTransport
} from './spot-outbound';
import { type ZLinkSpotRoutedTransport } from './spot-outbound';
export {
  DefaultZLinkSpotHandlerRegistry,
  type ZLinkSpotHandlerRegistration
} from './spot-handler-registry';
export { ZLinkRuntimeSpotPublisherTransport } from './spot-publisher-transport';
import {
  ZLinkSpotActivationRegistry,
  type ZLinkSpotCreationAttempt
} from './spot-activation-registry';
import type { ZLinkSpotActivation } from './spot-activation-state';
import type { ZLinkSpotPreparationCompletion } from './spot-serial-executor';
import { ZLinkSpotActivationLifecycle, type ZLinkNativeSpotAuthority } from './spot-activation';
import { reportActorJoinCallbackFailure, ZLinkSpotActorMembership } from './spot-actor-membership';
import { reportSpotPacketFailure } from './spot-packet-terminal';

import {
  ZLinkFormalRemoteActorAdmissionRegistry,
  type ZLinkFormalRemoteActorAdmissionResult
} from './formal-remote-actor-admission-registry';
import type {
  ZLinkSpotActorHandoffRuntime,
  ZLinkSpotActorTransferRuntime,
  ZLinkSpotBoundSessionRuntime
} from './spot-runtime-ports';
import type { ZLinkRuntimeAdmissionGate, ZLinkMeshDispatchAdmission } from '../admission';
import type { ZLinkActivationAdmission } from '../activation-admission';
import type { ZLinkDetachedTaskRunner } from './spot-actor-join-dispatch';
import { creationPreparationError } from '../creation-preparation-error';
import type { ZLinkLocalSpotCreateResult } from './spot-manager-internal-contracts';
export type { ZLinkLocalSpotCreateResult } from './spot-manager-internal-contracts';
export type { ZLinkDetachedTaskRunner } from './spot-actor-join-dispatch';
import { ZLinkSpotLocationClaim } from './spot-location-claim';
import type { ZLinkUserSpotClosingAuthority } from '../locations/spot-location-claims';
import { heldRequestDeadline } from './held-request-deadline';
import { ZLinkRoutedSpotPacketDispatch } from './spot-routed-spot-packet-dispatch';
export { ZLinkEntrySpotActivation } from './spot-entry-activation';
export {
  createFrameworkEntrySpotId,
  registrationAcceptsNewActor,
  ZLinkSpotNodeRuntimeManager,
  type ZLinkSpotNodeRuntimeManagerOptions
} from './spot-node-runtime-manager';
export { ZLinkPublicSpotManager, type ZLinkPublicSpotManagerOptions } from './spot-manager-public';

export interface ZLinkUserSpotCreationHandle {
  materialize<TSpot extends ZLinkSpot, TRequest>(
    spotType: Type<TSpot>,
    request: TRequest,
    authority: ZLinkNativeSpotAuthority,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  discard(signal?: AbortSignal): Promise<void>;
}

export interface ZLinkSpotManagerOptions {
  readonly getHostShutdownDeadline?: () => SpotClosingDeadline | undefined;
  readonly defaultRequestTimeoutMs?: number;
  readonly spotFactories: readonly Type<ZLinkSpot>[];
  readonly instanceSpotFactories?: ReadonlyMap<
    string,
    ReadonlyMap<string, Type<ZLinkInstanceSpot>>
  >;
  readonly instanceSpotIdleTimeoutMs?: ReadonlyMap<string, number>;
  readonly spotTimerHandlers?: readonly ZLinkSpotTimerHandlerRegistration[];
  readonly spotPacketHandlers?: readonly ZLinkSpotPacketHandlerRegistration[];
  readonly spotSubscriptionHandlers?: readonly ZLinkSpotSubscriptionHandlerRegistration[];
  readonly spotActorSendHandlers?: readonly ZLinkSpotActorSendHandlerRegistration[];
  readonly spotActorRequestHandlers?: readonly ZLinkSpotActorRequestHandlerRegistration[];
  readonly nodeRid?: RoutingId;
  readonly nodeRidProvider?: (meshName: string) => RoutingId | undefined;
  readonly nodeGenerationProvider?: (meshName: string) => bigint | undefined;
  readonly entryNodeRid?: RoutingId;
  readonly entryNodeRidProvider?: () => RoutingId | undefined;
  readonly entrySpotIdProvider?: (meshName: string) => string | undefined;
  readonly entrySpotCallbacks?: {
    onLeaveActor(
      actor: ZLinkActor,
      signal?: AbortSignal,
      actorRef?: ActorRef,
      membershipEpoch?: bigint
    ): Promise<void>;
  };
  readonly dispatchEntryActorDelivery?: (
    delivery: ZLinkActorPacketDelivery,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation
  ) => Promise<unknown>;
  /**
   * Commits a stateful MeshNode Actor return to the Entry Spot after the
   * stateful reply has committed Core membership.
   */
  readonly dispatchEntryActorJoin?: (
    meshName: string,
    actor: ZLinkActor,
    handoffBacklog?: readonly ZLinkActorHandoffPacket[],
    onCallbackFailure?: (error: unknown) => void
  ) => Promise<void>;
  readonly admitEntryActorPacketPrefix?: (
    meshName: string,
    actorId: string,
    records: readonly ZLinkActorHandoffPrefixRecord[]
  ) => ZLinkActorHandoffPrefixAdmission;
  readonly executeEntryActor?: <T>(
    meshName: string,
    actorId: string,
    operation: () => Promise<T>,
    onFailure?: (error: unknown) => T
  ) => Promise<T>;
  readonly entryActorSerialExecutor?: (
    meshName: string
  ) => import('./spot-serial-executor').ZLinkSpotSerialExecutor | undefined;
  readonly actorCountProvider?: (spotId: RoutingId) => number;
  readonly releaseActorMembers?: (meshName: string, spotId: RoutingId) => Promise<void>;
  readonly userSpotExecutionMode?: (
    meshName: string,
    spotType: Type<ZLinkSpot>
  ) => import('../../contracts').ZLinkUserSpotExecutionMode;
  readonly userSpotRelocationCoordinationMode?: (
    meshName: string,
    spotType: Type<ZLinkSpot>
  ) => import('../../contracts').ZLinkSpotRelocationCoordinationMode;
  readonly actorDispatchOwnerResolver?: (actorId: string) => ZLinkActorDispatchOwner;
  readonly channelClient?: ZLinkChannelClient;
  readonly fanoutClient?: ZLinkFanoutClient;
  readonly spotPublisherClient?: ZLinkSpotPublisherClient;
  readonly spotRouteResolver?: ZLinkSpotRouteResolver;
  readonly routedTransport?: ZLinkSpotRoutedTransport;
  readonly addressTransport?: import('./spot-outbound').ZLinkSpotAddressTransport;
  readonly spotRouterChannelIdForMesh?: (meshName: string) => string;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly closeErrorSink?: import('../diagnostics/dispatch-error-port').ZLinkDispatchErrorSink;
  readonly runtimeEventPublisher?: ZLinkRuntimeEventPublisher;
  readonly workerRuntime?: ZLinkWorkerRuntime;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly locationLifecycle?: ZLinkLocationLifecycle;
  readonly releaseInstanceAuthority?: (
    meshName: string,
    spotId: RoutingId,
    objectGeneration: bigint,
    hostShutdown?: boolean
  ) => Promise<void>;
  readonly beginInstanceIdleClosingAuthority?: (
    meshName: string,
    spotId: RoutingId,
    onCommitted: () => void
  ) => Promise<
    import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority | undefined
  >;
  readonly beginInstanceClosingAuthority?: (
    meshName: string,
    spotId: RoutingId,
    onCommitted: () => void,
    objectGeneration: bigint
  ) => Promise<
    import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority | undefined
  >;
  /** Moves a local User Spot incarnation's authority to Closing for a context Close. */
  readonly beginUserClosingAuthority?: (
    meshName: string,
    spotId: RoutingId,
    objectGeneration: bigint,
    onCommitted: () => void
  ) => Promise<
    import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority | undefined
  >;
  readonly instanceSpotApplicationTargetProvider?: (
    meshName: string,
    spotId: RoutingId
  ) => { readonly stableType: string; readonly objectGeneration: bigint } | undefined;
  // Backs each user Spot with a core-native Spot object (registered for join
  // routing by rid) so actor-join admission uses the same recv/reply round-trip
  // as the Entry Spot and .NET, for local and remote callers alike.
  readonly createNativeSpot?: (
    meshName: string,
    spotId: RoutingId,
    authority?: ZLinkNativeSpotAuthority
  ) => ZLinkBackendSpot | undefined;
  readonly createTopicMessage?: () => import('../backend').ZLinkBackendTopicMessage;
  readonly nativeSpotNodeProvider?: (meshName: string) => ZLinkBackendSpotNode | undefined;
  readonly actorResolver?: (actorId: string) => ZLinkActor | undefined;
  readonly canonicalActorJoinResolver?: (fence: {
    readonly actorId: string;
    readonly actorNodeRid: string;
    readonly actorGeneration: bigint;
    readonly actorNodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly ownerLeaseGeneration: bigint;
  }) => Promise<{ readonly actorType: string }>;
  readonly actorLifecycleResolver?: (actorId: string) => ZLinkActor | undefined;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
  readonly actorTransferRuntime?: ZLinkSpotActorTransferRuntime;
  readonly boundSessionRuntime?: ZLinkSpotBoundSessionRuntime;
  readonly actorHandoffRuntime?: ZLinkSpotActorHandoffRuntime;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly statefulExecution?: {
    readonly admissionOpen: () => boolean;
    readonly hostState: () => ZLinkFrameworkRuntimeState;
  };
  readonly activationAdmission?: ZLinkActivationAdmission;
}

interface ZLinkTargetSpotCloseOperation {
  readonly activation: ZLinkSpotActivation;
  readonly reason: ZLinkSpotCloseReason;
  readonly beginAuthority: (
    onCommitted: () => void
  ) => Promise<
    import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority | undefined
  >;
  authority?:
    | import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority
    | ZLinkUserSpotClosingAuthority;
  authorityDecision?: Promise<void>;
  ready?: Promise<boolean>;
  canExecuteApplication?(
    record: import('../execution/serial-execution-queue').ZLinkSerialWorkRecord<unknown>
  ): boolean;
}

export class DefaultZLinkSpotManager {
  private relocationDiscards?: Map<ZLinkSpotActivation, string[]>;

  beginRelocationDiscardTracking(): () => void {
    this.relocationDiscards = new Map();
    return () => {
      this.relocationDiscards = undefined;
    };
  }

  discardedAggregateMembers(meshName: string): Set<string> | undefined {
    if (this.relocationDiscards === undefined || this.relocationDiscards.size === 0)
      return undefined;
    const members = new Set<string>();
    for (const [activation, ids] of this.relocationDiscards) {
      if (
        activation.meshName !== meshName ||
        activation.domain.kind !== 'user' ||
        activation.executionMode !== ZLinkUserSpotExecutionMode.SpotWide
      )
        continue;
      for (const id of ids) members.add(id);
    }
    return members;
  }

  hasRelocationDiscard(meshName?: string): boolean {
    if (this.relocationDiscards === undefined) return false;
    if (meshName === undefined) return this.relocationDiscards.size > 0;
    for (const activation of this.relocationDiscards.keys()) {
      if (activation.meshName === meshName) return true;
    }
    return false;
  }

  wasDiscardedDuringRelocation(activation: ZLinkSpotActivation): boolean {
    return this.relocationDiscards?.has(activation) === true;
  }

  readonly actorIngressMembership: ZLinkActorIngressMembership;
  [inspectRuntime]() {
    return Object.freeze({
      activeActivationCount: this.activations.activeActivations().length,
      hasCloseableActivation: (meshName: string, spotId: RoutingId) =>
        this.activations.activationForClose(meshName, spotId) !== undefined
    });
  }

  private readonly factories: ReadonlySet<Type<ZLinkSpot>>;
  readonly activations: ZLinkSpotActivationRegistry;
  readonly workerRuntime: ZLinkWorkerRuntime;
  private readonly locationClaim: ZLinkSpotLocationClaim;
  private readonly routedSpotPackets: ZLinkRoutedSpotPacketDispatch;
  private readonly actorMembership: ZLinkSpotActorMembership;
  private readonly activationLifecycle: ZLinkSpotActivationLifecycle;

  readonly formalRemoteActorAdmissions: ZLinkFormalRemoteActorAdmissionRegistry;
  private readonly pendingInstanceMaterializations = new Map<
    string,
    Promise<ZLinkSpotActivation>
  >();
  //  Parallel index keyed by `${meshName}\0${spotId}` so per-activation
  //  callbacks (isInstanceMaterializing, sibling-generation lookups) resolve
  //  in O(1) instead of scanning every pending key.
  private readonly pendingInstanceMaterializationsByPrefix = new Map<
    string,
    Map<string, Promise<ZLinkSpotActivation>>
  >();
  readonly closeOperations = new Map<string, ZLinkTargetSpotCloseOperation>();
  private closeResultSettlingForTest?: () => Promise<void>;

  /** Test hook: runs after a Close result is decided and before it is returned. */
  setCloseResultSettlingForTest(hook: (() => Promise<void>) | undefined): void {
    this.closeResultSettlingForTest = hook;
  }
  private readonly pendingInstanceTerminals = new Map<string, number>();
  private readonly discardDisposals = new Map<string, Set<Promise<void>>>();
  private readonly hostShutdownDeadlines = new Map<string, SpotClosingDeadline>();
  private readonly pendingInstanceTerminalGenerations = new Map<string, Map<string, number>>();
  private readonly deferredInstanceAuthorityReleases = new Map<string, Set<bigint>>();
  private idleSweepTimer?: ReturnType<typeof scheduleDeadline>;
  private idleSweepRunning = false;

  constructor(
    private readonly options: ZLinkSpotManagerOptions,
    timerClock?: import('./spot-timer').ZLinkTimerClock
  ) {
    if ((options.detachedTaskRunner as unknown) === undefined) {
      throw new ZLinkConfigurationException('Spot manager requires a detached task runner.');
    }
    this.activations = new ZLinkSpotActivationRegistry(options.metrics);
    this.formalRemoteActorAdmissions = new ZLinkFormalRemoteActorAdmissionRegistry(
      options.defaultRequestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS
    );
    this.factories = new Set(options.spotFactories);
    this.workerRuntime = options.workerRuntime ?? new ZLinkWorkerRuntime();
    this.locationClaim = new ZLinkSpotLocationClaim({
      lifecycle: options.locationLifecycle,
      nodeRid: options.nodeRid,
      nodeRidProvider: options.nodeRidProvider,
      nodeGenerationProvider: options.nodeGenerationProvider
    });
    this.routedSpotPackets = new ZLinkRoutedSpotPacketDispatch({
      admission: options.admission,
      resolveActivation: (spotId) => this.resolveApplicationActivation(spotId),
      claimApplicationWork:
        options.admission === undefined
          ? undefined
          : (meshName, queued) =>
              options.admission!.claim(
                meshName,
                'Spot route dispatch',
                ReceiveKind.SpotRequest,
                queued
              ),
      providerResolver: options.providerResolver,
      dispatchErrors: options.dispatchErrors
    });
    this.actorMembership = new ZLinkSpotActorMembership({
      resolveActivation: (spotId, meshName) =>
        meshName === undefined
          ? this.activations.resolveUnique(spotId)
          : this.activations.resolve(meshName, spotId),
      providerResolver: options.providerResolver,
      messageSerializers: options.messageSerializers,
      closeErrorSink: options.closeErrorSink,
      dispatchErrors: options.dispatchErrors,
      entrySpotCallbacks: options.entrySpotCallbacks,
      nodeRid: options.nodeRid,
      nodeRidProvider: options.nodeRidProvider,
      entryNodeRid: options.entryNodeRid,
      entryNodeRidProvider: options.entryNodeRidProvider,
      admission: options.admission
    });
    this.actorIngressMembership = {
      resolveOwner: options.actorDispatchOwnerResolver,
      dispatchToOwner: (spotId, delivery) => this.dispatchActorPacketToOwner(spotId, delivery)
    };
    this.activationLifecycle = new ZLinkSpotActivationLifecycle({
      timerClock,
      spotTimerHandlers: options.spotTimerHandlers,
      spotPacketHandlers: options.spotPacketHandlers,
      spotSubscriptionHandlers: options.spotSubscriptionHandlers,
      spotActorSendHandlers: options.spotActorSendHandlers,
      spotActorRequestHandlers: options.spotActorRequestHandlers,
      nodeRid: options.nodeRid,
      nodeRidProvider: options.nodeRidProvider,
      actorCountProvider: options.actorCountProvider,
      releaseActorMembers: options.releaseActorMembers,
      userSpotExecutionMode: options.userSpotExecutionMode,
      userSpotRelocationCoordinationMode: options.userSpotRelocationCoordinationMode,
      channelClient: options.channelClient,
      fanoutClient: options.fanoutClient,
      spotPublisherClient: options.spotPublisherClient,
      routedTransport: options.routedTransport,
      addressTransport: options.addressTransport,
      spotRouterChannelIdForMesh: options.spotRouterChannelIdForMesh,
      providerResolver: options.providerResolver,
      dispatchErrors: options.dispatchErrors,
      closeErrorSink: options.closeErrorSink,
      runtimeEventPublisher: options.runtimeEventPublisher,
      workerRuntime: this.workerRuntime,
      messageSerializers: options.messageSerializers,
      locationClaim: this.locationClaim,
      createNativeSpot: options.createNativeSpot,
      createTopicMessage: options.createTopicMessage,
      nativeSpotNodeProvider: options.nativeSpotNodeProvider,
      actorResolver: options.actorResolver,
      actorIngressMembership: this.actorIngressMembership,
      detachedTaskRunner: options.detachedTaskRunner,
      boundSessionRuntime: options.boundSessionRuntime,
      actorHandoffRuntime: options.actorHandoffRuntime,
      admission: options.admission,
      statefulExecutionAllowed: options.statefulExecution?.admissionOpen,
      defaultRequestTimeoutMs: options.defaultRequestTimeoutMs,
      getHostShutdownDeadline: (meshName) =>
        options.getHostShutdownDeadline?.() ?? this.hostShutdownDeadlines.get(meshName),
      leaveActor: (spotId, actor, signal, meshName) =>
        this.actorMembership.leaveActor(spotId, actor, signal, meshName),
      requestContextClose: (activation, objectGeneration, signal) =>
        this.closeFromContext(activation, objectGeneration, signal),
      stageActivation: (activation, attempt) => {
        if (attempt !== undefined) {
          return attempt.attachActivation(activation);
        }
        this.activations.registerPreparing(activation);
        return true;
      },
      discardActivation: (activation) => {
        this.activations.finishClose(activation.meshName, activation.spotId, activation);
      },
      registerActivation: async (activation, attempt) => {
        if (
          attempt?.isDiscarded === true ||
          this.options.admission?.checkExecutionTerm(activation.createdInTerm) === 'lost'
        ) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            `Spot '${String(activation.spotId)}' execution authority was discarded during creation.`
          );
        }
        if (this.options.admission?.isInMembershipOperation !== true) {
          this.options.admission?.requireRequest('Spot Ready confirmation', activation.meshName);
        }
        const lifecycle = this.options.locationLifecycle;
        const executionAllowed = {
          executionFailure: () => this.options.admission!.executionFailure(),
          executionDecision: (owner: object | undefined, wake?: () => void) => {
            const spotAllowed = this.options.admission?.executionDecision(activation.spot, wake);
            if (spotAllowed !== 'allowed') return spotAllowed;
            return owner === activation.spot
              ? ('allowed' as const)
              : owner === undefined
                ? ('lost' as const)
                : this.options.admission?.executionDecision(owner, wake);
          }
        };
        const actorOwner = (actorId: string) =>
          activation.resolveJoinedActor(actorId) ?? this.options.actorResolver?.(actorId);
        activation.serialExecutor.setActorExecutionPolicy(() => executionAllowed, actorOwner);
        activation.executionBarrier.setExecutionPolicy(
          () => executionAllowed,
          () => {
            const actorId = currentZLinkActorExecution()?.actorId;
            return actorId === undefined ? activation.spot : actorOwner(actorId);
          }
        );
        const steadyReady = () =>
          !activation.executionBarrier.isSealed && !activation.serialExecutor.isPreparing;
        let discarding = false;
        lifecycle?.trackExecution(
          activation.spot,
          steadyReady,
          (error) => {
            // A repeated call resumes a failed disposal.
            if (!discarding && !steadyReady()) return;
            if (!discarding && this.relocationDiscards !== undefined && !activation.isRelocated) {
              this.relocationDiscards.set(activation, [...activation.memberActorIds()]);
            }
            discarding = true;
            activation.executionBarrier.discard();
            activation.serialExecutor.discardPendingApplication(error);
            activation.discardLocalMembers((actor) => lifecycle.discardSteadyExecution(actor));
            this.activations.finishClose(activation.meshName, activation.spotId, activation);
            activation.serial.closeAdmission();
            const disposal = activation.serial.whenIdle().then(async () => {
              // An already submitted Join can commit while the discard closes admission.
              activation.discardLocalMembers((actor) => lifecycle.discardSteadyExecution(actor));
              await this.activationLifecycle.discard(activation);
            });
            this.trackDiscardDisposal(activation.meshName, disposal);
            this.options.detachedTaskRunner.runDetached('Discard Spot execution', () => disposal);
            return disposal;
          },
          encodeAuthorityKey('user_spot', String(activation.spotId)),
          activation.createdInTerm
        );
        lifecycle?.bindSpotExecution(activation.meshName, activation.spotId, activation.spot);
        const published = this.activations.register(activation);
        this.scheduleIdleSweep();
        if (published?.domain.kind === 'user') await published.serialExecutor.finishPreparation();
      },
      //  Spec 15 §4.2 relocation temporary queue: production ingress
      //  consults the same admission attempts registered on Accepted
      //  (`formalRemoteActorAdmissions.begin`, in dispatchMeshActorJoin)
      //  instead of dropping an arrival for an Actor that has not yet
      //  cut over locally.
      routeToActorJoinPrewarm: (actorId, objectGeneration, arrival) =>
        this.formalRemoteActorAdmissions.routeIngress(actorId, objectGeneration, arrival),
      releaseExecution: (activation) =>
        this.options.locationLifecycle?.forgetExecution(activation.spot),
      releaseLocation: (activation, meshName, spotId, reason) => {
        // The relocation target owns the authority of a relocated Spot.
        if (activation.isRelocated) return Promise.resolve();
        if (activation.domain.kind === 'user') {
          // Cancelled preparation may finish after a replacement has claimed the same id.
          if (!this.activations.canReleaseLocation(activation)) return Promise.resolve();
          return this.locationClaim.release(
            meshName,
            spotId,
            reason === ZLinkSpotCloseReason.HostShutdown
          );
        }
        const currentApplication = this.options.instanceSpotApplicationTargetProvider?.(
          meshName,
          spotId
        );
        if (
          currentApplication !== undefined &&
          currentApplication.objectGeneration !== activation.domain.objectGeneration
        ) {
          // A superseded local application must not release the authority row
          // that now belongs to the newer object generation.
          return Promise.resolve();
        }
        const key = `${meshName}\0${String(spotId)}`;
        const objectGeneration = activation.domain.objectGeneration;
        if (this.pendingInstanceTerminals.has(key)) {
          this.deferInstanceAuthorityRelease(key, objectGeneration);
          return Promise.resolve();
        }
        this.removeDeferredInstanceAuthorityRelease(key, objectGeneration);
        return this.releaseInstanceAuthority(
          meshName,
          spotId,
          objectGeneration,
          reason === ZLinkSpotCloseReason.HostShutdown
        );
      },
      metrics: options.metrics
    });
    this.scheduleIdleSweep();
  }

  entrySpotIdForMesh(meshName: string): string | undefined {
    return this.options.entrySpotIdProvider?.(meshName);
  }

  relocationActivations(meshName: string): readonly ZLinkSpotActivation[] {
    return this.activations
      .activeActivations()
      .filter(
        (activation) =>
          activation.meshName === meshName &&
          this.activations.resolve(meshName, activation.spotId) === activation
      );
  }

  activeSpotCount(meshName: string): number {
    return this.activations.activeCount(meshName);
  }

  resolveRelocationActivation(
    meshName: string,
    spotId: RoutingId
  ): ZLinkSpotActivation | undefined {
    return this.activations.resolveRelocated(meshName, spotId);
  }

  async prepareRelocationSpot(
    meshName: string,
    objectKind: 'user_spot' | 'instance_spot',
    stableType: string,
    implementation: Type<ZLinkSpot | ZLinkInstanceSpot>,
    spotId: RoutingId,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    restoredTimers: readonly import('./spot-timer').ZLinkTimerRelocationState[],
    signal?: AbortSignal
  ): Promise<ZLinkSpotActivation> {
    this.activations.stage(meshName, spotId);
    try {
      return await this.activationLifecycle.materializeRelocation(
        meshName,
        objectKind,
        stableType,
        implementation,
        spotId,
        objectGeneration,
        authorityOwnerGeneration,
        restoredTimers,
        signal
      );
    } catch (error) {
      this.activations.abandonStage(meshName, spotId);
      throw error;
    }
  }

  async publishRelocationSpot(
    activation: ZLinkSpotActivation,
    beforeAdmission?: () => Promise<void>,
    signal?: AbortSignal
  ): Promise<void> {
    // Spot timer §1: OnInitialize before Ready reattaches restored keys; the
    // relocation-ready completion and later callbacks use the ordinary rule.
    await activation.serial.postBarrierTurn(() =>
      activation.timers.runRelocationInitialization(async () => {
        let abortEndedWait = signal?.aborted === true;
        try {
          throwIfAborted(signal);
          await awaitWithAbort(
            Promise.resolve().then(() => {
              throwIfAborted(signal);
              return activation.spot.onInitialize?.(signal);
            }),
            signal,
            () => {
              abortEndedWait = true;
            }
          );
        } catch (error) {
          if (abortEndedWait) throw error;
          this.options.closeErrorSink?.reportRuntimeTaskException(
            `relocated Spot '${String(activation.spotId)}' OnInitialize`,
            error
          );
        }
      })
    );
    await beforeAdmission?.();
    this.activations.publish(activation.meshName, activation.spotId);
    this.options.locationLifecycle?.bindSpotExecution(
      activation.meshName,
      activation.spotId,
      activation.spot
    );
    await activation.serialExecutor.finishPreparation();
    await activation.timers.publishRelocation();
  }

  async abortRelocationSpot(activation: ZLinkSpotActivation): Promise<void> {
    if (activation.serialExecutor.isPreparing) {
      // Messages queued for the discarded staging never reach a handler.
      activation.actorDispatch?.closeSubscriptions();
      activation.serial.closeAdmission();
      activation.serial.visitPendingApplication((record) => {
        record.operation = () => undefined;
      });
    }
    await this.activationLifecycle.discardPreparation(activation);
    this.activations.detachRelocated(activation.meshName, activation.spotId);
    await activation.timers.dispose();
    await activation.nativeSpot?.dispose();
  }

  /**
   * Host relocation §10.2: a source Spot ends once its authority moved, its last member left and
   * the messages held for them were forwarded. The Spot's own relocation and each member departure
   * call this; the call that finds the condition met closes the Spot.
   */
  completeRelocationSource(meshName: string, spotId: RoutingId): void {
    const activation = this.activations.resolve(meshName, spotId);
    if (activation === undefined || !activation.isRelocated || activation.hasMembers) return;
    this.options.detachedTaskRunner.runDetached('Close relocated Spot source', async () => {
      await this.options.actorHandoffRuntime?.whenMessageFollowSettled?.(activation.departedActors);
      if (this.activations.resolve(meshName, spotId) === activation)
        await this.closeRelocationSource(activation);
    });
  }

  private closeRelocationSource(
    activation: ZLinkSpotActivation,
    deadline?: SpotClosingDeadline
  ): Promise<void> {
    this.activations.detachRelocated(activation.meshName, activation.spotId);
    const disposal = activation.serial.executeControlLifecycleOperation(async () => {
      await this.activationLifecycle.cleanupClosedActivation(
        activation,
        ZLinkSpotCloseReason.RelocationOut,
        deadline
      );
    });
    this.trackDiscardDisposal(activation.meshName, disposal);
    return disposal;
  }

  async materializeInstance(
    meshName: string,
    instanceType: string,
    spotId: RoutingId,
    objectGeneration: bigint,
    signal?: AbortSignal,
    completion: ZLinkSpotPreparationCompletion = 'publication'
  ): Promise<void> {
    const readyTarget = this.options.instanceSpotApplicationTargetProvider?.(meshName, spotId);
    const existing = this.pendingInstanceMaterializations.get(
      instanceMaterializationKey(meshName, spotId, objectGeneration)
    );
    if (existing !== undefined) {
      await awaitWithAbort(existing, signal);
      return;
    }
    const release = await this.options.activationAdmission?.acquire(meshName, signal);
    try {
      await this.materializeInstanceCore(
        meshName,
        instanceType,
        spotId,
        objectGeneration,
        readyTarget?.objectGeneration === objectGeneration,
        signal,
        completion
      );
    } finally {
      release?.();
    }
  }

  private async materializeInstanceCore(
    meshName: string,
    instanceType: string,
    spotId: RoutingId,
    objectGeneration: bigint,
    requiresReadyTarget: boolean,
    signal: AbortSignal | undefined,
    completion: ZLinkSpotPreparationCompletion
  ): Promise<void> {
    const factory = this.requireInstanceFactory(meshName, instanceType);
    const key = `${meshName}\0${String(spotId)}`;
    const materializationKey = instanceMaterializationKey(meshName, spotId, objectGeneration);
    const materializationPrefix = instanceMaterializationPrefix(meshName, spotId);
    for (;;) {
      if (
        requiresReadyTarget &&
        this.options.instanceSpotApplicationTargetProvider?.(meshName, spotId)?.objectGeneration !==
          objectGeneration
      ) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
          `Instance Spot '${String(spotId)}' no longer has its Ready application target.`
        );
      }
      // A close seals admission before cleanup removes the activation. An
      // explicit Instance intent arriving at that boundary must wait for the
      // old resources to be released before materializing the replacement.
      // This is lifecycle convergence; it does not resubmit application work.
      const closeOperation = this.closeOperations.get(key);
      const pendingClose = closeOperation?.ready;
      if (pendingClose !== undefined) {
        await awaitWithAbort(pendingClose, signal);
        continue;
      }
      const closing = this.activations.closingOperation(meshName, spotId);
      if (closing !== undefined) {
        await awaitWithAbort(closing.ready, signal);
        continue;
      }

      const current = this.activations.activationForClose(meshName, spotId);
      if (current !== undefined) {
        if (current.spotType !== factory) {
          throw new ZLinkConfigurationException(
            `Instance Spot '${String(spotId)}' is assigned to another type.`
          );
        }
        if (current.objectGeneration === objectGeneration) return;
        if (current.objectGeneration === undefined || current.objectGeneration > objectGeneration) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
            `Instance Spot '${String(spotId)}' has a newer application generation.`
          );
        }
        // A newer authority route may become visible while the previous
        // application factory is still completing. Dispose that older
        // activation before publishing the requested generation. The
        // generation-aware release callback prevents this cleanup from
        // releasing the newer authority row.
        await this.discardInstance(meshName, spotId);
        continue;
      }

      const lifecycleActivation = this.activations
        .activeActivations()
        .find(
          (activation) =>
            activation.meshName === meshName && String(activation.spotId) === String(spotId)
        );
      if (lifecycleActivation?.isIdleEvicting === true) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
          `Instance Spot '${String(spotId)}' is entering idle eviction.`
        );
      }

      let pending = this.pendingInstanceMaterializations.get(materializationKey);
      if (pending === undefined) {
        const siblings = this.pendingInstanceMaterializationsByPrefix.get(materializationPrefix);
        const otherPending = siblings === undefined ? undefined : siblings.values().next().value;
        if (otherPending !== undefined) {
          await awaitWithAbort(otherPending, signal);
          continue;
        }
      }
      if (pending === undefined) {
        if (completion === 'first-terminal') this.activations.stage(meshName, spotId);
        pending = this.activationLifecycle
          .materializeInstance(meshName, instanceType, factory, spotId, objectGeneration, signal)
          .then(
            async (activation) => {
              if (completion === 'publication') await activation.serialExecutor.finishPreparation();
              return activation;
            },
            (error) => {
              this.activations.abandonStage(meshName, spotId);
              throw error;
            }
          );
        this.pendingInstanceMaterializations.set(materializationKey, pending);
        let siblings = this.pendingInstanceMaterializationsByPrefix.get(materializationPrefix);
        if (siblings === undefined) {
          siblings = new Map();
          this.pendingInstanceMaterializationsByPrefix.set(materializationPrefix, siblings);
        }
        siblings.set(materializationKey, pending);
        void pending
          .finally(() => {
            if (this.pendingInstanceMaterializations.get(materializationKey) === pending) {
              this.pendingInstanceMaterializations.delete(materializationKey);
            }
            const bucket = this.pendingInstanceMaterializationsByPrefix.get(materializationPrefix);
            if (bucket !== undefined && bucket.get(materializationKey) === pending) {
              bucket.delete(materializationKey);
              if (bucket.size === 0) {
                this.pendingInstanceMaterializationsByPrefix.delete(materializationPrefix);
              }
            }
          })
          .catch(() => undefined);
      }
      await pending;
      return;
    }
  }

  isInstanceMaterialized(meshName: string, instanceType: string, spotId: RoutingId): boolean {
    const activation = this.resolveApplicationActivation(spotId, meshName);
    return (
      activation !== undefined &&
      activation.spotType === this.requireInstanceFactory(meshName, instanceType)
    );
  }

  private resolveApplicationActivation(
    spotId: RoutingId,
    meshName?: string
  ): ZLinkSpotActivation | undefined {
    const current =
      meshName === undefined
        ? this.activations.resolveUnique(spotId)
        : this.activations.resolve(meshName, spotId);
    if (current !== undefined) return current;
    // Only Instance intent can outlive a detached activation's Close.
    if (meshName !== undefined) {
      const closing = this.closeOperations.get(`${meshName}\0${String(spotId)}`);
      return closing?.activation.domain.kind === 'instance' && closing.authority !== undefined
        ? closing.activation
        : undefined;
    }
    for (const operation of this.closeOperations.values()) {
      if (
        operation.authority !== undefined &&
        operation.activation.domain.kind === 'instance' &&
        String(operation.activation.spotId) === String(spotId)
      )
        return operation.activation;
    }
    return undefined;
  }

  isInstanceMaterializing(meshName: string, spotId: RoutingId): boolean {
    const prefix = instanceMaterializationPrefix(meshName, spotId);
    return (
      (this.pendingInstanceMaterializationsByPrefix.get(prefix)?.size ?? 0) > 0 ||
      this.activations.activationForClose(meshName, spotId)?.serialExecutor.isPreparing === true ||
      this.closeOperations.get(`${meshName}\0${String(spotId)}`)?.authority !== undefined
    );
  }

  isSpotClosing(meshName: string, spotId: RoutingId): boolean {
    return (
      this.closeOperations.get(`${meshName}\0${String(spotId)}`)?.authority !== undefined ||
      this.activations.activationForClose(meshName, spotId)?.executionBarrier.isCloseSealed === true
    );
  }

  pendingSpotCloseDecision(meshName: string, spotId: RoutingId): Promise<void> | undefined {
    return this.closeOperations.get(`${meshName}\0${String(spotId)}`)?.authorityDecision;
  }

  async discardInstance(meshName: string, spotId: RoutingId): Promise<void> {
    const activation = this.activations.activationForClose(meshName, spotId);
    if (activation === undefined) return;
    const published = this.activations.has(meshName, spotId);
    activation.requestClose();
    const operation = this.activations.startClose(
      meshName,
      spotId,
      (current) => this.activationLifecycle.discardInstance(current, published),
      () => true
    );
    await operation?.ready;
  }

  isInstanceSpotIdleEvicting(meshName: string, spotId: RoutingId): boolean {
    const activation = this.activations
      .activeActivations()
      .find(
        (candidate) =>
          candidate.meshName === meshName && String(candidate.spotId) === String(spotId)
      );
    return (
      activation !== undefined && activation.domain.kind === 'instance' && activation.isIdleEvicting
    );
  }

  beginInstanceSpotIdleEviction(meshName: string, spotId: RoutingId): boolean {
    const activation = this.activations
      .activeActivations()
      .find(
        (candidate) =>
          candidate.meshName === meshName && String(candidate.spotId) === String(spotId)
      );
    if (
      activation === undefined ||
      activation.domain.kind !== 'instance' ||
      !activation.isIdleFor(
        performance.now(),
        this.options.instanceSpotIdleTimeoutMs?.get(meshName) ?? 0
      )
    ) {
      return false;
    }
    return activation.beginIdleEviction();
  }

  async completeInstanceTerminal(
    meshName: string,
    spotId: RoutingId,
    objectGeneration: bigint
  ): Promise<boolean> {
    const key = `${meshName}\0${String(spotId)}`;
    const activation = this.activations.activationForClose(meshName, spotId);
    if (activation?.objectGeneration === objectGeneration)
      await activation.serialExecutor.finishPreparation();
    const pending = this.pendingInstanceTerminals.get(key);
    if (pending === undefined) return false;
    this.removePendingInstanceTerminalGeneration(key, objectGeneration);
    if (pending > 1) {
      this.pendingInstanceTerminals.set(key, pending - 1);
      return false;
    }
    this.pendingInstanceTerminals.delete(key);
    this.pendingInstanceTerminalGenerations.delete(key);
    const pendingClose = this.closeOperations.get(key)?.ready;
    if (pendingClose !== undefined) {
      this.deferInstanceAuthorityRelease(key, objectGeneration);
      await pendingClose;
      return true;
    }
    const deferredRelease =
      this.deferredInstanceAuthorityReleases.get(key)?.has(objectGeneration) === true;
    if (!deferredRelease && this.activations.closingOperation(meshName, spotId) === undefined) {
      return false;
    }
    const currentApplication = this.options.instanceSpotApplicationTargetProvider?.(
      meshName,
      spotId
    );
    if (
      currentApplication !== undefined &&
      currentApplication.objectGeneration !== objectGeneration
    ) {
      this.removeDeferredInstanceAuthorityRelease(key, objectGeneration);
      return false;
    }
    this.removeDeferredInstanceAuthorityRelease(key, objectGeneration);
    await this.releaseInstanceAuthority(meshName, spotId, objectGeneration);
    return true;
  }

  beginInstanceTerminal(meshName: string, spotId: RoutingId, objectGeneration: bigint): void {
    const key = `${meshName}\0${String(spotId)}`;
    this.pendingInstanceTerminals.set(key, (this.pendingInstanceTerminals.get(key) ?? 0) + 1);
    const generations =
      this.pendingInstanceTerminalGenerations.get(key) ?? new Map<string, number>();
    const generationKey = objectGeneration.toString();
    generations.set(generationKey, (generations.get(generationKey) ?? 0) + 1);
    this.pendingInstanceTerminalGenerations.set(key, generations);
  }

  publishInstance(
    target: { readonly targetSpotId: string; readonly objectGeneration: bigint },
    meshName: string
  ): void {
    const activation = this.activations.activationForClose(meshName, target.targetSpotId);
    if (activation?.objectGeneration === target.objectGeneration) {
      this.options.admission?.requireRequest('Instance Ready confirmation', meshName);
      const published = this.activations.publish(meshName, target.targetSpotId);
      published?.serialExecutor.openPreparationAdmission();
    }
  }

  private deferInstanceAuthorityRelease(key: string, objectGeneration: bigint): void {
    const generations = this.deferredInstanceAuthorityReleases.get(key) ?? new Set<bigint>();
    generations.add(objectGeneration);
    this.deferredInstanceAuthorityReleases.set(key, generations);
  }

  private removeDeferredInstanceAuthorityRelease(key: string, objectGeneration: bigint): void {
    const generations = this.deferredInstanceAuthorityReleases.get(key);
    if (generations === undefined) return;
    generations.delete(objectGeneration);
    if (generations.size === 0) this.deferredInstanceAuthorityReleases.delete(key);
  }

  private removePendingInstanceTerminalGeneration(key: string, objectGeneration: bigint): void {
    const generations = this.pendingInstanceTerminalGenerations.get(key);
    if (generations === undefined) return;
    const generationKey = objectGeneration.toString();
    const pending = generations.get(generationKey);
    if (pending === undefined || pending <= 1) generations.delete(generationKey);
    else generations.set(generationKey, pending - 1);
  }

  private releaseInstanceAuthority(
    meshName: string,
    spotId: RoutingId,
    objectGeneration: bigint,
    hostShutdown?: boolean
  ): Promise<void> {
    return (
      this.options.releaseInstanceAuthority?.(meshName, spotId, objectGeneration, hostShutdown) ??
      Promise.resolve()
    );
  }

  private requireInstanceFactory(meshName: string, instanceType: string): Type<ZLinkInstanceSpot> {
    const factory = this.options.instanceSpotFactories?.get(meshName)?.get(instanceType);
    if (factory === undefined) {
      throw new ZLinkConfigurationException(
        `Instance Spot factory '${instanceType}' is not registered on RouteMesh '${meshName}'.`
      );
    }
    return factory;
  }

  private scheduleIdleSweep(): void {
    if (this.idleSweepTimer !== undefined) return;
    if (!this.hasIdleSweepTarget()) return;
    const delays = [...(this.options.instanceSpotIdleTimeoutMs?.values() ?? [])].filter(
      (value) => value > 0
    );
    if (delays.length === 0) return;
    const delay = Math.max(1, Math.min(...delays));
    const timer = scheduleDeadline(() => {
      this.idleSweepTimer = undefined;
      void this.runIdleSweep();
    }, delay);
    timer.unref();
    this.idleSweepTimer = timer;
  }

  private hasIdleSweepTarget(): boolean {
    return this.activations.hasActiveActivations();
  }

  private async runIdleSweep(): Promise<void> {
    if (this.idleSweepRunning) return;
    this.idleSweepRunning = true;
    try {
      const now = performance.now();
      for (const activation of this.activations.nextActiveActivationBatch()) {
        const timeoutMs = this.options.instanceSpotIdleTimeoutMs?.get(activation.meshName) ?? 0;
        if (
          timeoutMs <= 0 ||
          activation.domain.kind !== 'instance' ||
          !activation.isIdleFor(now, timeoutMs) ||
          !activation.beginIdleEviction()
        ) {
          continue;
        }
        const close = this.closeWithReason(
          activation.meshName,
          activation.spotId,
          undefined,
          ZLinkSpotCloseReason.IdleEvicted
        );
        const run = async () => {
          try {
            const closed = await close;
            if (!closed) activation.abortIdleEviction();
          } catch (error) {
            if (!this.isSpotClosing(activation.meshName, activation.spotId))
              activation.abortIdleEviction();
            throw error;
          }
        };
        this.options.detachedTaskRunner.runDetached(
          `instance idle eviction ${String(activation.spotId)}`,
          run
        );
      }
    } finally {
      this.idleSweepRunning = false;
      this.scheduleIdleSweep();
    }
  }

  async create<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  async create<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    request: ZLinkMessage,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  async create<TSpot extends ZLinkSpot, TRequest>(
    meshName: string,
    spotType: Type<TSpot>,
    request: TRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  async create<TSpot extends ZLinkSpot, TRequest>(
    meshName: string,
    spotType: Type<TSpot>,
    requestOrSignal?: ZLinkMessage | TRequest | AbortSignal,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult> {
    requireMeshName(meshName);
    const args = normalizeSpotCreateArgs(requestOrSignal, signal);
    this.options.admission?.requireSpotCreate('SPOT create', meshName);
    const createdInTerm = this.options.admission?.captureExecutionTerm();
    const spotId = this.activations.allocateSpotId(meshName);
    return await this.createActivation(
      meshName,
      spotType,
      spotId,
      this.createRequestMessage(args.request),
      args.signal,
      undefined,
      undefined,
      createdInTerm
    );
  }

  async getOrCreate<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  async getOrCreate<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    request: ZLinkMessage,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  async getOrCreate<TSpot extends ZLinkSpot, TRequest>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    request: TRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult>;
  async getOrCreate<TSpot extends ZLinkSpot, TRequest>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    requestOrSignal?: ZLinkMessage | TRequest | AbortSignal,
    signal?: AbortSignal
  ): Promise<ZLinkLocalSpotCreateResult> {
    return await this.getOrCreateWithAuthority(
      meshName,
      spotType,
      spotId,
      requestOrSignal,
      undefined,
      signal
    );
  }

  async getOrCreateWithAuthority<TSpot extends ZLinkSpot, TRequest>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    requestOrSignal: ZLinkMessage | TRequest | AbortSignal | undefined,
    authority: ZLinkNativeSpotAuthority | undefined,
    signal?: AbortSignal,
    creationOptions?: {
      readonly staged?: boolean;
      readonly onAttempt?: (attempt: ZLinkSpotCreationAttempt) => void;
    }
  ): Promise<ZLinkLocalSpotCreateResult> {
    requireMeshName(meshName);
    const args = normalizeSpotCreateArgs(requestOrSignal, signal);
    try {
      throwIfAborted(args.signal);
      if (authority === undefined) {
        this.options.admission?.requireSpotCreate('SPOT create', meshName);
      } else {
        this.options.admission?.requireRequest('SPOT create', meshName);
      }
    } catch (error) {
      if (authority === undefined) throw error;
      throw creationPreparationError(error);
    }
    const createdInTerm = this.options.admission?.captureExecutionTerm();
    const operation = this.activations.getOrBegin(
      meshName,
      spotType,
      spotId,
      async (attempt) => {
        let release: (() => void) | undefined;
        const creation = { factoryStarted: false };
        try {
          await this.options.admission?.waitForExecutionTerm(createdInTerm, args.signal);
          release = await this.options.activationAdmission?.acquire(meshName, args.signal);
          return await this.createActivation(
            meshName,
            spotType,
            spotId,
            this.createRequestMessage(args.request),
            authority === undefined ? undefined : args.signal,
            authority,
            authority === undefined
              ? undefined
              : () => {
                  creation.factoryStarted = true;
                },
            createdInTerm,
            attempt
          );
        } catch (error) {
          if (authority === undefined || creation.factoryStarted) throw error;
          throw creationPreparationError(error);
        } finally {
          release?.();
        }
      },
      { staged: creationOptions?.staged }
    );
    if (operation.owner && operation.attempt !== undefined) {
      const ownedAttempt = operation.attempt;
      creationOptions?.onAttempt?.(ownedAttempt);
      let unsubscribeLeaseEnded: (() => void) | undefined;
      const releaseLeaseListener = () => {
        const unsubscribe = unsubscribeLeaseEnded;
        unsubscribeLeaseEnded = undefined;
        unsubscribe?.();
      };
      unsubscribeLeaseEnded = this.ownerLeaseLifecycle()?.onOwnerLeaseEnded?.(() => {
        releaseLeaseListener();
        ownedAttempt.discard();
      });
      void operation.ready.then(
        () => releaseLeaseListener(),
        () => releaseLeaseListener()
      );
    }
    return await awaitWithAbort(operation.ready, args.signal);
  }

  async find(meshName: string, spotId: RoutingId): Promise<ZLinkSpotInfo | null> {
    requireMeshName(meshName);
    return this.activations.has(meshName, spotId) && !this.isSpotClosing(meshName, spotId)
      ? { spotId }
      : null;
  }

  async list(meshName: string): Promise<readonly ZLinkSpotInfo[]> {
    requireMeshName(meshName);
    return this.activations
      .list(meshName)
      .filter(({ spotId }) => !this.isSpotClosing(meshName, spotId));
  }

  private ownerLeaseLifecycle():
    | {
        onOwnerLeaseEnded?(listener: () => void): () => void;
      }
    | undefined {
    return this.options.locationLifecycle;
  }

  private trackDiscardDisposal(meshName: string, disposal: Promise<void>): void {
    let set = this.discardDisposals.get(meshName);
    if (set === undefined) {
      set = new Set();
      this.discardDisposals.set(meshName, set);
    }
    const pending = set;
    pending.add(disposal);
    const forget = () => {
      pending.delete(disposal);
      if (pending.size === 0 && this.discardDisposals.get(meshName) === pending) {
        this.discardDisposals.delete(meshName);
      }
    };
    disposal.then(forget, forget);
  }

  async drainForShutdown(
    meshName: string,
    _signal?: AbortSignal,
    deadline?: SpotClosingDeadline
  ): Promise<void> {
    if (deadline !== undefined) {
      this.hostShutdownDeadlines.set(meshName, deadline);
    }
    // A deadline requests cancellation. The lifecycle turn still owns the scope.
    const results = await Promise.allSettled([
      ...this.activations
        .activeActivations()
        .filter((activation) => activation.meshName === meshName)
        .map((activation) =>
          activation.isRelocated
            ? this.closeRelocationSource(activation, deadline)
            : this.closeWithReason(
                meshName,
                activation.spotId,
                undefined,
                ZLinkSpotCloseReason.HostShutdown,
                deadline
              )
        ),
      // A confirmed discard already left the active list; its disposal still uses the backend.
      // The detached task reports its failure, so the drain only waits for it.
      ...[...(this.discardDisposals.get(meshName) ?? [])].map((disposal) =>
        disposal.then(
          () => undefined,
          () => undefined
        )
      )
    ]);
    const errors = results
      .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      .map((result) => result.reason);
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Spot shutdown cleanup failed.');
  }

  async close(meshName: string, spotId: RoutingId, signal?: AbortSignal): Promise<boolean> {
    return await this.closeWithReason(meshName, spotId, signal, ZLinkSpotCloseReason.ExplicitClose);
  }

  async closeUserWithAuthority(
    meshName: string,
    spotId: RoutingId,
    beginAuthority: (
      onCommitted: () => void
    ) => Promise<import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority>,
    signal?: AbortSignal,
    deadline?: Date
  ): Promise<boolean> {
    return await this.closeWithReason(
      meshName,
      spotId,
      signal,
      ZLinkSpotCloseReason.ExplicitClose,
      undefined,
      beginAuthority,
      undefined,
      deadline
    );
  }

  joinCloseOperation(
    spotId: RoutingId,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    signal?: AbortSignal,
    expectedStoreVersion?: string
  ): Promise<boolean> | undefined {
    for (const { activation, authority, ready } of this.closeOperations.values()) {
      if (
        activation.domain.kind !== 'user' ||
        !routingIdsEqual(activation.spotId, spotId) ||
        activation.objectGeneration !== objectGeneration ||
        authority === undefined ||
        !('authorityOwnerGeneration' in authority) ||
        authority.authorityOwnerGeneration !== authorityOwnerGeneration ||
        ready === undefined
      )
        continue;
      if (
        expectedStoreVersion !== undefined &&
        expectedStoreVersion !== authority.readyStoreVersion &&
        expectedStoreVersion !== authority.closingStoreVersion
      )
        return Promise.reject(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotMoving,
            `User Spot '${String(spotId)}' Close store version has changed.`,
            true
          )
        );
      return awaitWithAbort(ready, signal);
    }
    return undefined;
  }

  /** @internal */
  closeFromContext(
    activation: ZLinkSpotActivation,
    objectGeneration: bigint,
    signal?: AbortSignal
  ): Promise<boolean> {
    if (
      activation.serial.isCurrentTurn &&
      (activation.serial.currentTurn?.work?.lane === 'lifecycle' ||
        activation.serial.currentTurn?.work?.lifecycleOwner !== undefined)
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        'A Spot cannot close itself from its lifecycle callback.'
      );
    }
    const { meshName, spotId } = activation;
    const operation = this.closeOperations.get(`${meshName}\0${String(spotId)}`);
    const current =
      operation?.activation ??
      this.activations.resolve(meshName, spotId) ??
      (activation.serialExecutor.isPreparing ? activation : undefined);
    if (current === undefined) {
      return Promise.resolve(false);
    }
    if (current !== activation || current.objectGeneration !== objectGeneration) {
      return Promise.reject(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.InvalidOperation,
          `Spot '${String(spotId)}' generation is stale.`
        )
      );
    }
    const beginUserAuthority =
      activation.domain.kind === 'user' && this.options.beginUserClosingAuthority !== undefined
        ? (onCommitted: () => void) =>
            this.options.beginUserClosingAuthority!(meshName, spotId, objectGeneration, onCommitted)
        : undefined;
    return this.closeWithReason(
      meshName,
      spotId,
      signal,
      ZLinkSpotCloseReason.ExplicitClose,
      undefined,
      beginUserAuthority,
      activation
    );
  }

  private async closeWithReason(
    meshName: string,
    spotId: RoutingId,
    signal?: AbortSignal,
    reason = ZLinkSpotCloseReason.ExplicitClose,
    deadline?: SpotClosingDeadline,
    beginUserAuthority?: (
      onCommitted: () => void
    ) => Promise<
      import('../locations/spot-location-claims').ZLinkInstanceClosingAuthority | undefined
    >,
    contextActivation?: ZLinkSpotActivation,
    explicitDeadline?: Date
  ): Promise<boolean> {
    requireMeshName(meshName);
    const key = `${meshName}\0${String(spotId)}`;
    let operation = this.closeOperations.get(key);
    if (operation === undefined) {
      const activation = this.activations.resolve(meshName, spotId) ?? contextActivation;
      if (activation === undefined) return false;
      if (
        activation.domain.kind === 'user' &&
        reason === ZLinkSpotCloseReason.ExplicitClose &&
        beginUserAuthority === undefined
      ) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.InvalidOperation,
          `User Spot '${String(spotId)}' Close requires its authority owner.`
        );
      }
      const domain = activation.domain;
      const beginAuthority =
        beginUserAuthority ??
        (domain.kind === 'instance' &&
        reason === ZLinkSpotCloseReason.ExplicitClose &&
        this.options.beginInstanceClosingAuthority !== undefined
          ? (onCommitted) =>
              this.options.beginInstanceClosingAuthority!(
                meshName,
                spotId,
                onCommitted,
                domain.objectGeneration
              )
          : domain.kind === 'instance' &&
              reason === ZLinkSpotCloseReason.IdleEvicted &&
              this.options.beginInstanceIdleClosingAuthority !== undefined
            ? (onCommitted) =>
                this.options.beginInstanceIdleClosingAuthority!(meshName, spotId, onCommitted)
            : async (onCommitted) => {
                onCommitted();
                return { release: async () => undefined };
              });
      operation = {
        activation,
        reason,
        beginAuthority
      };
      if (reason === ZLinkSpotCloseReason.ExplicitClose) {
        operation.canExecuteApplication = (record) => {
          const context = record.context as
            import('./spot-serial-turn-executor').ZLinkSpotApplicationTurnContext | undefined;
          return context === undefined || context.isSuspended === true;
        };
      }
      this.closeOperations.set(key, operation);
    }
    if (operation.ready === undefined) {
      const active = operation;
      const explicitCloseDeadline: ExplicitCloseDeadlineSpec | undefined =
        reason === ZLinkSpotCloseReason.ExplicitClose
          ? (() => {
              const timeoutMs =
                explicitDeadline !== undefined
                  ? Math.max(0, explicitDeadline.getTime() - Date.now())
                  : (this.options.defaultRequestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS);
              return {
                timeoutMs,
                queuedWallTime: explicitDeadline ?? new Date(Date.now() + timeoutMs)
              };
            })()
          : undefined;
      const run = active.activation.serial.executeControlLifecycleOperation(
        () =>
          this.runCloseOperation(meshName, spotId, active, signal, deadline, explicitCloseDeadline),
        active.canExecuteApplication === undefined
          ? undefined
          : (active as import('../execution/serial-execution-queue').ZLinkSerialLifecycleContext)
      );
      active.ready = run;
      // Joiners wait on run itself. Its outcome settles before registration cleanup.
      const release = () => this.releaseCloseOperation(key, active);
      void run.then(release, release);
      return await awaitWithAbort(run, signal);
    }
    return await awaitWithAbort(operation.ready, signal);
  }

  private async runCloseOperation(
    meshName: string,
    spotId: RoutingId,
    operation: ZLinkTargetSpotCloseOperation,
    signal?: AbortSignal,
    deadline?: SpotClosingDeadline,
    explicitCloseDeadline?: ExplicitCloseDeadlineSpec
  ): Promise<boolean> {
    if (this.activations.resolve(meshName, spotId) !== operation.activation) return false;
    const seal = await this.beginCloseAuthority(spotId, operation);
    if (seal === undefined) return false;
    if (seal !== true) {
      await this.activationLifecycle.sealForClose(operation.activation, seal, signal);
    } else {
      await operation.activation.executionBarrier.waitForStartedTurns(signal);
    }
    const closingFailure = await this.activationLifecycle.cleanupClosedActivation(
      operation.activation,
      operation.reason,
      deadline,
      explicitCloseDeadline
    );
    this.activations.finishClose(meshName, spotId, operation.activation);
    const intentRecords: unknown[] = [];
    operation.activation.serial.visitPendingApplication((record) => {
      const context = record.context as
        import('./spot-serial-turn-executor').ZLinkSpotApplicationTurnContext | undefined;
      if (context?.replay !== undefined) intentRecords.push(record);
    });
    const hasIntent = intentRecords.length > 0;
    // Spot messaging §7 step 3: with no Instance intent message waiting, the
    // release decision also ends this Instance incarnation's admission in this turn.
    if (!hasIntent && operation.activation.domain.kind === 'instance')
      operation.activation.serial.closeAdmission();
    const hostState = this.options.statefulExecution?.hostState();
    const intentFailure = !hasIntent
      ? undefined
      : hostState === ZLinkFrameworkRuntimeState.Draining
        ? createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'Instance intent cannot continue while the host is draining.'
          )
        : hostState === ZLinkFrameworkRuntimeState.Relocating ||
            hostState === ZLinkFrameworkRuntimeState.Relocated ||
            this.options.statefulExecution?.admissionOpen() === false ||
            (operation.activation.executionBarrier.isSealed &&
              !operation.activation.executionBarrier.isCloseSealed)
          ? createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.SpotMoving,
              'Instance intent cannot continue on an unavailable or relocating owner.'
            )
          : undefined;
    if (
      operation.reason === ZLinkSpotCloseReason.ExplicitClose &&
      hasIntent &&
      intentFailure === undefined &&
      operation.authority !== undefined &&
      'reincarnate' in operation.authority &&
      operation.authority.reincarnate !== undefined
    ) {
      try {
        await operation.authority.reincarnate(async (authority) => {
          await this.activationLifecycle.materializeInstance(
            meshName,
            authority.stableType,
            operation.activation.spotType as Type<ZLinkInstanceSpot>,
            spotId,
            authority.objectGeneration,
            signal,
            operation.activation
          );
        });
        // The new incarnation shares this serial owner and admits membership work again.
        operation.activation.serial.setLifecycleAdmissionClosed(false);
      } catch (error) {
        const initialized = this.activations.resolve(meshName, spotId);
        if (initialized !== undefined && initialized !== operation.activation) {
          await this.activationLifecycle.cleanupFailedIncarnation(initialized);
        }
        this.activations.finishClose(meshName, spotId, operation.activation);
        operation.activation.serial.rejectPendingReplays(error);
        operation.activation.serial.closeAdmission();
        operation.activation.markClosed();
        throw error;
      }
    } else {
      operation.activation.markClosed();
      await operation.authority?.release();
      operation.activation.serial.closeAdmission();
      if (!operation.activation.executionBarrier.isSealed) {
        const closed = operation.activation.sealExecution('close');
        operation.activation.commitExecutionSeal(closed);
      }
    }
    if (operation.reason === ZLinkSpotCloseReason.ExplicitClose) {
      if (intentFailure !== undefined)
        operation.activation.serial.rejectPendingReplays(intentFailure);
      else
        operation.activation.serial.visitPendingApplication((record) => {
          const context = record.context as
            import('./spot-serial-turn-executor').ZLinkSpotApplicationTurnContext | undefined;
          if (context?.replay !== undefined) record.operation = context.replay;
        });
    }
    if (this.closeResultSettlingForTest !== undefined) {
      await this.closeResultSettlingForTest();
    }
    // An OnClosing failure never changes a Close result; host shutdown alone
    // reports it as its teardown outcome after cleanup has finished.
    if (closingFailure !== undefined && operation.reason === ZLinkSpotCloseReason.HostShutdown) {
      throw closingFailure;
    }
    return true;
  }

  private releaseCloseOperation(key: string, operation: ZLinkTargetSpotCloseOperation): void {
    if (this.closeOperations.get(key) === operation) {
      this.closeOperations.delete(key);
    }
  }

  private async beginCloseAuthority(
    spotId: RoutingId,
    operation: ZLinkTargetSpotCloseOperation
  ): Promise<import('../execution').ZLinkExecutionBarrierSeal | true | undefined> {
    if (!operation.activation.canClose(operation.reason)) return undefined;
    if (operation.reason === ZLinkSpotCloseReason.IdleEvicted) {
      const timeoutMs =
        this.options.instanceSpotIdleTimeoutMs?.get(operation.activation.meshName) ?? 0;
      if (
        timeoutMs <= 0 ||
        !operation.activation.canIdleEvictOnLifecycle(performance.now(), timeoutMs)
      ) {
        return undefined;
      }
    }
    if (operation.activation.executionBarrier.isSealed) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Spot '${String(spotId)}' is sealed for relocation.`,
        true
      );
    }
    let seal: import('../execution').ZLinkExecutionBarrierSeal | true | undefined;
    const authorityPromise = Promise.resolve().then(() =>
      operation.beginAuthority(() => {
        if (operation.reason === ZLinkSpotCloseReason.ExplicitClose) {
          operation.activation.serial.setLifecycleAdmissionClosed(true);
          seal = true;
        } else {
          seal = operation.activation.sealExecution('close');
        }
      })
    );
    operation.authorityDecision = authorityPromise.then(
      (authority) => {
        // Publish Closing before waking relocation waiters so isSpotClosing is already true.
        if (authority !== undefined && seal !== undefined) {
          operation.authority = authority;
        }
      },
      () => undefined
    );
    const authority = await authorityPromise;
    if (authority === undefined) return undefined;
    operation.authority = authority;
    if (seal === undefined) {
      throw new Error(`Spot '${String(spotId)}' Closing authority did not confirm its commit.`);
    }
    return seal;
  }

  async executeOnSpot<TSpot extends ZLinkSpot, TResult>(
    spotType: Type<TSpot>,
    spotId: RoutingId,
    operation: (spot: TSpot) => Promise<TResult> | TResult,
    signal?: AbortSignal
  ): Promise<TResult> {
    throwIfAborted(signal);
    const activation = this.activations.resolveUnique(spotId);
    if (activation === undefined) {
      throw new ZLinkConfigurationException(`Spot '${spotId}' is not active.`);
    }
    if (activation.spotType !== spotType) {
      throw new ZLinkConfigurationException(`Spot '${spotId}' has a different spot type.`);
    }
    if (activation.serial.isCurrentTurn) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        `Spot '${String(spotId)}' cannot start a public operation from its current serial turn.`
      );
    }
    return activation.serial.execute(() => operation(activation.spot as TSpot));
  }

  hasActiveSpot(spotId: RoutingId): boolean {
    return this.activations.resolveUnique(spotId) !== undefined;
  }

  beginUserSpotCreation(meshName: string, spotId: RoutingId): ZLinkUserSpotCreationHandle {
    let attempt: ZLinkSpotCreationAttempt | undefined;
    let cleanupPromise: Promise<void> | undefined;
    const cleanupActivation = (activation: ZLinkSpotActivation): Promise<void> => {
      cleanupPromise ??= (async () => {
        await this.activationLifecycle.cleanupFailedIncarnation(activation);
        this.activations.finishClose(meshName, spotId, activation);
        await activation.serialExecutor.close();
      })();
      return cleanupPromise;
    };
    const discard = async (signal?: AbortSignal) => {
      if (attempt === undefined || (cleanupPromise !== undefined && signal?.aborted === true))
        return;
      const activation = attempt.discard();
      if (activation === undefined) return;
      const cleanup = cleanupActivation(activation);
      if (signal?.aborted === true) {
        // A running lifecycle callback can hold the execution gate past the operation deadline.
        this.options.detachedTaskRunner.runDetached(
          'Discard cancelled User Spot creation',
          () => cleanup
        );
        return;
      }
      await cleanup;
    };
    const publish = async () => {
      if (attempt === undefined) return;
      if (this.options.admission?.isInMembershipOperation !== true) {
        this.options.admission?.requireRequest('Spot Ready confirmation', meshName);
      }
      const published = attempt.publish();
      if (published !== undefined) {
        this.options.locationLifecycle?.bindSpotExecution(meshName, spotId, published.spot);
        await published.serialExecutor.finishPreparation();
      }
    };
    return {
      materialize: async (spotType, request, authority, signal) => {
        const onAbort = () => {
          void discard(signal);
        };
        signal?.addEventListener('abort', onAbort, { once: true });
        try {
          const result = await this.getOrCreateWithAuthority(
            meshName,
            spotType,
            spotId,
            request,
            authority,
            signal,
            {
              staged: true,
              onAttempt: (owned) => {
                attempt = owned;
                if (signal?.aborted === true) {
                  void discard(signal);
                }
              }
            }
          );
          return { ...result, publication: { publish, abort: discard } };
        } catch (error) {
          await discard(signal);
          throw error;
        } finally {
          signal?.removeEventListener('abort', onAbort);
        }
      },
      discard
    };
  }

  beginUserSpotPublication(meshName: string, spotId: RoutingId): void {
    this.activations.stage(meshName, spotId);
  }

  async publishUserSpot(meshName: string, spotId: RoutingId): Promise<void> {
    if (this.options.admission?.isInMembershipOperation !== true) {
      this.options.admission?.requireRequest('Spot Ready confirmation', meshName);
    }
    const published = this.activations.publish(meshName, spotId);
    if (published !== undefined)
      this.options.locationLifecycle?.bindSpotExecution(meshName, spotId, published.spot);
    await published?.serialExecutor.finishPreparation();
  }

  async abortUserSpotPublication(
    meshName: string,
    spotId: RoutingId,
    signal?: AbortSignal
  ): Promise<void> {
    this.activations.abandonStage(meshName, spotId);
    const detached = this.activations.discardPending(meshName, spotId);
    const activation = detached ?? this.activations.activationForClose(meshName, spotId);
    if (activation === undefined) return;
    if (detached === undefined && activation.serialExecutor.isPreparing !== true) return;
    this.activations.finishClose(meshName, spotId, activation);

    const discard = async () => {
      await this.activationLifecycle.cleanupFailedIncarnation(activation);
      this.activations.finishClose(meshName, spotId, activation);
      await activation.serialExecutor.close();
    };
    if (signal?.aborted === true) {
      // A running lifecycle callback can hold the execution gate past the operation deadline.
      this.options.detachedTaskRunner.runDetached('Discard cancelled User Spot creation', discard);
      return;
    }
    await discard();
  }

  resolveLocalSpotRoute(spotId: RoutingId): ZLinkSpotRouteTarget | undefined {
    const activation = this.activations.resolveUnique(spotId);
    const generation = activation?.nativeSpot?.lifecycleGeneration;
    if (activation === undefined || generation === undefined || generation <= 0n) {
      return undefined;
    }
    const nodeRid = this.options.nodeRidProvider?.(activation.meshName) ?? this.options.nodeRid;
    if (nodeRid === undefined) {
      return undefined;
    }
    return {
      routerChannelId:
        this.options.spotRouterChannelIdForMesh?.(activation.meshName) ?? activation.meshName,
      targetNodeRid: nodeRid,
      spotId: activation.spotId,
      spotKind: ZLinkSpotKind.User,
      targetSpotGeneration: generation
    };
  }

  async admitActorJoin(
    spotId: RoutingId,
    actor: ZLinkActor,
    request: Message,
    commit: (spot: ZLinkSpot) => Promise<void> | void,
    signal?: AbortSignal,
    leaveSource?: () => Promise<void>,
    contentType = JSON_CONTENT_TYPE
  ): Promise<ZLinkSpotActorJoinResult> {
    const meshName = this.activations.resolveUnique(spotId)?.meshName;
    this.options.admission?.requireRequest('Actor join admission', meshName);
    return await this.actorMembership.admitActorJoin(
      spotId,
      actor,
      request,
      commit,
      signal,
      leaveSource,
      contentType
    );
  }

  async leaveActor(spotId: RoutingId, actor: ZLinkActor, signal?: AbortSignal): Promise<void> {
    const meshName = this.activations.resolveUnique(spotId)?.meshName;
    await this.actorMembership.leaveActor(spotId, actor, signal, meshName);
  }

  async leaveActorInMesh(
    meshName: string,
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal
  ): Promise<void> {
    requireMeshName(meshName);
    await this.actorMembership.leaveActor(spotId, actor, signal, meshName);
  }

  async notifyActorLeftAfterTransfer(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal,
    joined?: Promise<void>
  ): Promise<void> {
    try {
      await this.actorMembership.notifyActorLeftAfterTransfer(spotId, actor, signal, joined);
    } finally {
      this.completeRelocationSource(actor.context.meshName, spotId);
    }
  }

  async prepareActorLeaveForTransfer(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal
  ): Promise<void> {
    await this.actorMembership.prepareActorLeaveForTransfer(spotId, actor, signal);
    this.completeRelocationSource(actor.context.meshName, spotId);
  }

  async commitActorLeaveAfterTransfer(spotId: RoutingId, actorId: string): Promise<void> {
    await this.actorMembership.commitActorLeaveAfterTransfer(spotId, actorId);
  }

  async beginActorTransfer(spotId: RoutingId, actorId: string): Promise<void> {
    await this.actorMembership.beginActorTransfer(spotId, actorId);
  }

  async cancelActorTransfer(spotId: RoutingId, actorId: string): Promise<void> {
    await this.actorMembership.cancelActorTransfer(spotId, actorId);
  }

  async notifyJoinedSpotActorDisconnected(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal
  ): Promise<boolean> {
    return await this.actorMembership.notifyJoinedActorDisconnected(spotId, actor, signal);
  }

  dispatchRoutedActorPacket(
    origin: ApplicationJobOrigin,
    spotId: RoutingId,
    actorId: string,
    parts: readonly Message[],
    returnResponse = false,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef,
    requestTerminal?: (response: unknown) => Promise<void> | void,
    messageFollowOrigin?: ZLinkMessageFollowOrigin
  ): Promise<unknown> {
    return this.dispatchActorPacketToOwner(spotId, {
      origin,
      actorId,
      parts,
      returnResponse,
      remoteBoundSessionTarget,
      fallbackActorRef,
      requestTerminal,
      messageFollowOrigin
    });
  }

  private dispatchActorPacketToOwner(
    spotId: RoutingId | undefined,
    delivery: ZLinkActorPacketDelivery
  ): Promise<unknown> {
    if (spotId !== undefined) {
      const activation = this.activations.resolveUnique(spotId);
      if (activation === undefined) {
        throw new ZLinkConfigurationException(`Spot '${spotId}' is not active.`);
      }
      return this.activationLifecycle.dispatchActorDelivery(activation, delivery);
    }
    if (this.options.dispatchEntryActorDelivery === undefined) {
      throw new ZLinkConfigurationException('Actor ingress requires an Entry FIFO port.');
    }
    return this.options.dispatchEntryActorDelivery(delivery);
  }

  /** @internal Replays a record already owned by the Actor handoff queue. */
  dispatchRoutedActorPacketDirect(
    origin: ApplicationJobOrigin,
    spotId: RoutingId,
    actorId: string,
    parts: readonly Message[],
    returnResponse = false,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef
  ): Promise<unknown> {
    const activation = this.activations.resolveUnique(spotId);
    if (activation === undefined) {
      throw new ZLinkConfigurationException(`Spot '${spotId}' is not active.`);
    }
    return this.activationLifecycle.dispatchActorPacketDirect(
      origin,
      activation,
      actorId,
      parts,
      returnResponse,
      remoteBoundSessionTarget,
      fallbackActorRef
    );
  }

  /** @internal Atomically restores one durable packet prefix to an Actor FIFO. */
  admitRoutedActorPacketPrefix(
    spotId: RoutingId,
    actorId: string,
    records: readonly ZLinkActorHandoffPrefixRecord[]
  ): ZLinkActorHandoffPrefixAdmission {
    const activation = this.activations.resolveUnique(spotId);
    if (activation === undefined) {
      throw new ZLinkConfigurationException(`Spot '${spotId}' is not active.`);
    }
    return this.activationLifecycle.admitActorPacketPrefix(activation, actorId, records);
  }

  /** Transfers accepted source packets into the handoff before target ingress opens. */
  captureSourceActorPacketPrefix(actor: ZLinkActor): void {
    const spotId = actor.context.spotId;
    if (spotId === undefined) return;
    const activation = this.activations.resolve(actor.context.meshName, spotId);
    activation?.serialExecutor.actorExecutors.get(actor.context.actorId)?.capturePacketPrefix();
  }

  /** Resolves the current Actor FIFO owner for both Entry and User membership. */
  admitSourceActorPacketPrefix(
    actorId: string,
    records: readonly ZLinkActorHandoffPrefixRecord[]
  ): ZLinkActorHandoffPrefixAdmission {
    const owner = this.options.actorDispatchOwnerResolver?.(actorId);
    if (owner?.nativeActorRef === undefined) {
      throw new ZLinkConfigurationException(`Actor '${actorId}' has no local FIFO owner.`);
    }
    if (owner.spotId === undefined) {
      if (this.options.admitEntryActorPacketPrefix === undefined) {
        throw new ZLinkConfigurationException(`Actor '${actorId}' has no Entry FIFO port.`);
      }
      return this.options.admitEntryActorPacketPrefix(owner.meshName, actorId, records);
    }
    return this.admitRoutedActorPacketPrefix(owner.spotId, actorId, records);
  }

  /** Runs an owner-side lifecycle decision in the Actor's existing execution gate. */
  discardActorActivation(actor: ZLinkActor, error: unknown): void {
    const spotId = actor.context.spotId;
    if (spotId === undefined) return;
    const activation = this.activations.activationForClose(actor.context.meshName, spotId);
    if (activation?.resolveJoinedActor(actor.context.actorId) !== actor) return;
    activation.serialExecutor.discardActor(actor.context.actorId, error);
    activation.commitActorDeparture(actor.context.actorId);
  }

  executeActorTurn<T>(
    meshName: string,
    spotId: RoutingId | undefined,
    actorId: string,
    operation: () => Promise<T>,
    onFailure?: (error: unknown) => T
  ): Promise<T> {
    if (spotId === undefined) {
      if (this.options.executeEntryActor === undefined) {
        throw new ZLinkConfigurationException(
          `Entry Spot Actor '${actorId}' has no execution gate for MeshNode '${meshName}'.`
        );
      }
      return this.options.executeEntryActor(meshName, actorId, operation, onFailure);
    }
    const executor = requireUserActorSerialExecutor(
      this.resolveApplicationActivation(spotId, meshName),
      spotId,
      actorId
    );
    return executor.executeActorLifecycle(actorId, operation, onFailure);
  }

  onAcceptedJoinCompletionFailure(actor: ZLinkActor, error: unknown): void {
    const { meshName, spotId, actorId } = actor.context;
    // Report the callback failure before resolving the gate so a missing gate cannot hide it.
    reportActorJoinCallbackFailure(this.options, meshName, actorId, 'OnJoinCompleted', error);
    const executor =
      spotId === undefined
        ? this.options.entryActorSerialExecutor?.(meshName)
        : requireUserActorSerialExecutor(
            this.resolveApplicationActivation(spotId, meshName),
            spotId,
            actorId
          );
    if (executor === undefined) {
      throw new ZLinkConfigurationException(
        `Entry Spot Actor '${actorId}' has no execution gate for MeshNode '${meshName}'.`
      );
    }
    executor.sealActorAfterFailedJoinCompletion(actorId);
  }

  async dispatchRoutedSpotSend(
    spotId: RoutingId,
    packetName: string | undefined,
    message: unknown,
    context: {
      readonly channelName: string;
      readonly contentType?: string;
      readonly workOptions?: import('../execution/serial-execution-queue').ZLinkSerialWorkOptions;
      readonly admissionTimeoutMs?: number;
      readonly signal?: AbortSignal;
    }
  ): Promise<void> {
    await this.routedSpotPackets.send(spotId, packetName, message, context);
  }

  async dispatchRoutedSpotRequest<TReply>(
    spotId: RoutingId,
    packetName: string | undefined,
    request: unknown,
    context: {
      readonly channelName: string;
      readonly contentType?: string;
      readonly workOptions?: import('../execution/serial-execution-queue').ZLinkSerialWorkOptions;
      readonly admissionTimeoutMs?: number;
      readonly signal?: AbortSignal;
      readonly onAdmitted?: () => void;
      readonly requestOperation?: import('../foundation/operation-registry').PendingOperation<unknown>;
    }
  ): Promise<TReply> {
    const due = context.requestOperation?.deadlineMs;
    return await this.routedSpotPackets.request<TReply>(spotId, packetName, request, {
      ...context,
      requestDeadline: due === undefined ? undefined : Date.now() + due - performance.now()
    });
  }

  async dispatchMeshSpot(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    admit?: ZLinkMeshDispatchAdmission
  ): Promise<void> {
    const spotId = owner.spotId as unknown as RoutingId | null;
    if (spotId === null) {
      throw new ZLinkConfigurationException('MeshNode Spot record is missing the owner Spot RID.');
    }
    if (record.kind === ReceiveKind.SpotMulticast) {
      try {
        const activation = this.activations.activationForClose(meshName, spotId);
        if (activation?.actorDispatch === undefined) {
          throw new ZLinkConfigurationException(
            `MeshNode Spot multicast target '${String(spotId)}' is not active.`
          );
        }
        if (record.topic === null || record.topic.length === 0) {
          throw new ZLinkConfigurationException(
            'MeshNode Spot multicast record is missing its topic.'
          );
        }
        const dispatch = () =>
          activation.actorDispatch!.dispatchSubscriptionRecord(
            record.topic!,
            record.parts,
            record.sourceNodeRid as unknown as RoutingId | null,
            record.applicationMetadata,
            record.spotTargetAdmission,
            record.publishTurn
          );
        await (admit === undefined ? dispatch() : admit(dispatch));
      } finally {
        // A publish that ended without a handler turn is no longer the Spot's work.
        record.publishTurn?.take();
      }
      return;
    }
    const tracer = this.options.dispatchErrors?.flow;
    const flowEnabled = tracer?.flowCreationEnabled() ?? true;
    const envelope = decodeChannelEnvelope(record.parts, undefined, flowEnabled);
    const { header, packetName } = envelope;
    const inboundFlow = createInboundFlow(header.flowId, header.flowOrigin, flowEnabled, undefined);
    const codecs =
      this.options.messageSerializers === undefined
        ? undefined
        : { serializers: this.options.messageSerializers };
    const decodePayload = (messageType?: Type) =>
      decodeChannelPayload(envelope, codecs, messageType);
    const relocationAdmission = record.spotTargetAdmission;
    const context = {
      channelName: envelope.header.channelName,
      contentType: header.contentType,
      correlationId: header.correlationId ?? undefined,
      inboundFlow,
      sourceRid: record.sourceNodeRid === null ? undefined : String(record.sourceNodeRid),
      relocationAdmission,
      queued: record.acceptedObjectWork,
      requestDeadline: heldRequestDeadline(
        envelope.header.deadline,
        record.receivedAt ?? record.statefulMailboxRecord?.receivedAt
      ),
      metadata: envelope.header.metadata
    };
    flowIfEnabled(tracer, ZLinkMessageFlowOutcome.Received, undefined, inboundFlow?.flowId)?.trace({
      outcome: ZLinkMessageFlowOutcome.Received,
      surface: ZLinkDispatchErrorSurface.SpotRoute,
      messageKind:
        record.kind === ReceiveKind.SpotRequest
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.Send,
      meshName,
      spotId: String(spotId),
      packetName,
      channelName: context.channelName,
      sourceRid: context.sourceRid,
      correlationId: context.correlationId,
      flowId: inboundFlow?.flowId,
      flowOrigin: inboundFlow?.flowOrigin,
      messageSize: envelope.payload.byteLength
    });
    const replyState = { submitted: false };
    try {
      const dispatch = () =>
        runWithFlow(inboundFlow, async () => {
          if (relocationAdmission === undefined) {
            await this.ensureInstanceApplicationActivation(meshName, spotId);
            // Keep this check and entry to the serial executor in the same synchronous turn.
            const mailbox = record.statefulMailboxRecord;
            if (mailbox?.sourcePreparationOwner?.followSelectedSpot(mailbox) === true) return;
          }
          if (record.kind === ReceiveKind.SpotSend) {
            await this.routedSpotPackets.sendEncoded(spotId, packetName, decodePayload, context);
            return;
          }
          if (record.kind !== ReceiveKind.SpotRequest) {
            throw new ZLinkConfigurationException(
              `Unsupported MeshNode Spot record kind '${record.kind}'.`
            );
          }
          await this.routedSpotPackets.requestEncoded(
            spotId,
            packetName,
            decodePayload,
            context,
            (reply) => encodeChannelReplyParts(envelope.header, reply, codecs),
            (encoded) => {
              replyState.submitted = true;
              requireMeshSpotReply(record.reply(encoded));
            }
          );
        });
      await (admit === undefined
        ? dispatch()
        : admit(
            dispatch,
            relocationAdmission !== undefined && record.kind === ReceiveKind.SpotSend
              ? async (error) => {
                  if (!(await relocationAdmission.confirmed)) return;
                  reportSpotPacketFailure(
                    this.options.dispatchErrors,
                    {
                      surface: ZLinkDispatchErrorSurface.SpotRoute,
                      messageKind: ZLinkDispatchMessageKind.Send,
                      action: ZLinkDispatchErrorAction.Drop,
                      packetName,
                      channelName: context.channelName,
                      spotId: String(spotId),
                      sourceRid: context.sourceRid,
                      correlationId: context.correlationId,
                      flowId: context.inboundFlow?.flowId,
                      flowOrigin: context.inboundFlow?.flowOrigin
                    },
                    error
                  );
                }
              : undefined
          ));
    } catch (error) {
      if (replyState.submitted) throw error;
      if (record.kind !== ReceiveKind.SpotRequest) {
        // The confirmation or the serial turn already reported this send.
        if (relocationAdmission !== undefined) return;
        throw error;
      }
      if (relocationAdmission !== undefined && !(await relocationAdmission.confirmed)) return;
      requireMeshSpotReply(
        writeApplicationJobErrorReply(() =>
          record.reply(encodeChannelErrorReplyParts(envelope.header, error))
        )
      );
    }
  }

  private async ensureInstanceApplicationActivation(
    meshName: string,
    spotId: RoutingId
  ): Promise<void> {
    let target = this.options.instanceSpotApplicationTargetProvider?.(meshName, spotId);
    if (target === undefined) return;
    for (;;) {
      const current = this.resolveApplicationActivation(spotId, meshName);
      if (
        current !== undefined &&
        current.objectGeneration === target.objectGeneration &&
        current.spotType === this.requireInstanceFactory(meshName, target.stableType)
      )
        return;
      await this.materializeInstance(meshName, target.stableType, spotId, target.objectGeneration);
      const latest = this.options.instanceSpotApplicationTargetProvider?.(meshName, spotId);
      if (latest === undefined) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          `Instance Spot target '${String(spotId)}' no longer has a Ready application target.`
        );
      }
      if (latest.objectGeneration === target.objectGeneration) return;
      target = latest;
    }
  }

  async dispatchMeshInstance(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    admit?: ZLinkMeshDispatchAdmission
  ): Promise<void> {
    const relocationAdmission = record.spotTargetAdmission;
    const spotId = owner.spotId as unknown as RoutingId | null;
    if (spotId === null) {
      throw new ZLinkConfigurationException(
        'MeshNode Instance Spot record is missing the owner Spot RID.'
      );
    }
    const envelope = decodeChannelEnvelope(
      record.parts,
      undefined,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    const inboundFlow = createInboundFlow(
      envelope.header.flowId,
      envelope.header.flowOrigin,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined
    );
    await runWithFlow(inboundFlow, async () => {
      const request = record.operationKind === OperationKind.InstanceSpotRequest;
      this.traceInstanceMessage(
        ZLinkMessageFlowOutcome.Received,
        meshName,
        spotId,
        record,
        envelope,
        'activating'
      );
      try {
        const dispatch = async () => {
          if (relocationAdmission === undefined)
            await this.ensureInstanceApplicationActivation(meshName, spotId);
          const activation =
            relocationAdmission?.activation ?? this.resolveApplicationActivation(spotId, meshName);
          if (activation === undefined || activation.domain.kind !== 'instance') {
            throw new ZLinkConfigurationException(
              `MeshNode Instance Spot target '${String(spotId)}' is not active.`
            );
          }
          const target =
            relocationAdmission === undefined
              ? this.options.instanceSpotApplicationTargetProvider?.(meshName, spotId)
              : undefined;
          if (
            target !== undefined &&
            activation.domain.objectGeneration !== target.objectGeneration
          ) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
              `Instance Spot target '${String(spotId)}' application generation is stale.`
            );
          }
          const codecs =
            this.options.messageSerializers === undefined
              ? undefined
              : { serializers: this.options.messageSerializers };
          const decodePayload = (messageType?: Type) =>
            decodeChannelPayload(envelope, codecs, messageType);
          const context = {
            channelName: envelope.header.channelName,
            contentType: envelope.header.contentType,
            awaitFirstHandlerTurn: record.kind === ReceiveKind.InstanceSpotActivation,
            activationRecord: record,
            relocationAdmission,
            requestDeadline: heldRequestDeadline(
              envelope.header.deadline,
              record.receivedAt ?? record.statefulMailboxRecord?.receivedAt
            ),
            onOneWayError:
              this.options.dispatchErrors?.captureEnabled() === true
                ? (error: unknown) =>
                    this.reportInstanceDispatchFailure(
                      meshName,
                      spotId,
                      record,
                      envelope,
                      false,
                      error
                    )
                : undefined
          };
          // Spot messaging §7 step 3: an Instance intent request that reaches an
          // incarnation whose Close ended admission is refused before admission
          // with the owner fence terminal, so its caller re-reads authority.
          const instanceIntent =
            record.activationRecord?.activation === 'missing' ||
            (record.activationRecord?.activation === 'ready' &&
              record.activationRecord.instanceIntent);
          const refusal = activation.serial.applicationAdmissionRefusal(instanceIntent === true);
          if (request && refusal !== undefined && record.replyFailure !== undefined) {
            this.reportInstanceDispatchFailure(
              meshName,
              spotId,
              record,
              envelope,
              request,
              refusal
            );
            const terminal = internalFrameworkWireReply(refusal);
            requireMeshSpotReply(
              writeApplicationJobErrorReply(() =>
                record.replyFailure!(terminal.terminalResult, terminal.failureCode)
              )
            );
            return;
          }
          this.traceInstanceMessage(
            ZLinkMessageFlowOutcome.Admitted,
            meshName,
            spotId,
            record,
            envelope,
            'ready',
            target?.stableType
          );
          if (!request) {
            this.traceInstanceMessage(
              ZLinkMessageFlowOutcome.Dispatched,
              meshName,
              spotId,
              record,
              envelope,
              'ready',
              target?.stableType
            );
            await this.routedSpotPackets.sendEncoded(
              spotId,
              envelope.packetName,
              decodePayload,
              context
            );
            this.traceInstanceMessage(
              ZLinkMessageFlowOutcome.Completed,
              meshName,
              spotId,
              record,
              envelope,
              'ready',
              target?.stableType
            );
            return;
          }
          this.traceInstanceMessage(
            ZLinkMessageFlowOutcome.Dispatched,
            meshName,
            spotId,
            record,
            envelope,
            'ready',
            target?.stableType
          );
          const response = await this.routedSpotPackets.requestEncoded(
            spotId,
            envelope.packetName,
            decodePayload,
            context
          );
          requireMeshSpotReply(
            record.reply(encodeChannelReplyParts(envelope.header, response, codecs))
          );
          this.traceInstanceMessage(
            ZLinkMessageFlowOutcome.Replied,
            meshName,
            spotId,
            record,
            envelope,
            'ready',
            target?.stableType
          );
        };
        await (admit === undefined ? dispatch() : admit(dispatch));
      } catch (error) {
        this.reportInstanceDispatchFailure(meshName, spotId, record, envelope, request, error);
        const reason = dispatchReasonFromError(error);
        if (!request) {
          this.traceInstanceMessage(
            ZLinkMessageFlowOutcome.Dropped,
            meshName,
            spotId,
            record,
            envelope,
            'closing',
            undefined,
            reason
          );
          return;
        }

        requireMeshSpotReply(
          writeApplicationJobErrorReply(() =>
            record.reply(encodeChannelErrorReplyParts(envelope.header, error))
          )
        );
      }
    });
  }

  private reportInstanceDispatchFailure(
    meshName: string,
    spotId: RoutingId,
    record: ReceiveRecord,
    envelope: ReturnType<typeof decodeChannelEnvelope>,
    request: boolean,
    error: unknown
  ): void {
    const reporter = this.options.dispatchErrors;
    if (reporter?.captureEnabled() !== true) return;
    reporter.report({
      surface: ZLinkDispatchErrorSurface.InstanceSpot,
      messageKind: request ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
      packetName: envelope.packetName,
      channelName: envelope.header.channelName,
      meshName,
      correlationId: envelope.header.correlationId ?? undefined,
      sourceRid: record.sourceNodeRid === null ? undefined : String(record.sourceNodeRid),
      spotId: String(spotId),
      instanceSpotType: this.options.instanceSpotApplicationTargetProvider?.(meshName, spotId)
        ?.stableType,
      activationState: 'closing',
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin,
      reason: dispatchReasonFromError(error),
      action: request ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
      error
    });
  }

  private traceInstanceMessage(
    outcome: ZLinkMessageFlowOutcome,
    meshName: string,
    spotId: RoutingId,
    record: ReceiveRecord,
    envelope: ReturnType<typeof decodeChannelEnvelope>,
    activationState: 'activating' | 'ready' | 'closing',
    instanceSpotType?: string,
    errorReason?: ZLinkDispatchErrorReason
  ): void {
    const flow = flowIfEnabled(
      this.options.dispatchErrors?.flow,
      outcome,
      undefined,
      envelope.header.flowId
    );
    if (flow === undefined) return;
    flow.trace({
      outcome,
      surface: ZLinkDispatchErrorSurface.InstanceSpot,
      messageKind:
        record.operationKind === OperationKind.InstanceSpotRequest
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.Send,
      packetName: envelope.packetName,
      channelName: envelope.header.channelName,
      meshName,
      correlationId: envelope.header.correlationId ?? undefined,
      sourceRid: record.sourceNodeRid === null ? undefined : String(record.sourceNodeRid),
      spotId: String(spotId),
      instanceSpotType,
      activationState,
      flowId: envelope.header.flowId,
      flowOrigin: envelope.header.flowOrigin,
      errorReason
    });
  }

  async dispatchMeshActor(
    origin: ApplicationJobOrigin,
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    admit?: ZLinkMeshDispatchAdmission
  ): Promise<void> {
    const spotId = owner.spotId as unknown as RoutingId | null;
    const targetsEntrySpot = spotId === null || isEntrySpot(this.options, meshName, spotId);
    const actor = owner.actor;
    if (actor === null) {
      throw new ZLinkConfigurationException('MeshNode Actor record is missing its Actor owner.');
    }
    const request = record.kind === ReceiveKind.ActorRequest;
    const nativeTarget = record.messageFollowOrigin?.target;
    const ingressActor = nativeTarget?.actor ?? actor;
    const dispatchOwner =
      nativeTarget === undefined
        ? this.options.actorDispatchOwnerResolver?.(actor.actorId)
        : undefined;
    const resolvedActorRef: ActorRef =
      dispatchOwner?.nativeActorRef === undefined
        ? {
            actorId: ingressActor.actorId,
            objectGeneration: ingressActor.generation,
            meshName,
            nodeRid: ingressActor.nodeRid
          }
        : toFrameworkActorRef(dispatchOwner.nativeActorRef, dispatchOwner.meshName);
    const responseActorRef =
      record.sourceBindingGeneration > 0n
        ? ({
            ...resolvedActorRef,
            bindingGeneration: record.sourceBindingGeneration
          } as ActorRef)
        : resolvedActorRef;
    const ownerActorRef = responseActorRef;
    const requestTerminalState = { prepared: false, replyAttempted: false };
    const requestTerminal = request
      ? Object.assign(
          (response: unknown, preparedReply?: unknown) => {
            const encoded =
              preparedReply === undefined
                ? this.encodeMeshActorReply(
                    record.parts[0].data(),
                    ZLinkStreamMessageKind.Response,
                    response
                  )
                : (preparedReply as readonly Buffer[]);
            requestTerminalState.replyAttempted = true;
            requireMeshSpotReply(record.reply(encoded));
          },
          {
            prepare: (response: unknown): readonly Buffer[] => {
              const encoded = this.encodeMeshActorReply(
                record.parts[0].data(),
                ZLinkStreamMessageKind.Response,
                response
              );
              requestTerminalState.prepared = true;
              return encoded;
            }
          }
        )
      : undefined;
    try {
      const dispatch = async () => {
        const response = targetsEntrySpot
          ? await this.options.dispatchEntryActorDelivery?.({
              origin,
              actorId: actor.actorId,
              parts: record.parts,
              returnResponse: request,
              fallbackActorRef: ownerActorRef,
              requestTerminal,
              messageFollowOrigin: record.messageFollowOrigin
            })
          : await this.dispatchMeshActorPacket(
              origin,
              meshName,
              spotId,
              actor.actorId,
              record.parts,
              request,
              ownerActorRef,
              requestTerminal,
              record.messageFollowOrigin
            );
        if (targetsEntrySpot && this.options.dispatchEntryActorDelivery === undefined) {
          throw new ZLinkConfigurationException(
            'MeshNode Entry Spot Actor dispatch is not configured.'
          );
        }
        if (response === RELOCATED_REQUEST_OWNED_BY_REQUESTER) return;
        if (request && !requestTerminalState.replyAttempted) {
          const encoded = this.encodeMeshActorReply(
            record.parts[0].data(),
            ZLinkStreamMessageKind.Response,
            response
          );
          requestTerminalState.replyAttempted = true;
          requireMeshSpotReply(record.reply(encoded));
        }
      };
      await (admit === undefined ? dispatch() : admit(dispatch));
    } catch (error) {
      if (!request) {
        throw error;
      }
      if (requestTerminalState.prepared || requestTerminalState.replyAttempted) {
        throw error;
      }
      const failure = actorRelayFailure(error);
      writeApplicationJobErrorReply(() => {
        if (failure !== undefined && record.replyFailure !== undefined) {
          requestTerminalState.replyAttempted = true;
          requireMeshSpotReply(record.replyFailure(failure.terminalResult, failure.failureCode));
          return;
        }
        const encoded = this.encodeMeshActorReply(
          record.parts[0].data(),
          ZLinkStreamMessageKind.Error,
          boundSessionErrorPayload(error)
        );
        requestTerminalState.replyAttempted = true;
        requireMeshSpotReply(record.reply(encoded));
      });
    }
  }

  async dispatchMeshActorJoin(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord
  ): Promise<void> {
    const spotId = owner.spotId as unknown as RoutingId | null;
    const replyState = { targetCommitPublished: false };
    try {
      const transferRequest =
        record.parts.length === 0 ? undefined : decodeFormalRemoteTransferRequest(record.parts[0]!);
      const dispatchJoin = async (): Promise<void> => {
        const applicationClaim =
          transferRequest === undefined
            ? this.options.admission?.claim(meshName, 'Actor join dispatch')
            : undefined;
        try {
          await this.dispatchMeshActorJoinCore(
            meshName,
            owner,
            record,
            replyState,
            transferRequest
          );
        } finally {
          applicationClaim?.close();
        }
      };
      const dispatch = async (): Promise<void> => {
        const canonical =
          record.kindData?.kind === 'actorControl' &&
          record.kindData.canonicalActorJoin !== undefined;
        const activation = canonical
          ? this.requireActorJoinTarget(meshName, spotId)
          : spotId === null
            ? undefined
            : this.activations.resolve(meshName, spotId);
        if (activation?.domain.kind === 'user') {
          await activation.serial.executeLifecycleOperation(dispatchJoin);
          return;
        }
        await dispatchJoin();
      };
      const isRemoteAbort = transferRequest?.phase === REMOTE_ACTOR_JOIN_ABORT;
      if (this.options.admission !== undefined && !isRemoteAbort) {
        await this.options.admission.runMembershipOperation('Remote Actor join', dispatch);
        return;
      }
      await dispatch();
    } catch (error) {
      if (replyState.targetCommitPublished || record.replyFailure === undefined) throw error;
      const failure =
        error instanceof ZLinkFrameworkException
          ? error
          : createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestFailed,
              'Actor Join target admission failed.',
              error
            );
      const terminal = internalFrameworkWireReply(failure);
      requireMeshSpotReply(record.replyFailure(terminal.terminalResult, terminal.failureCode));
    }
  }

  async dispatchMeshActorJoinCore(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    replyState: { targetCommitPublished: boolean },
    transferRequest: ZLinkFormalRemoteTransferRequest | undefined
  ): Promise<void> {
    const spotId = owner.spotId as unknown as RoutingId | null;
    const control = record.kindData;
    if (control?.kind !== 'actorControl') {
      throw new ZLinkConfigurationException(
        'MeshNode Actor join record is missing lifecycle identity data.'
      );
    }
    const actorId = control.currentActor?.actorId;
    if (spotId === null || actorId === undefined) {
      throw new ZLinkConfigurationException(
        'MeshNode Actor join record is missing its Spot or Actor owner.'
      );
    }
    let requestContentType = record.contentType ?? JSON_CONTENT_TYPE;
    const targetsEntrySpot = isEntrySpot(this.options, meshName, spotId);
    const activation = this.activations.resolve(meshName, spotId);
    const remoteJoinPhase = transferRequest?.phase;
    const isRemoteAdmission = remoteJoinPhase === REMOTE_ACTOR_JOIN_ADMISSION;
    const isRemoteAbort = remoteJoinPhase === REMOTE_ACTOR_JOIN_ABORT;
    let admissionRecord =
      transferRequest !== undefined
        ? this.formalRemoteActorAdmissions.get(transferRequest.transferId)
        : undefined;
    let canonicalAdmissionCreated = false;
    let canonicalActorType: string | undefined;
    if (control.canonicalActorJoin !== undefined) {
      const resolver = this.options.canonicalActorJoinResolver;
      if (resolver === undefined) {
        throw new ZLinkConfigurationException(
          'Canonical Actor Join dispatch requires the Location Store admission resolver.'
        );
      }
      const rawActorRef = control.previousActor ?? control.currentActor;
      const rawRequest = record.parts[0]!;
      if (rawActorRef === null) {
        throw new ZLinkConfigurationException(
          `Actor '${actorId}' canonical admission is missing its ActorRef or request.`
        );
      }
      const actorRef = toFrameworkRemoteAdmissionActorRef(rawActorRef, meshName);
      const provisional = this.formalRemoteActorAdmissions.beginProvisional({
        actorId,
        actorRef,
        spotId,
        targetSpotGeneration: control.currentSpotGeneration,
        expectedMembershipEpoch: control.currentMembershipEpoch,
        requestFingerprint: rawRequest.data().toString('base64'),
        transferId: control.canonicalActorJoin.handoffId,
        sourceActorNodeRid: control.canonicalActorJoin.actorNodeRid as RoutingId
      });
      admissionRecord = provisional.record;
      canonicalAdmissionCreated = provisional.created;
      try {
        releaseApplicationJobPermitBeforeHandler();
        canonicalActorType = (await resolver({ actorId, ...control.canonicalActorJoin })).actorType;
      } catch (error) {
        this.formalRemoteActorAdmissions.fail(control.canonicalActorJoin.handoffId, error);
        throw error;
      }
    }
    const resolvedActor = this.options.actorResolver?.(actorId);
    const lifecycleActor = targetsEntrySpot
      ? this.options.actorLifecycleResolver?.(actorId)
      : undefined;
    let actor = resolvedActor;
    if (actor === undefined && targetsEntrySpot) {
      // An actor returning from a User Spot can still be marked as moving
      // while the source-side relocation fence is being completed. Entry Spot
      // admission must resolve that lifecycle object so the accepted Core
      // reply can commit the return transaction.
      actor = lifecycleActor;
    }
    if (actor === undefined && admissionRecord?.actor !== undefined) {
      actor = admissionRecord.actor;
    }
    let callbackRequest: Message | undefined =
      record.parts.length === 0 ? undefined : record.parts[0]!;
    let ownedCallbackRequest: Message | undefined;
    let reply: Message | undefined;
    let deferredJoinCompletion: ZLinkDeferredJoinCompletion | undefined;
    let admissionOutcome: ZLinkFormalRemoteActorAdmissionResult | undefined;
    let accepted = false;
    const actorJoinIsCurrent = (): boolean =>
      (activation === undefined || this.activations.resolve(meshName, spotId!) === activation) &&
      (record.deadlineUnixMs === undefined || record.deadlineUnixMs > BigInt(Date.now())) &&
      (record.isPending?.() ?? true);
    const abandonStaleAdmission = (): void => {
      if (isRemoteAdmission && transferRequest !== undefined) {
        this.formalRemoteActorAdmissions.abort(transferRequest.transferId);
      } else if (control.canonicalActorJoin !== undefined) {
        this.formalRemoteActorAdmissions.abort(control.canonicalActorJoin.handoffId);
      }
    };
    try {
      if (!isRemoteAbort && !actorJoinIsCurrent()) {
        abandonStaleAdmission();
        return;
      }
      if (isRemoteAbort) {
        if (transferRequest !== undefined) {
          this.formalRemoteActorAdmissions.abort(transferRequest.transferId);
        }
        requireMeshSpotReply(record.replyActorJoin(1, []));
        return;
      }
      if (transferRequest !== undefined) {
        ownedCallbackRequest = RuntimeMessage.from(Buffer.from(transferRequest.request, 'base64'));
        callbackRequest = ownedCallbackRequest;
      } else if (callbackRequest !== undefined) {
        ownedCallbackRequest = RuntimeMessage.from(callbackRequest.data());
        callbackRequest = ownedCallbackRequest;
      }
      if (control.canonicalActorJoin !== undefined) {
        if (callbackRequest === undefined) {
          throw new ZLinkConfigurationException(
            `Actor '${actorId}' canonical admission could not resolve its request.`
          );
        }
        const actorType = canonicalActorType;
        if (actorType === undefined) {
          throw new ZLinkConfigurationException(
            `Actor '${actorId}' canonical admission has no Store-resolved Actor type.`
          );
        }
        const actorRef = toFrameworkRemoteAdmissionActorRef(
          control.previousActor ?? control.currentActor!,
          meshName
        );
        admissionRecord = this.formalRemoteActorAdmissions.finalizeProvisional(
          control.canonicalActorJoin.handoffId,
          {
            actorId,
            actorType,
            actorRef,
            spotId,
            targetSpotGeneration: control.currentSpotGeneration,
            expectedMembershipEpoch: control.currentMembershipEpoch,
            requestFingerprint: callbackRequest.data().toString('base64'),
            transferId: control.canonicalActorJoin.handoffId,
            sourceActorNodeRid: control.canonicalActorJoin.actorNodeRid as RoutingId
          }
        );
        if (canonicalAdmissionCreated) {
          if (targetsEntrySpot) {
            admissionOutcome = {
              accepted: true,
              actorRef
            };
          } else {
            const response: ZLinkSpotActorJoinResult = await activation!.serial.execute(async () =>
              activation!.spot.onActorJoin(
                actorRef.actorId,
                wrapFrameworkPayloadMessage(
                  callbackRequest!,
                  this.options.messageSerializers,
                  requestContentType
                )
              )
            );
            let encodedReply: Message | undefined;
            try {
              encodedReply =
                response.reply === undefined
                  ? undefined
                  : encodeFrameworkPayloadMessage(response.reply, this.options.messageSerializers);
              admissionOutcome = {
                accepted: response.accepted,
                actorRef,
                ...(encodedReply === undefined
                  ? {}
                  : {
                      reply: Buffer.from(encodedReply.data()),
                      replyContentType: frameworkPayloadContentType(encodedReply)
                    })
              };
            } finally {
              encodedReply?.close();
            }
          }
          if (!actorJoinIsCurrent()) {
            abandonStaleAdmission();
            return;
          }
          this.formalRemoteActorAdmissions.complete(
            control.canonicalActorJoin.handoffId,
            admissionOutcome
          );
        }
        admissionOutcome = admissionRecord.result ?? (await admissionRecord.resultTask);
        if ('error' in admissionOutcome) throw admissionOutcome.error;
        accepted = admissionOutcome.accepted;
        reply =
          admissionOutcome.reply === undefined
            ? undefined
            : RuntimeMessage.from(admissionOutcome.reply);
      }
      if (isRemoteAdmission && transferRequest !== undefined) {
        const rawActorRef = transferRequest.actorRef ?? control.currentActor ?? undefined;
        if (rawActorRef === undefined) {
          throw new ZLinkConfigurationException(`Actor '${actorId}' join record has no ActorRef.`);
        }
        const actorRef = toFrameworkRemoteAdmissionActorRef(rawActorRef, meshName);
        const admission = this.formalRemoteActorAdmissions.begin({
          actorId,
          actorType: transferRequest.actorType,
          actorRef,
          spotId,
          targetSpotGeneration: control.currentSpotGeneration,
          expectedMembershipEpoch: transferRequest.expectedMembershipEpoch,
          requestFingerprint: transferRequest.request,
          transferId: transferRequest.transferId,
          completionOperationId: transferRequest.completionOperationId,
          sourceSpotId: transferRequest.sourceSpotId
        });
        admissionRecord = admission.record;
        if (admission.created) {
          try {
            if (targetsEntrySpot) {
              if (
                this.options.dispatchEntryActorJoin !== undefined &&
                transferRequest.completionOperationId !== undefined &&
                this.options.actorTransferRuntime !== undefined
              ) {
                deferredJoinCompletion =
                  this.options.actorTransferRuntime.prepareDeferredJoinAccepted(
                    actorId,
                    transferRequest.completionOperationId,
                    actorRef,
                    Buffer.alloc(0)
                  );
              }
              admissionOutcome = {
                accepted: this.options.dispatchEntryActorJoin !== undefined,
                actorRef,
                ...(deferredJoinCompletion === undefined ? {} : { deferredJoinCompletion })
              };
            } else if (activation === undefined) {
              admissionOutcome = { accepted: false, actorRef };
            } else {
              if (!actorJoinIsCurrent()) {
                abandonStaleAdmission();
                return;
              }
              const response: ZLinkSpotActorJoinResult = await activation.serial.execute(async () =>
                activation.spot.onActorJoin(
                  actorRef.actorId,
                  wrapFrameworkPayloadMessage(
                    ownedCallbackRequest!,
                    this.options.messageSerializers,
                    transferRequest.requestContentType
                  )
                )
              );
              let encodedReply: Message | undefined;
              try {
                encodedReply =
                  response.reply === undefined
                    ? undefined
                    : encodeFrameworkPayloadMessage(
                        response.reply,
                        this.options.messageSerializers
                      );
                if (
                  response.accepted &&
                  transferRequest.completionOperationId !== undefined &&
                  this.options.actorTransferRuntime !== undefined
                ) {
                  deferredJoinCompletion =
                    this.options.actorTransferRuntime.prepareDeferredJoinAccepted(
                      actorId,
                      transferRequest.completionOperationId,
                      actorRef,
                      encodedReply?.data() ?? Buffer.alloc(0),
                      encodedReply === undefined
                        ? undefined
                        : frameworkPayloadContentType(encodedReply)
                    );
                  this.options.runtimeEventPublisher?.publish({
                    sourceName: 'zlink.framework.actor-handoff',
                    timestamp: new Date(),
                    marker: 'deferred_completion_staged',
                    actorId
                  });
                }
                admissionOutcome = {
                  accepted: response.accepted,
                  actorRef,
                  ...(deferredJoinCompletion === undefined ? {} : { deferredJoinCompletion }),
                  ...(encodedReply === undefined
                    ? {}
                    : {
                        reply: Buffer.from(encodedReply.data()),
                        replyContentType: frameworkPayloadContentType(encodedReply)
                      })
                };
              } finally {
                encodedReply?.close();
              }
              if (!actorJoinIsCurrent()) {
                abandonStaleAdmission();
                return;
              }
            }
            this.formalRemoteActorAdmissions.complete(transferRequest.transferId, admissionOutcome);
          } catch (error) {
            this.formalRemoteActorAdmissions.fail(transferRequest.transferId, error);
            throw error;
          }
        }
        admissionOutcome = await admissionRecord.resultTask;
        if ('error' in admissionOutcome) {
          throw admissionOutcome.error;
        }
        accepted = admissionOutcome.accepted;
        reply =
          admissionOutcome.reply === undefined
            ? undefined
            : RuntimeMessage.from(admissionOutcome.reply);
      }
      if (!isRemoteAdmission && control.canonicalActorJoin === undefined) {
        if (targetsEntrySpot) {
          accepted = actor !== undefined;
        } else if (
          activation !== undefined &&
          callbackRequest !== undefined &&
          actor !== undefined
        ) {
          if (!actorJoinIsCurrent()) return;
          const request = callbackRequest;
          const response: ZLinkSpotActorJoinResult = await activation.serial.execute(async () =>
            activation.spot.onActorJoin(
              actorId,
              wrapFrameworkPayloadMessage(
                request,
                this.options.messageSerializers,
                requestContentType
              )
            )
          );
          if (!actorJoinIsCurrent()) return;
          accepted = response.accepted;
          reply =
            response.reply === undefined
              ? undefined
              : encodeFrameworkPayloadMessage(response.reply, this.options.messageSerializers);
        }
      }
      const replyActorJoin = (): boolean => {
        if (!actorJoinIsCurrent()) return false;
        const joinReplyResult = record.replyActorJoin(
          accepted ? 0 : 1,
          reply === undefined ? [] : [reply.data()],
          undefined,
          admissionOutcome === undefined || 'error' in admissionOutcome
            ? undefined
            : admissionOutcome.replyContentType
        );
        if (accepted && !isRemoteAdmission && joinReplyResult === SubmitResult.Ok) {
          // Core commits the target membership while it accepts this reply.
          // A later callback failure cannot send a second wire reply.
          replyState.targetCommitPublished = true;
        }
        requireMeshSpotReply(joinReplyResult);
        return true;
      };
      if (control.canonicalActorJoin !== undefined) {
        replyActorJoin();
        return;
      }
      if (accepted && targetsEntrySpot && actor !== undefined) {
        // Core commits membership when it accepts the reply.
        if (!replyActorJoin()) return;
        await this.options.dispatchEntryActorJoin?.(meshName, actor);
      } else {
        replyActorJoin();
      }
    } catch (error) {
      if (control.canonicalActorJoin !== undefined) {
        this.formalRemoteActorAdmissions.fail(control.canonicalActorJoin.handoffId, error);
      }
      throw error;
    } finally {
      ownedCallbackRequest?.close();
      reply?.close();
    }
  }

  async dispatchMeshSpotControl(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord
  ): Promise<void> {
    const spotId = owner.spotId as unknown as RoutingId | null;
    const activation = spotId === null ? undefined : this.activations.resolve(meshName, spotId);
    if (activation?.domain.kind === 'user') {
      const control = record.kindData;
      if (
        control?.kind === 'actorControl' &&
        control.lifecycleKind === ActorLifecycleKind.Disconnected
      ) {
        const actorId = control.currentActor?.actorId;
        if (actorId === undefined) return;
        await activation.serial.executeDeparture(() => {
          const actor =
            activation.resolveJoinedActor(actorId) ??
            this.options.actorLifecycleResolver?.(actorId) ??
            this.options.actorResolver?.(actorId);
          if (actor !== undefined) return activation.spot.onDisconnectActor?.(actor);
        });
        return;
      }
      await activation.serial.executeLifecycleOperation(() =>
        this.dispatchMeshSpotControlCore(meshName, owner, record)
      );
      return;
    }
    await this.dispatchMeshSpotControlCore(meshName, owner, record);
  }

  private async dispatchMeshSpotControlCore(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord
  ): Promise<void> {
    const spotId = owner.spotId as unknown as RoutingId | null;
    const control = record.kindData;
    if (control?.kind !== 'actorControl') {
      throw new ZLinkConfigurationException(
        'MeshNode Spot control record is missing actor lifecycle data.'
      );
    }
    const actorRef =
      control.lifecycleKind === ActorLifecycleKind.Left
        ? control.previousActor
        : control.currentActor;
    const actorId = actorRef?.actorId;
    const sourceActivation =
      actorId === undefined || spotId === null
        ? undefined
        : this.activations.resolve(meshName, spotId);
    const sourceJoinedActor =
      actorId === undefined ? undefined : sourceActivation?.resolveJoinedActor(actorId);
    const actor =
      actorId === undefined
        ? undefined
        : (sourceJoinedActor ??
          this.options.actorLifecycleResolver?.(actorId) ??
          this.options.actorResolver?.(actorId));
    if (actor === undefined) {
      return;
    }
    if (
      control.lifecycleKind === ActorLifecycleKind.Left &&
      (spotId === null || isEntrySpot(this.options, meshName, spotId))
    ) {
      const callback = async () => {
        await this.options.entrySpotCallbacks?.onLeaveActor(
          actor,
          undefined,
          actorRef as unknown as ActorRef,
          control.previousMembershipEpoch
        );
      };
      await callback();
      return;
    }
    if (spotId === null) {
      return;
    }
    const activation = this.activations.resolve(meshName, spotId);
    if (activation === undefined) {
      return;
    }
    await activation.serial.execute(async () => {
      if (control.lifecycleKind === ActorLifecycleKind.Joined) {
        if (control.currentActor !== null) {
          this.options.actorTransferRuntime?.bindRoutedActorRef(
            actor,
            control.currentActor as unknown as ActorRef
          );
        }
        this.options.actorTransferRuntime?.commitRoutedActor(actor, spotId, activation.spot);
        await this.options.actorTransferRuntime?.claimRoutedActorLocation(actor, spotId, meshName, {
          spotGeneration: control.currentSpotGeneration,
          membershipEpoch: control.currentMembershipEpoch
        });
        activation.commitActorJoin(actor);
        await activation.spot.onJoinedActor(actor);
        await this.options.actorTransferRuntime?.publishRoutedActorOwnership(actor, undefined);
        await this.options.actorTransferRuntime?.openRoutedActorSession(actor);
        return;
      }
      if (control.lifecycleKind === ActorLifecycleKind.Left) {
        if (this.options.actorTransferRuntime === undefined) {
          await activation.spot.onLeaveActor(actor);
        } else {
          // Spot.Context.leaveActor can run the source callback before the
          // native Entry join is submitted. In that path the membership is
          // already committed away, so a later Core LEFT control must not
          // execute the same callback twice.
          if (sourceJoinedActor === undefined) {
            return;
          }
          await activation.spot.onLeaveActor(actor);
        }
        activation.commitActorDeparture(actor.context.actorId);
        return;
      }
      if (control.lifecycleKind === ActorLifecycleKind.Disconnected) {
        await activation.spot.onDisconnectActor?.(actor);
      }
    });
  }

  async finalizeActorJoinRelocation(
    meshName: string,
    relocationId: string,
    actor: ZLinkActor,
    actorRef: ActorRef,
    submitSourceLeave: ((sourceNodeRid: RoutingId) => Promise<void>) | undefined,
    signal?: AbortSignal,
    beforeJoinCompletion?: () => Promise<void>
  ): Promise<boolean> {
    throwIfAborted(signal);
    const admission = this.formalRemoteActorAdmissions.get(relocationId);
    if (admission === undefined) return false;
    if (admission.admission.actorId !== actor.context.actorId) {
      throw new Error(`Actor Join relocation '${relocationId}' changed its admitted Actor.`);
    }
    const outcome = admission.result ?? (await admission.resultTask);
    if ('error' in outcome) throw outcome.error;
    if (!outcome.accepted || (admission.state !== 'admitted' && admission.state !== 'restoring')) {
      throw new Error(`Actor Join relocation '${relocationId}' has no accepted admission.`);
    }
    if (submitSourceLeave === undefined) {
      throw new Error(`Actor '${actor.context.actorId}' Join has no previous membership.`);
    }
    const targetsEntry = isEntrySpot(this.options, meshName, admission.admission.spotId);
    const activation = targetsEntry
      ? undefined
      : this.activations.resolve(meshName, admission.admission.spotId);
    if (!targetsEntry && activation === undefined) {
      throw new Error(`Actor Join relocation '${relocationId}' target Spot is not active.`);
    }
    const actorId = actor.context.actorId;
    const onJoinedFailure = (error: unknown) =>
      reportActorJoinCallbackFailure(this.options, meshName, actorId, 'OnJoinedActor', error);
    if (activation === undefined) {
      await this.options.dispatchEntryActorJoin?.(meshName, actor, [], onJoinedFailure);
    } else {
      const runJoined = async () => {
        try {
          await activation.spot.onJoinedActor(actor);
        } catch (error) {
          onJoinedFailure(error);
        }
      };
      await activation.serial.executeLifecycleOperation(() =>
        activation.serial.execute(() => activation.runJoinedActor(actorId, runJoined))
      );
    }
    try {
      await submitSourceLeave(admission.admission.actorRef.nodeRid);
    } catch (error) {
      this.options.closeErrorSink?.reportRuntimeTaskException(
        `actor Join source leave ${actorId}`,
        error
      );
    }
    await beforeJoinCompletion?.();
    if (outcome.deferredJoinCompletion !== undefined) {
      await this.options.actorTransferRuntime?.deliverDeferredJoinCompletion(
        outcome.deferredJoinCompletion,
        actor,
        actorRef,
        (operation) =>
          this.executeActorTurn(meshName, actor.context.spotId, actorId, operation, (error) =>
            reportActorJoinCallbackFailure(
              this.options,
              meshName,
              actorId,
              'OnJoinCompleted',
              error
            )
          ),
        signal
      );
    }
    this.formalRemoteActorAdmissions.markCommitted(relocationId, actor);
    return true;
  }

  routeActorJoinIngress(
    meshName: string,
    ...[origin, message, parts, reply, reject, prepareSource]: Parameters<
      import('../foundation/service-stateful-runtime').ZLinkActorJoinIngressRouter
    >
  ): boolean {
    if (parts.length < 2) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.ProtocolError,
        'Actor ingress requires a header and body.'
      );
    }
    const [header, payload] = parts;
    const { actorId, generation, nodeRid } = message.target.actor;
    const prepare = (response: unknown) =>
      this.encodeMeshActorReply(header, ZLinkStreamMessageKind.Response, response);
    let submitted = false;
    const requestTerminal =
      reply === undefined
        ? undefined
        : Object.assign(
            (response: unknown, prepared?: unknown) => {
              reply(prepared === undefined ? prepare(response) : (prepared as readonly Buffer[]));
              submitted = true;
            },
            { prepare }
          );
    return (
      this.formalRemoteActorAdmissions.routeIngress(actorId, generation, {
        origin,
        header,
        payload,
        returnResponse: reply !== undefined,
        fallbackActorRef: { actorId, objectGeneration: generation, nodeRid, meshName },
        requestTerminal,
        messageFollowOrigin: message,
        preparation: { prepare: prepareSource, cancel() {} },
        resolve: (response) => {
          if (!submitted && response !== RELOCATED_REQUEST_OWNED_BY_REQUESTER) {
            requestTerminal?.(response);
          }
        },
        reject: (error) => {
          if (!submitted) reject(error);
        }
      }) === 'parked'
    );
  }

  /** @internal Resolves the local target of canonical Join admission and Restore. */
  requireActorJoinTarget(
    meshName: string,
    spotId: RoutingId | null
  ): ZLinkSpotActivation | undefined {
    if (spotId !== null) {
      if (isEntrySpot(this.options, meshName, spotId)) {
        if (this.options.dispatchEntryActorJoin !== undefined) return undefined;
      } else {
        if (this.isSpotClosing(meshName, spotId)) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            `Spot '${String(spotId)}' is closing.`
          );
        }
        const activation = this.activations.resolve(meshName, spotId);
        if (activation !== undefined) return activation;
      }
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RouteNotConnected,
      `Spot '${String(spotId)}' is not active on this node.`
    );
  }

  beginActorJoinRelocation(
    meshName: string,
    spotId: RoutingId,
    relocationId: string,
    receivedAtMs?: number,
    sourceDeadline?: Parameters<ZLinkFormalRemoteActorAdmissionRegistry['beginRestore']>[2]
  ): () => void {
    const admissions = this.formalRemoteActorAdmissions;
    const admission = admissions.beginRestore(relocationId, receivedAtMs, sourceDeadline);
    if (admission === undefined) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Remote actor admission '${relocationId}' is not ready to restore.`
      );
    }
    try {
      this.requireActorJoinTarget(meshName, spotId);
    } catch (error) {
      admissions.finishRestore(relocationId);
      throw error;
    }
    return () => {
      if (admissions.get(relocationId) === admission) admissions.finishRestore(relocationId);
    };
  }

  /** @internal Transfers accepted ingress after the target Actor becomes visible. */
  openActorJoinRelocation(meshName: string, relocationId: string, actor: ZLinkActor): void {
    const admission = this.formalRemoteActorAdmissions.get(relocationId);
    if (admission === undefined) return;
    const spotId = admission.admission.spotId;
    const activation = this.activations.resolve(meshName, spotId);
    if (activation === undefined) {
      if (this.options.dispatchEntryActorDelivery === undefined) return;
      if (!isEntrySpot(this.options, meshName, spotId)) return;
    }
    this.migrateActorJoinPrewarm(activation, actor, relocationId);
  }

  async restoreCanonicalActorJoinRecovery(
    recovery: CanonicalActorJoinRecovery,
    signal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    const admission = this.formalRemoteActorAdmissions.get(recovery.request.handoffId);
    if (admission === undefined) {
      throw new Error(
        `Actor Join recovery '${recovery.request.handoffId}' has no canonical command-28 admission.`
      );
    }
    const outcome = admission.result ?? (await admission.resultTask);
    if (
      'error' in outcome ||
      !outcome.accepted ||
      (admission.state !== 'admitted' && admission.state !== 'restoring')
    ) {
      throw new Error(
        `Actor Join recovery '${recovery.request.handoffId}' has no accepted admission.`
      );
    }
    const admitted = admission.admission;
    if (admitted.sourceActorNodeRid === undefined) {
      throw new Error(
        `Actor Join recovery '${recovery.request.handoffId}' lost its command-28 source route.`
      );
    }
    const admittedNodeBytes = Buffer.from(
      encodeRoutingIdStorageHex(admitted.sourceActorNodeRid),
      'hex'
    );
    if (
      admitted.actorId !== recovery.request.actorId ||
      admitted.actorType !== recovery.request.actorType ||
      admitted.requestFingerprint !== recovery.request.request.toString('base64') ||
      String(admitted.spotId) !== recovery.targetSpotId ||
      admitted.targetSpotGeneration !== recovery.targetSpotGeneration ||
      admitted.actorRef.objectGeneration !== recovery.request.actorGeneration ||
      !admittedNodeBytes.equals(recovery.request.sourceNodeRid)
    ) {
      throw new Error(
        `Actor Join recovery '${recovery.request.handoffId}' changed its command-28 identity.`
      );
    }
    const admittedReply = outcome.reply ?? Buffer.alloc(0);
    if (!admittedReply.equals(recovery.reply)) {
      throw new Error(
        `Actor Join recovery '${recovery.request.handoffId}' changed its admission reply.`
      );
    }
    if (!recovery.completionRequested) return;
    // Command 28 carries a present reply, also an empty one, in one outer framework-multipart
    // part. The accepted target admission still owns the inner typed content
    // type, which the process-local completion keeps for application decode.
    const outerReplyContentType =
      outcome.replyContentType === undefined ? undefined : SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE;
    if (recovery.replyContentType !== outerReplyContentType) {
      throw new Error(
        `Actor Join recovery '${recovery.request.handoffId}' changed its reply content type.`
      );
    }
    const transfer = this.options.actorTransferRuntime;
    if (transfer === undefined) {
      throw new Error('Canonical Actor Join recovery requires the Actor transfer runtime.');
    }
    const deferred = transfer.prepareDeferredJoinAccepted(
      recovery.request.actorId,
      recovery.operationId,
      admitted.actorRef,
      recovery.reply,
      outcome.replyContentType
    );
    this.formalRemoteActorAdmissions.attachDeferredJoinCompletion(
      recovery.request.handoffId,
      deferred
    );
  }

  private encodeMeshActorReply(
    requestHeader: Uint8Array,
    kind: ZLinkStreamMessageKind.Response | ZLinkStreamMessageKind.Error,
    payload: unknown
  ): readonly Buffer[] {
    return encodeActorReply(
      requestHeader,
      kind,
      payload,
      this.options.messageSerializers,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
  }

  private createRequestMessage(request: unknown): ZLinkMessage {
    if (hasRuntimeMessageDecoder(request)) return request;
    const message =
      request === undefined
        ? RuntimeMessage.fromOwned(Buffer.alloc(0))
        : encodeFrameworkPayloadMessage(request, this.options.messageSerializers);
    try {
      return wrapFrameworkPayloadMessage(
        message,
        this.options.messageSerializers,
        frameworkPayloadContentType(message)
      );
    } finally {
      message.close();
    }
  }

  private async createActivation<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    request: ZLinkMessage,
    signal?: AbortSignal,
    authority?: ZLinkNativeSpotAuthority,
    onFactoryStart?: () => void,
    createdInTerm?: number,
    attempt?: ZLinkSpotCreationAttempt
  ): Promise<ZLinkLocalSpotCreateResult> {
    this.requireRegisteredFactory(spotType);
    return await this.activationLifecycle.create(
      meshName,
      spotType,
      spotId,
      request,
      signal,
      authority,
      onFactoryStart,
      createdInTerm,
      attempt
    );
  }

  private requireRegisteredFactory(spotType: Type<ZLinkSpot>): void {
    if (!this.factories.has(spotType)) {
      throw new ZLinkConfigurationException('Spot type is not registered as a spot factory.');
    }
  }

  private async dispatchActorPacket(
    origin: ApplicationJobOrigin,
    activation: ZLinkSpotActivation,
    actorId: string,
    parts: readonly Message[],
    returnResponse = false,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef,
    requestTerminal?: (response: unknown) => Promise<void> | void,
    messageFollowOrigin?: ZLinkMessageFollowOrigin,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation
  ): Promise<unknown> {
    return await this.activationLifecycle.dispatchActorDelivery(
      activation,
      {
        origin,
        actorId,
        parts,
        returnResponse,
        remoteBoundSessionTarget,
        fallbackActorRef,
        requestTerminal,
        messageFollowOrigin
      },
      preparation
    );
  }

  /**
   * Spec 15 §4.2 relocation temporary queue: drains every arrival parked
   * for this exact Actor Join admission attempt since Accepted, in order,
   * dispatching each one for real now that the Actor has cut over locally.
   * {@link ZLinkFormalRemoteActorAdmissionRegistry#completeMigration}
   * synchronously snapshots the parked queue and flips the attempt to
   * `migrated` before this method dispatches anything, so a racing arrival
   * either lands in the snapshot or resolves the Actor directly through
   * ordinary ingress — never both, never neither.
   */
  private migrateActorJoinPrewarm(
    activation: ZLinkSpotActivation | undefined,
    actor: ZLinkActor,
    transferId: string
  ): void {
    const drained = this.formalRemoteActorAdmissions.completeMigration(transferId);
    if (drained.length === 0) return;
    const terminals = drained.map(async (arrival) => {
      const parts = [
        RuntimeMessage.fromOwned(arrival.header),
        RuntimeMessage.fromOwned(arrival.payload)
      ];
      try {
        const delivery: ZLinkActorPacketDelivery = {
          origin: arrival.origin,
          actorId: actor.context.actorId,
          parts,
          returnResponse: arrival.returnResponse,
          remoteBoundSessionTarget: arrival.remoteBoundSessionTarget,
          fallbackActorRef: arrival.fallbackActorRef,
          requestTerminal: arrival.requestTerminal,
          messageFollowOrigin: arrival.messageFollowOrigin
        };
        const response = await (activation === undefined
          ? this.options.dispatchEntryActorDelivery!(delivery, arrival.preparation)
          : this.activationLifecycle.dispatchActorDelivery(
              activation,
              delivery,
              arrival.preparation
            ));
        arrival.resolve(response);
      } catch (error) {
        arrival.reject(error);
      } finally {
        for (const part of parts) part.close();
      }
    });
    // Reserve every retained arrival's FIFO position before ordinary ingress
    // can resume. Handler terminals must not hold the relocation finalize that
    // releases an earlier saved-work prefix.
    this.options.detachedTaskRunner.runDetached(
      `actor Join ingress migration ${actor.context.actorId}`,
      async () => {
        await Promise.all(terminals);
      }
    );
  }

  private async dispatchMeshActorPacket(
    origin: ApplicationJobOrigin,
    meshName: string,
    spotId: RoutingId,
    actorId: string,
    parts: readonly Message[],
    returnResponse: boolean,
    fallbackActorRef?: ActorRef,
    requestTerminal?: (response: unknown) => Promise<void> | void,
    messageFollowOrigin?: ZLinkMessageFollowOrigin
  ): Promise<unknown> {
    const activation = this.activations.resolve(meshName, spotId);
    if (activation === undefined) {
      // A prepared member delivery can outlive its source Spot.
      const forwarded = this.options.actorHandoffRuntime?.capture(
        origin,
        actorId,
        parts,
        returnResponse,
        undefined,
        fallbackActorRef,
        undefined,
        messageFollowOrigin
      );
      if (forwarded !== undefined) return forwarded;
      throw new ZLinkConfigurationException(
        `Spot '${String(spotId)}' is not active in mesh '${meshName}'.`
      );
    }
    return await this.dispatchActorPacket(
      origin,
      activation,
      actorId,
      parts,
      returnResponse,
      undefined,
      fallbackActorRef,
      requestTerminal,
      messageFollowOrigin
    );
  }
}

function isEntrySpot(
  options: ZLinkSpotManagerOptions,
  meshName: string,
  spotId: RoutingId
): boolean {
  const entrySpotId =
    options.entrySpotIdProvider?.(meshName) ??
    options.entryNodeRidProvider?.() ??
    options.entryNodeRid;
  return routingIdsEqual(spotId, entrySpotId);
}

function requireUserActorSerialExecutor(
  activation: ZLinkSpotActivation | undefined,
  spotId: RoutingId,
  actorId: string
) {
  if (activation === undefined) {
    throw new ZLinkConfigurationException(
      `Actor '${actorId}' has no active Spot execution gate for '${String(spotId)}'.`
    );
  }
  return activation.serialExecutor;
}

interface ZLinkFormalRemoteTransferRequest {
  readonly actorType: string;
  readonly actorId?: string;
  readonly phase: 'admission' | 'abort';
  readonly transferId: string;
  readonly request: string;
  readonly requestContentType: string;
  readonly sourceSpotId?: RoutingId;
  readonly actorRef?: ActorRef;
  readonly expectedMembershipEpoch: bigint;
  readonly completionOperationId?: {
    readonly high: bigint;
    readonly low: bigint;
  };
}

function decodeFormalRemoteTransferRequest(
  message: Message
): ZLinkFormalRemoteTransferRequest | undefined {
  let payload: ZLinkRemoteActorJoinWirePayload;
  try {
    payload = JSON.parse(message.data().toString()) as ZLinkRemoteActorJoinWirePayload;
  } catch {
    return undefined;
  }
  if (
    payload.packetName !== REMOTE_ACTOR_JOIN_PACKET ||
    typeof payload.actorType !== 'string' ||
    typeof payload.transferId !== 'string' ||
    (payload.phase !== REMOTE_ACTOR_JOIN_ADMISSION && payload.phase !== REMOTE_ACTOR_JOIN_ABORT) ||
    typeof payload.request !== 'string'
  ) {
    return undefined;
  }
  return {
    actorType: payload.actorType,
    actorId: typeof payload.actorId === 'string' ? payload.actorId : undefined,
    phase: payload.phase,
    transferId: payload.transferId,
    request: payload.request,
    requestContentType:
      typeof payload.requestContentType === 'string'
        ? payload.requestContentType
        : JSON_CONTENT_TYPE,
    sourceSpotId:
      typeof payload.sourceSpotId === 'string' ? (payload.sourceSpotId as RoutingId) : undefined,
    actorRef: decodeFormalRemoteActorRef(payload),
    expectedMembershipEpoch:
      typeof payload.expectedMembershipEpoch === 'string'
        ? BigInt(payload.expectedMembershipEpoch)
        : 0n,
    completionOperationId:
      typeof payload.completionOperationHigh === 'string' &&
      typeof payload.completionOperationLow === 'string'
        ? {
            high: BigInt(payload.completionOperationHigh),
            low: BigInt(payload.completionOperationLow)
          }
        : undefined
  };
}

function decodeFormalRemoteActorRef(
  payload: ZLinkRemoteActorJoinWirePayload
): ActorRef | undefined {
  const backend = decodeRemoteActorRef(
    payload.actorNodeRid,
    payload.actorNodeRidHex,
    typeof payload.actorId === 'string' ? payload.actorId : '',
    payload.actorGeneration
  );
  if (backend === undefined || typeof payload.routerChannelId !== 'string') {
    return undefined;
  }
  return {
    actorId: backend.actorId,
    objectGeneration: backend.generation,
    meshName: payload.routerChannelId,
    nodeRid: backend.nodeRid as unknown as RoutingId
  };
}

function requireMeshSpotReply(result: number): void {
  if (result !== SubmitResult.Ok) {
    throw new ZLinkConfigurationException(
      `MeshNode reply was not accepted (submit result ${result}).`
    );
  }
}

function toFrameworkRemoteAdmissionActorRef(
  rawActorRef: {
    readonly actorId: string;
    readonly nodeRid: unknown;
    readonly objectGeneration?: bigint;
    readonly generation?: bigint;
  },
  meshName: string
): ActorRef {
  const objectGeneration = rawActorRef.objectGeneration ?? rawActorRef.generation;
  if (objectGeneration === undefined) {
    throw new ZLinkConfigurationException(
      `Actor '${rawActorRef.actorId}' join record has no ObjectGeneration.`
    );
  }
  return {
    actorId: rawActorRef.actorId,
    objectGeneration,
    meshName,
    nodeRid: rawActorRef.nodeRid as RoutingId
  };
}

function normalizeSpotCreateArgs<TRequest>(
  requestOrSignal: ZLinkMessage | TRequest | AbortSignal | undefined,
  signal: AbortSignal | undefined
): {
  readonly request: ZLinkMessage | TRequest | undefined;
  readonly signal: AbortSignal | undefined;
} {
  if (isAbortSignal(requestOrSignal)) {
    return { request: undefined, signal: requestOrSignal };
  }
  return { request: requestOrSignal, signal };
}

function requireMeshName(meshName: string): void {
  if (meshName.length === 0) {
    throw new ZLinkConfigurationException('Spot operations require a mesh name.');
  }
}

function instanceMaterializationPrefix(meshName: string, spotId: RoutingId): string {
  return `${meshName}\0${String(spotId)}`;
}

function instanceMaterializationKey(
  meshName: string,
  spotId: RoutingId,
  objectGeneration: bigint
): string {
  return `${instanceMaterializationPrefix(meshName, spotId)}\0${objectGeneration}`;
}

function isAbortSignal(value: unknown): value is AbortSignal {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { aborted?: unknown }).aborted === 'boolean' &&
    typeof (value as { addEventListener?: unknown }).addEventListener === 'function'
  );
}
